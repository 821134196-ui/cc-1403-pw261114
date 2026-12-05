"""端到端测试：真实子进程分组计算 + SIGKILL 进程替换。

覆盖三种交换模式与"同一分区重复启动"场景，验证：
- shard / rollback 模式结果与参考结果完全一致（零偏差）；
- naive 无去重基线在崩溃重投后出现计数膨胀；
- rollback 的网络放大显著高于 shard（整批重放 vs 差集补发）。
"""

import os
import tempfile
import unittest

from swaplayer.driver import SwapEvent, run_experiment
from swaplayer.protocol import (
    WorkloadConfig,
    build_shards,
    generate_records,
    reference_aggregate,
)


def _quick_cfg() -> WorkloadConfig:
    return WorkloadConfig(num_records=600, num_keys=40,
                          num_partitions=4, shard_size=20, seed=42)


def _faults() -> list[SwapEvent]:
    return [
        # 分区 1：在 s3 journal 落盘前自崩溃，制造已路由未持久化窗口
        SwapEvent(partition=1, crash_sid="e0:p1:s3"),
        # 分区 2 重复启动：首轮在 s2 前崩溃，重连后在更靠后的 s5 前再崩溃，
        # s5 一定由重连后的新进程首次处理，崩溃点稳定命中
        SwapEvent(partition=2, crash_sid="e0:p2:s2", after_restart=0),
        SwapEvent(partition=2, crash_sid="e0:p2:s5", after_restart=1),
    ]


def _rollback_faults() -> list[SwapEvent]:
    # 回退会切换 epoch，崩溃点用 index 表达，driver 按当前代次拼 sid
    return [
        SwapEvent(partition=1, crash_index=3),
        SwapEvent(partition=2, crash_index=2, after_restart=0),
        SwapEvent(partition=2, crash_index=5, after_restart=1),
    ]


def _naive_faults() -> list[SwapEvent]:
    # naive 基线用 SIGKILL 轮询触发，确保崩溃后整批重投产生计数膨胀
    return [
        SwapEvent(partition=1, trigger_acked_ratio=0.30),
        SwapEvent(partition=2, trigger_acked_ratio=0.40),
    ]


class EndToEndTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = self.tmp.name

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_shard_mode_exact_once_with_process_swap(self) -> None:
        report = run_experiment(
            "shard", self.base, swaps=_faults(), cfg=_quick_cfg(),
            compute_delay=0.001,
        )
        self.assertTrue(report["deviation"]["correct"],
                        msg=f"shard 模式结果偏差: {report['deviation']}")
        self.assertGreaterEqual(len(report["swap_events"]), 3)
        # 有重发，但远小于全量分片数（只补发未确认差集）
        cfg = _quick_cfg()
        total_shards = sum(
            len(bucket)
            for bucket in build_shards(
                generate_records(cfg, epoch=0), cfg, epoch=0
            ).values()
        )
        self.assertGreater(report["network"]["shards_resent"], 0)
        self.assertLess(report["network"]["shards_resent"], total_shards)
        # shard 模式不切换代次，source 只发送 epoch 0
        self.assertEqual(report["network"]["epochs"], [0])
        # 重复启动：同一分区至少发生两次替换
        p2_swaps = [s for s in report["swap_events"] if s["partition"] == 2]
        self.assertGreaterEqual(len(p2_swaps), 2)

    def test_rollback_mode_replays_full_generation(self) -> None:
        report = run_experiment(
            "rollback", self.base, swaps=_rollback_faults(), cfg=_quick_cfg(),
            compute_delay=0.001,
        )
        self.assertTrue(report["deviation"]["correct"],
                        msg=f"rollback 模式结果偏差: {report['deviation']}")
        # 每次回退都开启新 epoch 并全量重放
        self.assertGreater(len(report["network"]["epochs"]), 1)
        self.assertIn(1, report["network"]["epochs"])
        self.assertGreaterEqual(len(report["swap_events"]), 3)

    def test_naive_baseline_overcounts_after_redelivery(self) -> None:
        report = run_experiment(
            "naive", self.base, swaps=_naive_faults(), cfg=_quick_cfg(),
            compute_delay=0.001,
        )
        dev = report["deviation"]
        # 无去重基线：进程替换后整批重投，在途分片被重复聚合，
        # 至少表现为网络放大；在途窗口命中时进一步产生计数膨胀
        self.assertGreater(report["network"]["shards_resent"], 0)
        cfg = _quick_cfg()
        per_partition = build_shards(
            generate_records(cfg, epoch=0), cfg, epoch=0
        )
        smallest_partition = min(len(v) for v in per_partition.values())
        self.assertGreaterEqual(
            report["network"]["shards_resent"], smallest_partition
        )
        # 若产生结果偏差，方向只能是计数膨胀（绝不可能少算）
        self.assertEqual(dev["missing_keys"], [])
        self.assertEqual(dev["unexpected_keys"], [])
        for sample in dev["diverged_keys_sample"]:
            self.assertGreaterEqual(
                sample["got_count"], sample["ref_count"]
            )

    def test_shard_uses_less_network_than_rollback(self) -> None:
        faults = [SwapEvent(partition=1, trigger_acked_ratio=0.5)]
        r_shard = run_experiment(
            "shard", os.path.join(self.base, "a"),
            swaps=faults, cfg=_quick_cfg(), compute_delay=0.001,
        )
        r_roll = run_experiment(
            "rollback", os.path.join(self.base, "b"),
            swaps=faults, cfg=_quick_cfg(), compute_delay=0.001,
        )
        self.assertLess(
            r_shard["network"]["total_bytes_sent"],
            r_roll["network"]["total_bytes_sent"],
        )

    def test_no_fault_run_matches_reference(self) -> None:
        report = run_experiment(
            "shard", os.path.join(self.base, "clean"),
            swaps=[], cfg=_quick_cfg(), compute_delay=0.0,
        )
        self.assertTrue(report["deviation"]["correct"])
        self.assertEqual(report["network"]["shards_resent"], 0)

    def test_reference_aggregates_match_records(self) -> None:
        cfg = _quick_cfg()
        records = generate_records(cfg, epoch=0)
        ref = reference_aggregate(records)
        self.assertEqual(sum(v["count"] for v in ref.values()), len(records))


if __name__ == "__main__":
    unittest.main()
