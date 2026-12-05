#!/usr/bin/env python3
"""实验入口：在相同故障负载下对比三种交换模式。

用法：
    python3 run_experiments.py --outdir results
    python3 run_experiments.py --quick          # 小规模快速验证

故障负载（对所有模式一致，保证可比）：
    - 分区 1 在 ACK 进度 30% 时被 SIGKILL 替换
    - 分区 2 在 ACK 进度 45% 时被 SIGKILL 替换，且对同一分区再杀一次（重复启动）
    - 分区 3 在 ACK 进度 60% 时被 SIGKILL 替换
分区 0 保持存活作为对照。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from swaplayer.driver import SwapEvent, run_experiment
from swaplayer.protocol import WorkloadConfig


def build_naive_faults() -> list[SwapEvent]:
    """naive 无 journal，确定性崩溃点不适用，全部用轮询 SIGKILL。"""
    return [
        SwapEvent(partition=1, trigger_acked_ratio=0.30),
        SwapEvent(partition=2, trigger_acked_ratio=0.40),
        SwapEvent(partition=3, trigger_acked_ratio=0.55),
    ]


def build_faults() -> list[SwapEvent]:
    """三种模式共用同一故障负载，保证可比。

    - 分区 1：确定性崩溃于 s3 落盘前（制造已路由未持久化窗口）
    - 分区 2：重复启动，先后崩溃于 s2 与 s5（验证重复启动去重）
    - 分区 3：轮询 SIGKILL（覆盖另一类替换路径）
    分区 0 保持存活作为对照。
    """
    return [
        SwapEvent(partition=1, crash_sid="e0:p1:s3"),
        SwapEvent(partition=2, crash_sid="e0:p2:s2", after_restart=0),
        SwapEvent(partition=2, crash_sid="e0:p2:s5", after_restart=1),
        SwapEvent(partition=3, trigger_acked_ratio=0.55),
    ]


def build_rollback_faults() -> list[SwapEvent]:
    """回退模式代次会切换，崩溃点用 index 表达。"""
    return [
        SwapEvent(partition=1, crash_index=3),
        SwapEvent(partition=2, crash_index=2, after_restart=0),
        SwapEvent(partition=2, crash_index=5, after_restart=1),
        SwapEvent(partition=3, trigger_acked_ratio=0.55),
    ]


MODES = ["shard", "rollback", "naive"]


def print_table(reports: list[dict]) -> None:
    headers = [
        ("mode", "模式"),
        ("wall_seconds", "完成时间(s)"),
        ("total_bytes_sent", "发送字节"),
        ("shards_resent", "重发分片"),
        ("epochs", "epoch 代次"),
        ("correct", "结果正确"),
        ("count_relative_diff", "计数相对偏差"),
        ("max_relative_sum_error", "最大和相对误差"),
    ]
    rows = []
    for r in reports:
        rows.append([
            r["mode"],
            f'{r["wall_seconds"]:.3f}',
            str(r["network"]["total_bytes_sent"]),
            str(r["network"]["shards_resent"]),
            ",".join(str(e) for e in r["network"]["epochs"]),
            "是" if r["deviation"]["correct"] else "否",
            f'{r["deviation"]["count_relative_diff"]:.4%}',
            f'{r["deviation"]["max_relative_sum_error"]:.2e}',
        ])
    widths = [
        max(len(h[1]), *(len(row[i]) for row in rows))
        for i, h in enumerate(headers)
    ]
    line = "  ".join(h[1].ljust(widths[i]) for i, h in enumerate(headers))
    print("\n" + line)
    print("-" * len(line))
    for row in rows:
        print("  ".join(cell.ljust(widths[i]) for i, cell in enumerate(row)))

    # 以 shard 模式为基准的相对放大
    base = next((r for r in reports if r["mode"] == "shard"), None)
    if base is not None:
        print("\n相对 shard 模式的放大：")
        base_bytes = max(base["network"]["total_bytes_sent"], 1)
        base_time = max(base["wall_seconds"], 1e-9)
        for r in reports:
            print(
                f'  {r["mode"]:<9} 时间 x{r["wall_seconds"] / base_time:.2f}'
                f'   网络 x{r["network"]["total_bytes_sent"] / base_bytes:.2f}'
            )
    print()


def main() -> None:
    ap = argparse.ArgumentParser(description="交换层三模式对比实验")
    ap.add_argument("--outdir", default="results")
    ap.add_argument("--quick", action="store_true", help="小规模快速运行")
    ap.add_argument("--modes", nargs="+", choices=MODES, default=MODES)
    ap.add_argument("--compute-delay", type=float, default=0.002)
    ap.add_argument("--journal-delay", type=float, default=0.005,
                    help="journal fsync 前延迟，拉开未持久化窗口（秒）")
    args = ap.parse_args()

    if args.quick:
        cfg = WorkloadConfig(num_records=800, num_keys=60,
                             num_partitions=4, shard_size=20)
    else:
        cfg = WorkloadConfig()

    os.makedirs(args.outdir, exist_ok=True)
    reports: list[dict] = []
    for mode in args.modes:
        workdir = os.path.join(args.outdir, mode)
        if os.path.isdir(workdir):
            shutil.rmtree(workdir)  # 清掉上轮 journal，保证实验独立
        print(f"[run] 模式={mode}  workdir={workdir}")
        if mode == "rollback":
            faults = build_rollback_faults()
        elif mode == "naive":
            faults = build_naive_faults()
        else:
            faults = build_faults()
        report = run_experiment(
            mode=mode,
            base_workdir=args.outdir,
            swaps=faults,
            cfg=cfg,
            compute_delay=args.compute_delay,
            journal_delay=args.journal_delay,
        )
        reports.append(report)
        with open(os.path.join(args.outdir, f"report-{mode}.json"), "w",
                  encoding="utf-8") as fh:
            json.dump(report, fh, ensure_ascii=False, indent=2)
        dev = report["deviation"]
        print(
            f"       完成 {report['wall_seconds']}s | "
            f"重发 {report['network']['shards_resent']} 分片 | "
            f"正确={dev['correct']} | 计数偏差={dev['count_relative_diff']:.4%}"
        )

    with open(os.path.join(args.outdir, "summary.json"), "w",
              encoding="utf-8") as fh:
        json.dump(reports, fh, ensure_ascii=False, indent=2)

    print_table(reports)


if __name__ == "__main__":
    main()
