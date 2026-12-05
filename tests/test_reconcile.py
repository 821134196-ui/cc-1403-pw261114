"""确认边界与旧缓存对齐逻辑测试（交换层核心不变量）。"""

import unittest

from swaplayer.protocol import make_shard
from swaplayer.reconcile import PartitionBoundary, dedup_for_worker


def _boundary(num: int = 6, epoch: int = 0) -> PartitionBoundary:
    b = PartitionBoundary(partition=0, epoch=epoch)
    for i in range(num):
        shard = make_shard(epoch, 0, i,
                           records=[{"id": i, "key": "k", "value": float(i)}])
        b.cache[shard["sid"]] = shard
    b.expected = num
    b.total_announced = True
    return b


class BoundaryTest(unittest.TestCase):
    def test_pending_is_complement_of_acked(self) -> None:
        b = _boundary(6)
        b.acked = {f"e0:p0:s{i}" for i in range(4)}
        self.assertEqual(b.pending, ["e0:p0:s4", "e0:p0:s5"])
        self.assertFalse(b.is_complete())

    def test_complete_when_all_acked(self) -> None:
        b = _boundary(3)
        b.acked = set(b.cache)
        self.assertTrue(b.is_complete())

    def test_realign_resends_only_unacknowledged_prefix_gap(self) -> None:
        # exchange 已确认到 s3，但新进程的 journal 只持久化到 s2
        # （s3 的 ACK 在崩溃前已发出但 journal 也应已落盘——这里模拟边界回退）
        b = _boundary(6)
        b.acked = {f"e0:p0:s{i}" for i in range(4)}
        worker_acked = {f"e0:p0:s{i}" for i in range(3)}

        resend_sids = b.realign(worker_acked)
        self.assertEqual(resend_sids,
                         [f"e0:p0:s{i}" for i in range(3, 6)])
        # 对齐后 exchange 边界收敛到 worker 的持久化边界
        self.assertEqual(b.acked, worker_acked)

        resent = b.resend_shards(resend_sids)
        self.assertEqual({s["sid"] for s in resent}, set(resend_sids))
        self.assertTrue(all(s["attempt"] == 2 for s in resent))

    def test_realign_unknown_sid_raises(self) -> None:
        b = _boundary(3)
        with self.assertRaises(RuntimeError):
            b.realign({"e0:p0:s99"})

    def test_realign_with_full_pending_after_clean_crash(self) -> None:
        # worker 什么都没持久化就被杀：整分区缓存都要重发
        b = _boundary(4)
        b.acked = {"e0:p0:s0", "e0:p0:s1"}
        sids = b.realign(set())
        self.assertEqual(sids, [f"e0:p0:s{i}" for i in range(4)])

    def test_reset_epoch_drops_whole_generation(self) -> None:
        b = _boundary(4)
        b.acked = set(b.cache)
        b.reset_epoch(epoch=1)
        self.assertEqual(b.cache, {})
        self.assertEqual(b.acked, set())
        self.assertEqual(b.epoch, 1)
        self.assertFalse(b.is_complete())

    def test_worker_side_dedup(self) -> None:
        acked: set[str] = set()
        self.assertTrue(dedup_for_worker("e0:p0:s0", acked))
        self.assertTrue(dedup_for_worker("e0:p0:s1", acked))
        # 重复启动后的重发分片：判定为重复，不再次聚合
        self.assertFalse(dedup_for_worker("e0:p0:s0", acked))
        self.assertEqual(len(acked), 2)


if __name__ == "__main__":
    unittest.main()
