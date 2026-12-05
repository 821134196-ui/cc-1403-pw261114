"""worker 持久化 journal 测试：崩溃恢复与 epoch 截断。"""

import json
import os
import tempfile
import unittest

from swaplayer.journal import ShardJournal, fold_records, rebuild_state
from swaplayer.protocol import make_shard


class JournalTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "journal.log")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _shard(self, epoch: int, index: int) -> dict:
        return make_shard(epoch, partition=0, index=index,
                          records=[{"id": index, "key": "k0", "value": float(index)}])

    def test_append_and_replay_rebuilds_state(self) -> None:
        j = ShardJournal(self.path)
        for i in range(3):
            j.append_shard(self._shard(0, i))
        j.close()

        j2 = ShardJournal(self.path)
        shards = j2.replay(current_epoch=0)
        acked, agg = rebuild_state(shards)
        self.assertEqual(len(shards), 3)
        self.assertEqual(acked, {f"e0:p0:s{i}" for i in range(3)})
        self.assertEqual(agg["k0"]["count"], 3)
        j2.close()

    def test_replay_is_sorted_and_durable_on_disk(self) -> None:
        j = ShardJournal(self.path)
        j.append_shard(self._shard(0, 2))
        j.append_shard(self._shard(0, 0))
        j.append_shard(self._shard(0, 1))
        j.close()
        with open(self.path, encoding="utf-8") as fh:
            self.assertEqual(len(fh.readlines()), 3)

        j2 = ShardJournal(self.path)
        shards = j2.replay(current_epoch=0)
        self.assertEqual([s["index"] for s in shards], [0, 1, 2])
        j2.close()

    def test_epoch_rollback_truncates_stale_cache(self) -> None:
        j = ShardJournal(self.path)
        for i in range(3):
            j.append_shard(self._shard(0, i))
        j.close()

        # 全阶段回退：新 epoch 重放，旧代次缓存必须作废并截断文件
        j2 = ShardJournal(self.path)
        shards = j2.replay(current_epoch=1)
        self.assertEqual(shards, [])
        j2.append_shard(self._shard(1, 0))
        j2.close()

        with open(self.path, encoding="utf-8") as fh:
            lines = [json.loads(line) for line in fh if line.strip()]
        self.assertEqual(len(lines), 1)
        self.assertEqual(lines[0]["epoch"], 1)

    def test_fold_records_idempotent_dedup_path(self) -> None:
        agg: dict = {}
        recs = [{"id": 0, "key": "k", "value": 1.0},
                {"id": 1, "key": "k", "value": 2.0}]
        fold_records(recs, agg)
        fold_records(recs, agg)  # 模拟重复投递（无去重时的错误基线）
        self.assertEqual(agg["k"]["count"], 4)  # 不去重就会翻倍
        agg2: dict = {}
        fold_records(recs, agg2)
        self.assertEqual(agg2["k"]["count"], 2)


if __name__ == "__main__":
    unittest.main()
