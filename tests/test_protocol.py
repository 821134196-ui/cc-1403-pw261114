"""协议帧与确定性工作负载测试。"""

import socket
import threading
import unittest

from swaplayer import protocol as p
from swaplayer.protocol import (
    WorkloadConfig,
    build_shards,
    generate_records,
    key_partition,
    parse_shard,
    reference_aggregate,
    shard_id,
)


class FramingTest(unittest.TestCase):
    def test_roundtrip_over_real_socket(self) -> None:
        a, b = socket.socketpair()
        msg = p.make_msg(p.SHARD, sid="e0:p1:s2", records=[{"k": 1}])
        n = p.send_msg(a, msg)
        got = p.recv_msg(b)
        self.assertEqual(got, msg)
        self.assertEqual(n, len(json_bytes(msg)) + 4)
        a.close()
        b.close()

    def test_peer_close_returns_none(self) -> None:
        a, b = socket.socketpair()
        a.close()
        self.assertIsNone(p.recv_msg(b))
        b.close()

    def test_large_frame(self) -> None:
        a, b = socket.socketpair()
        big = p.make_msg("BIG", payload=list(range(50_000)))
        # 同线程 socketpair 上先发大消息会写满缓冲区死锁，发送放到独立线程
        t = threading.Thread(target=p.send_msg, args=(a, big), daemon=True)
        t.start()
        self.assertEqual(p.recv_msg(b), big)
        t.join(timeout=5)
        self.assertFalse(t.is_alive())
        a.close()
        b.close()


class DeterminismTest(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = WorkloadConfig()

    def test_generation_is_deterministic(self) -> None:
        r1 = generate_records(self.cfg, epoch=0)
        r2 = generate_records(self.cfg, epoch=0)
        self.assertEqual(r1, r2)

    def test_epochs_differ(self) -> None:
        r0 = generate_records(self.cfg, epoch=0)
        r1 = generate_records(self.cfg, epoch=1)
        self.assertNotEqual(r0, r1)
        self.assertEqual(len(r0), self.cfg.num_records)

    def test_partition_stable(self) -> None:
        self.assertEqual(key_partition("k1", 4), key_partition("k1", 4))
        for i in range(self.cfg.num_keys):
            self.assertIn(key_partition(f"k{i}", 4), range(4))

    def test_shards_cover_all_records_once(self) -> None:
        records = generate_records(self.cfg, epoch=0)
        shards = build_shards(records, self.cfg, epoch=0)
        flat = [rec for bucket in shards.values() for sh in bucket
                for rec in sh["records"]]
        self.assertEqual(len(flat), len(records))
        self.assertEqual(sorted(r["id"] for r in flat),
                         sorted(r["id"] for r in records))
        for part, bucket in shards.items():
            for sh in bucket:
                self.assertEqual(sh["partition"], part)
                ep, p_idx, s_idx = parse_shard(sh["sid"])
                self.assertEqual((ep, p_idx, s_idx), (0, part, sh["index"]))
                self.assertEqual(sh_id_check(ep, part, s_idx), sh["sid"])

    def test_reference_aggregate_counts(self) -> None:
        records = generate_records(self.cfg, epoch=0)
        ref = reference_aggregate(records)
        self.assertEqual(sum(v["count"] for v in ref.values()), len(records))
        for key, value in ref.items():
            self.assertLessEqual(value["min"], value["max"])
            expected_sum = sum(r["value"] for r in records if r["key"] == key)
            self.assertAlmostEqual(value["sum"], expected_sum, places=6)


def json_bytes(msg: dict) -> bytes:
    import json
    return json.dumps(msg, separators=(",", ":")).encode()


def sh_id_check(epoch: int, part: int, index: int) -> str:
    return shard_id(epoch, part, index)


if __name__ == "__main__":
    unittest.main()
