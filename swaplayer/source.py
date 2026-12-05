"""source 进程：生成键数据并按 key 哈希分片后推给交换层。

支持全阶段回退重放：收到 RESEND_ALL 后用新 epoch 确定性重生成整批数据，
分片 sid 中的 epoch 代次随之变化，旧代次缓存自然失效。
"""

from __future__ import annotations

import argparse
import json
import socket
import time
from typing import Any

from . import protocol as p
from .protocol import WorkloadConfig, build_shards, generate_records
from .stats import Stats


def _connect_with_retry(host: str, port: int, timeout: float = 30.0) -> socket.socket:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            sock = socket.create_connection((host, port), timeout=5)
            sock.settimeout(None)
            return sock
        except OSError:
            time.sleep(0.05)
    raise ConnectionError("source 连接 exchange 失败")


class Source:
    def __init__(self, exchange_addr: tuple[str, int], cfg: WorkloadConfig,
                 workdir: str):
        self.host, self.port = exchange_addr
        self.cfg = cfg
        self.workdir = workdir
        self.stats = Stats(name="source")
        self.sock: socket.socket | None = None
        self.epochs_sent: list[int] = []

    def _send(self, msg: dict) -> None:
        assert self.sock is not None
        self.stats.record_send(p.send_msg(self.sock, msg))

    def _recv(self) -> dict | None:
        assert self.sock is not None
        msg = p.recv_msg(self.sock)
        if msg is not None:
            self.stats.record_recv(len(json.dumps(msg)) + 4)
        return msg

    def run(self) -> None:
        self.sock = _connect_with_retry(self.host, self.port)
        self._send(p.make_msg(p.HELLO_SOURCE, pid=__import__("os").getpid()))

        # 首轮 epoch 0
        self._send_epoch(0)
        self._dump_stats()

        while True:
            msg = self._recv()
            if msg is None:
                break
            mtype = msg["type"]
            if mtype == p.RESEND_ALL:
                # 全阶段回退：整批确定性重放
                self._send_epoch(int(msg["epoch"]))
                self._dump_stats()
            elif mtype == p.SHUTDOWN:
                self._dump_stats()
                try:
                    self.sock.close()
                except OSError:
                    pass
                return
            else:
                raise RuntimeError(f"source 收到未知消息: {mtype}")

    def _send_epoch(self, epoch: int) -> None:
        self.stats.record_epoch()
        self.epochs_sent.append(epoch)
        records = generate_records(self.cfg, epoch)
        shards_by_partition = build_shards(records, self.cfg, epoch)

        total = sum(len(v) for v in shards_by_partition.values())
        self._send(p.make_msg(
            p.START,
            epoch=epoch,
            num_partitions=self.cfg.num_partitions,
            total_shards=total,
            num_records=self.cfg.num_records,
        ))

        # 轮转各分区发送，让故障在各分区都有机会命中"未确认"分片
        max_len = max((len(v) for v in shards_by_partition.values()), default=0)
        for i in range(max_len):
            for part in range(self.cfg.num_partitions):
                bucket = shards_by_partition.get(part, [])
                if i < len(bucket):
                    self._send(bucket[i])

        self._send(p.make_msg(p.SOURCE_DONE, epoch=epoch))

    def _dump_stats(self) -> None:
        import os
        os.makedirs(self.workdir, exist_ok=True)
        snap = self.stats.snapshot()
        snap["epochs_sent"] = self.epochs_sent
        path = os.path.join(self.workdir, "source-stats.json")
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(snap, fh, indent=2)
        os.replace(tmp, path)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="键数据 source 进程")
    ap.add_argument("--exchange", required=True)
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--num-records", type=int, default=4000)
    ap.add_argument("--num-keys", type=int, default=200)
    ap.add_argument("--num-partitions", type=int, default=4)
    ap.add_argument("--shard-size", type=int, default=25)
    ap.add_argument("--seed", type=int, default=20261205)
    args = ap.parse_args(argv)

    host, port = args.exchange.split(":")
    cfg = WorkloadConfig(
        num_records=args.num_records,
        num_keys=args.num_keys,
        num_partitions=args.num_partitions,
        shard_size=args.shard_size,
        seed=args.seed,
    )
    Source((host, int(port)), cfg, args.workdir).run()


if __name__ == "__main__":
    main()
