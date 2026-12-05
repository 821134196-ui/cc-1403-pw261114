"""下游计算 worker 进程（分组聚合）。

生命周期
--------
1. 连接 exchange，注册自己负责的分区（携带 restart_count，交换层据此识别"新进程"）；
2. HANDSHAKE 拿到当前 epoch 与交换模式；
3. 重放持久化 journal 重建旧缓存与分组状态（naive 模式跳过重放，模拟无去重基线）；
4. 上报 RESYNC 边界，等待交换层对齐后重发未确认分片；
5. 主循环处理 SHARD/RESEND：先 journal 落盘 -> 折叠聚合 -> 回 ACK；
   所有分片按 sid 去重，重复启动 / 重复投递不会重复计数；
6. 收到 RESULT 请求后上报分组结果，SHUTDOWN 时落盘指标退出。

被 SIGKILL 时进程没有机会清理，journal 中已 fsync 的行就是恢复点。
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import time

from . import protocol as p
from .journal import ShardJournal, fold_records, rebuild_state
from .stats import Stats


def _connect_with_retry(host: str, port: int, timeout: float = 30.0) -> socket.socket:
    deadline = time.monotonic() + timeout
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            sock = socket.create_connection((host, port), timeout=5)
            sock.settimeout(None)
            return sock
        except OSError as exc:  # exchange 可能还没起
            last_err = exc
            time.sleep(0.05)
    raise ConnectionError(f"连接 exchange 失败: {last_err}")


class Worker:
    def __init__(self, exchange_addr: tuple[str, int], partition: int,
                 workdir: str, mode: str, compute_delay: float,
                 journal_delay: float = 0.0):
        self.host, self.port = exchange_addr
        self.partition = partition
        self.mode = mode
        self.compute_delay = compute_delay
        # journal fsync 前的额外延迟：人为拉开"已路由/已 ACK 边界"
        # 与"已持久化旧缓存"之间的窗口，用于检验交换层对齐重发
        self.journal_delay = journal_delay
        self.dir = os.path.join(workdir, f"worker-p{partition}")
        os.makedirs(self.dir, exist_ok=True)
        self.journal_path = os.path.join(self.dir, "journal.log")
        self.stats = Stats(name=f"worker-p{partition}")
        self.epoch = 0
        self.acked: set[str] = set()
        self.agg: dict[str, dict] = {}
        self.processed = 0          # 实际折叠进聚合的分片数
        self.duplicates = 0         # 去重丢弃的重复分片数
        self.restart_count_n = 0
        self.sock: socket.socket | None = None
        self.journal: ShardJournal | None = None
        # 确定性崩溃点 {sid: "before_journal"}，由环境变量配置
        self._crash_points: dict[str, str] = {}
        spec = os.environ.get("SWAPLAYER_CRASH", "")
        for item in spec.split(","):
            item = item.strip()
            if item:
                # sid 自身含冒号（e0:p1:s3），必须从右侧切分 phase
                sid, _, phase = item.rpartition(":")
                self._crash_points[sid] = phase or "before_journal"

    # -- 网络辅助 ----------------------------------------------------------

    def _send(self, msg: dict) -> None:
        assert self.sock is not None
        n = p.send_msg(self.sock, msg)
        self.stats.record_send(n)

    def _recv(self) -> dict | None:
        assert self.sock is not None
        msg = p.recv_msg(self.sock)
        if msg is not None:
            # 这里拿不到单帧字节数，用序列化长度近似计入（另含 4 字节帧头）
            self.stats.record_recv(len(json.dumps(msg)) + 4)
        return msg

    # -- 主流程 ------------------------------------------------------------

    def run(self, restart_count: int) -> None:
        self.restart_count_n = restart_count
        self.sock = _connect_with_retry(self.host, self.port)
        self._send(p.make_msg(
            p.REGISTER_WORKER,
            partition=self.partition,
            restart_count=restart_count,
            pid=os.getpid(),
        ))

        hello = self._recv()
        if hello is None or hello["type"] != p.HANDSHAKE:
            raise RuntimeError(f"worker-p{self.partition} 握手失败: {hello}")
        self.epoch = int(hello["epoch"])
        mode = hello.get("mode", p.MODE_SHARD)

        if mode == p.MODE_NAIVE:
            # 基线：不使用持久化旧缓存、不做去重
            self.journal = None
            self.acked, self.agg = set(), {}
        else:
            self.journal = ShardJournal(self.journal_path)
            shards = self.journal.replay(self.epoch)
            self.acked, self.agg = rebuild_state(shards)
            # 重放重建的分片计入处理量（它们是持久化恢复，不是网络重发）
            self.processed = len(shards)
            if not shards:
                # 进程在代次切换间隙被杀：journal 里只有旧代次数据，
                # replay 已截断文件，内存状态也必须从零开始，
                # 否则旧 sid 会让新代次分片被误判为重复
                self.acked, self.agg = set(), {}

        # 上报确认边界，请求交换层对齐
        self._send(p.make_msg(
            p.RESYNC,
            partition=self.partition,
            epoch=self.epoch,
            acked=sorted(self.acked),
            restart_count=restart_count,
        ))

        self._main_loop()

    def _main_loop(self) -> None:
        assert self.sock is not None
        while True:
            msg = self._recv()
            if msg is None:
                raise ConnectionError(f"worker-p{self.partition} 连接中断")
            mtype = msg["type"]

            if os.environ.get("SWAPLAYER_DEBUG"):
                sys.stderr.write(
                    f"[worker-p{self.partition} r{self.restart_count_n}] "
                    f"recv {mtype} epoch={msg.get('epoch', '-')} sid={msg.get('sid', '-')}\n"
                )

            if mtype in (p.SHARD, p.RESEND):
                self._handle_shard(msg)

            elif mtype == p.NEW_EPOCH:
                self._handle_new_epoch(int(msg["epoch"]))

            elif mtype == p.RESULT:
                self._send(p.make_msg(
                    p.RESULT,
                    partition=self.partition,
                    agg=self.agg,
                    processed=self.processed,
                    duplicates=self.duplicates,
                    epoch=self.epoch,
                    restart_count=self.restart_count_n,
                    stats=self.stats.snapshot(),
                ))

            elif mtype == p.SHUTDOWN:
                self._shutdown()
                return

            else:
                raise RuntimeError(f"worker 收到未知消息: {mtype}")

    def _handle_new_epoch(self, epoch: int) -> None:
        """全阶段回退：丢弃旧代次全部状态，旧 journal 截断后重建空缓存。"""
        self.epoch = epoch
        self.acked = set()
        self.agg = {}
        self.processed = 0
        self.duplicates = 0
        if self.journal is not None:
            self.journal.reset_to_epoch(epoch)

    def _handle_shard(self, msg: dict) -> None:
        sid = msg["sid"]
        shard_epoch = int(msg["epoch"])

        # 回退在途防护：旧代次分片可能晚于 NEW_EPOCH 到达，
        # 绝不允许折叠进当前代次的聚合状态，ACK 仍回复以清理交换层边界
        if shard_epoch < self.epoch:
            if os.environ.get("SWAPLAYER_DEBUG"):
                sys.stderr.write(
                    f"[worker-p{self.partition}] drop stale {sid} "
                    f"(shard epoch {shard_epoch} < {self.epoch})\n"
                )
            self._send(p.make_msg(p.ACK, partition=self.partition, sid=sid,
                                  epoch=shard_epoch))
            return

        if self.journal is None:
            # naive 基线：无持久化、无去重，每次投递（含重投）都重新聚合，
            # 因此进程替换后的重发会直接表现为计数膨胀
            self._do_compute(msg)
            self.acked.add(sid)
        elif sid in self.acked:
            # 对齐后的重复投递（或 ACK 丢失导致的重发）：只补 ACK，不重复聚合
            self.duplicates += 1
        else:
            # 确定性崩溃注入：在 journal 落盘前自杀，精确制造
            # "交换层已路由/已在缓存、worker 未持久化" 的分片窗口
            crash = self._crash_points.get(sid)
            if crash is not None and crash == "before_journal":
                sys.stderr.write(
                    f"[worker-p{self.partition}] 确定性崩溃于 {sid}（journal 前）\n"
                )
                sys.stderr.flush()
                os._exit(137)
            # 先持久化旧缓存，再动内存状态——崩溃恢复点不超过 ACK 边界
            if self.journal_delay:
                time.sleep(self.journal_delay)
            self.journal.append_shard(msg)
            self._do_compute(msg)
            self.acked.add(sid)

        if int(msg.get("attempt", 1)) > 1:
            self.stats.record_resend()
        self._send(p.make_msg(p.ACK, partition=self.partition, sid=sid,
                              epoch=msg["epoch"]))

    def _do_compute(self, msg: dict) -> None:
        if self.compute_delay:
            time.sleep(self.compute_delay)
        fold_records(msg["records"], self.agg)
        self.processed += 1

    def _shutdown(self) -> None:
        if self.journal is not None:
            self.journal.close()
        with open(os.path.join(self.dir, "result.json"), "w", encoding="utf-8") as fh:
            json.dump({
                "partition": self.partition,
                "epoch": self.epoch,
                "processed": self.processed,
                "duplicates": self.duplicates,
                "agg": self.agg,
            }, fh, indent=2)
        with open(os.path.join(self.dir, "stats.json"), "w", encoding="utf-8") as fh:
            json.dump(self.stats.snapshot(), fh, indent=2)
        try:
            self.sock.close()
        except OSError:
            pass


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="分组计算 worker 进程")
    ap.add_argument("--exchange", required=True, help="host:port")
    ap.add_argument("--partition", type=int, required=True)
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--mode", choices=[p.MODE_SHARD, p.MODE_ROLLBACK, p.MODE_NAIVE],
                    default=p.MODE_SHARD)
    ap.add_argument("--restart-count", type=int, default=0)
    ap.add_argument("--compute-delay", type=float, default=0.002,
                    help="每个分片的模拟计算耗时（秒）")
    ap.add_argument("--journal-delay", type=float, default=0.0,
                    help="journal fsync 前延迟（秒），制造未持久化窗口")
    args = ap.parse_args(argv)

    host, port = args.exchange.split(":")
    worker = Worker((host, int(port)), args.partition, args.workdir,
                    args.mode, args.compute_delay, args.journal_delay)
    worker.run(args.restart_count)


if __name__ == "__main__":
    main()
