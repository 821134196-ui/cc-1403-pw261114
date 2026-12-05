"""交换层进程：扇出路由 + 确认边界 + 未确认分片缓存 + 重连对齐。

一个 TCP 端口承载三类连接，靠首条消息区分角色：
- HELLO_SOURCE     数据来源（source 进程）
- REGISTER_WORKER  下游 worker（消息带 partition / restart_count）
- PING             驱动控制连接（SWAP / POLL / RESULT / SHUTDOWN）

每个分区维护一个 :class:`~swaplayer.reconcile.PartitionBoundary`：
``cache`` 保存全部已路由分片，``acked`` 是确认边界，差集即待重发缓存。
worker 被替换后，新进程上报 journal 重建出的边界，交换层调用
:meth:`PartitionBoundary.realign` 对齐后只重发差集（shard 模式）；
rollback 模式则丢弃整代缓存、通知 source 用新 epoch 全量重放。
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import threading

from . import protocol as p
from .reconcile import PartitionBoundary
from .stats import Stats


class WorkerConn:
    """一个 worker 连接的运行时状态。"""

    def __init__(self, sock: socket.socket, partition: int, restart_count: int):
        self.sock = sock
        self.partition = partition
        self.restart_count = restart_count
        self.send_lock = threading.Lock()   # 串行化该连接上的所有发送
        self.closed = False

    def send(self, msg: dict, stats: Stats) -> None:
        with self.send_lock:
            if self.closed:
                raise ConnectionError("worker 连接已关闭")
            n = p.send_msg(self.sock, msg)
            stats.record_send(n)


class Exchange:
    def __init__(self, host: str, port: int, num_partitions: int, mode: str,
                 workdir: str):
        self.host = host
        self.port = port
        self.mode = mode
        self.workdir = workdir
        os.makedirs(workdir, exist_ok=True)
        self.stats = Stats(name="exchange")
        self.boundaries: dict[int, PartitionBoundary] = {
            i: PartitionBoundary(partition=i) for i in range(num_partitions)
        }
        self.num_partitions = num_partitions
        self.current_epoch = 0
        self._max_epoch_seen = 0
        self.epoch_announced: set[int] = set()      # 收到 START 的 epoch
        self.epoch_done: set[int] = set()           # 收到 SOURCE_DONE 的 epoch
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self.source_sock: socket.socket | None = None
        self.source_send_lock = threading.Lock()
        self.workers: dict[int, WorkerConn] = {}
        self._server: socket.socket | None = None
        self._stop = threading.Event()
        self.results: dict[int, dict] = {}
        self._stats_path = os.path.join(workdir, "exchange-stats.json")

    # ------------------------------------------------------------------ #
    # 启动 / 连接分派
    # ------------------------------------------------------------------ #

    def serve(self) -> tuple[str, int]:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(16)
        srv.settimeout(0.5)
        self._server = srv
        host, port = srv.getsockname()
        threading.Thread(target=self._accept_loop, name="accept", daemon=True).start()
        threading.Thread(target=self._stats_flush_loop,
                         name="stats-flush", daemon=True).start()
        return host, port

    def _stats_flush_loop(self) -> None:
        """周期性落盘指标：即使被 SIGKILL，最近一次快照也在磁盘上。"""
        while not self._stop.wait(0.25):
            self._flush_stats()

    def _flush_stats(self) -> None:
        try:
            tmp = self._stats_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(self.stats.snapshot(), fh)
            os.replace(tmp, self._stats_path)
        except OSError:
            pass

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _addr = self._server.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self._dispatch, args=(conn,),
                             name="dispatch", daemon=True).start()

    def _dispatch(self, conn: socket.socket) -> None:
        try:
            first = p.recv_msg(conn)
            if first is None:
                conn.close()
                return
            self.stats.record_recv(len(json.dumps(first)) + 4)
            mtype = first["type"]
            if mtype == p.HELLO_SOURCE:
                self._handle_source(conn, first)
            elif mtype == p.REGISTER_WORKER:
                self._handle_worker(conn, first)
            elif mtype == p.PING:
                self._handle_control(conn, first)
            else:
                conn.close()
        except (ConnectionError, OSError):
            try:
                conn.close()
            except OSError:
                pass

    # ------------------------------------------------------------------ #
    # source 连接：START / SHARD / SOURCE_DONE
    # ------------------------------------------------------------------ #

    def _handle_source(self, conn: socket.socket, _first: dict) -> None:
        with self._lock:
            self.source_sock = conn
        try:
            while True:
                msg = p.recv_msg(conn)
                if msg is None:
                    return
                self.stats.record_recv(len(json.dumps(msg)) + 4)
                mtype = msg["type"]
                if mtype == p.START:
                    self._on_start(msg)
                elif mtype == p.SHARD:
                    self._on_shard_from_source(msg)
                elif mtype == p.SOURCE_DONE:
                    self._on_source_done(msg)
                else:
                    raise RuntimeError(f"exchange 从 source 收到未知消息: {mtype}")
        except (ConnectionError, OSError):
            with self._lock:
                if self.source_sock is conn:
                    self.source_sock = None

    def _on_start(self, msg: dict) -> None:
        epoch = int(msg["epoch"])
        with self._cond:
            # 用独立的最大代次判定切换，不能依赖 current_epoch，
            # 因为 SWAP 可能已先行调整它
            rollover = epoch > self._max_epoch_seen
            self._max_epoch_seen = max(self._max_epoch_seen, epoch)
            self.current_epoch = epoch
            self.epoch_announced.add(epoch)
            self.epoch_done.discard(epoch)
            self.stats.record_epoch()
            if rollover:
                # 代次切换的统一直觉点：在任何新分片入缓存前，
                # 原子重置全部边界并通知存活 worker 清空旧代次状态
                if os.environ.get("SWAPLAYER_DEBUG"):
                    sys.stderr.write(
                        f"[exchange] rollover -> epoch {epoch}, "
                        f"notify {len(self.workers)} workers\n"
                    )
                for b in self.boundaries.values():
                    b.reset_epoch(epoch)
                for wc in list(self.workers.values()):
                    try:
                        wc.send(p.make_msg(p.NEW_EPOCH, epoch=epoch), self.stats)
                    except (ConnectionError, OSError):
                        pass

    def _on_shard_from_source(self, msg: dict) -> None:
        part = int(msg["partition"])
        epoch = int(msg["epoch"])
        with self._cond:
            boundary = self.boundaries[part]
            if epoch < boundary.epoch:
                return  # 回退前在途的旧代次分片，直接丢弃
            boundary.epoch = epoch
            boundary.cache[msg["sid"]] = msg
            worker = self.workers.get(part)
        if worker is not None:
            try:
                worker.send(msg, self.stats)
            except (ConnectionError, OSError):
                pass  # 对端已死，等重连后从缓存补发

    def _on_source_done(self, msg: dict) -> None:
        epoch = int(msg["epoch"])
        with self._cond:
            if epoch != self.current_epoch:
                return  # 旧代次的结束通知，忽略
            self.epoch_done.add(epoch)
            for boundary in self.boundaries.values():
                boundary.total_announced = True
                boundary.expected = len(boundary.cache)
            self._check_stage_done_locked()

    # ------------------------------------------------------------------ #
    # worker 连接：注册 -> 握手 -> RESYNC 对齐 -> ACK
    # ------------------------------------------------------------------ #

    def _handle_worker(self, conn: socket.socket, first: dict) -> None:
        part = int(first["partition"])
        restart_count = int(first["restart_count"])
        with self._lock:
            old = self.workers.get(part)
            if old is not None:
                old.closed = True
                try:
                    old.sock.close()
                except OSError:
                    pass
            wc = WorkerConn(conn, part, restart_count)
            self.workers[part] = wc
            boundary = self.boundaries[part]
            epoch = boundary.epoch
        try:
            wc.send(p.make_msg(p.HANDSHAKE, epoch=epoch, mode=self.mode,
                               partition=part), self.stats)
            while True:
                msg = p.recv_msg(conn)
                if msg is None:
                    return
                self.stats.record_recv(len(json.dumps(msg)) + 4)
                mtype = msg["type"]
                if mtype == p.RESYNC:
                    self._on_resync(wc, msg)
                elif mtype == p.ACK:
                    self._on_ack(msg)
                elif mtype == p.RESULT:
                    with self._lock:
                        self.results[part] = msg
                        self._cond.notify_all()
                else:
                    raise RuntimeError(f"exchange 从 worker 收到未知消息: {mtype}")
        except (ConnectionError, OSError):
            with self._lock:
                if self.workers.get(part) is wc:
                    wc.closed = True

    def _on_resync(self, wc: WorkerConn, msg: dict) -> None:
        part = wc.partition
        worker_acked = set(msg.get("acked", []))
        worker_restart = int(msg.get("restart_count", 0))
        with self._cond:
            boundary = self.boundaries[part]
            if self.mode == p.MODE_NAIVE:
                # 基线不做边界对齐：直接整代重投缓存
                sids = sorted(boundary.cache,
                              key=lambda s: int(s.rsplit(":", 1)[1][1:]))
            else:
                sids = boundary.realign(worker_acked)
            # 是否为进程替换后的重连（worker 自报重启次数 > 0），
            # 不能用 resync_count：每个 worker 首次注册也会产生一次 RESYNC
            is_restart = worker_restart > 0
            boundary.resync_count += 1
            if os.environ.get("SWAPLAYER_DEBUG"):
                sys.stderr.write(
                    f"[exchange] RESYNC p{part} worker_acked={len(worker_acked)} "
                    f"worker_restart={worker_restart} is_restart={is_restart} "
                    f"resend_sids={len(sids)}\n"
                )
            # 重连对齐产生的非空差集即真实网络放大。
            # shard/rollback：同一 sid 多次重连只计一次（去重补发）；
            # naive：无去重，每次重连都整批重投，按实际重投量累计
            if is_restart and sids:
                if self.mode == p.MODE_NAIVE:
                    self.stats.record_resend(len(sids))
                else:
                    new_attempts = [s for s in sids
                                    if s not in boundary.attempted]
                    boundary.attempted.update(sids)
                    self.stats.record_resend(len(new_attempts))
            resend = boundary.resend_shards(sids)
        for shard in resend:
            try:
                wc.send(shard, self.stats)
            except (ConnectionError, OSError):
                return

    def _on_ack(self, msg: dict) -> None:
        part = int(msg["partition"])
        sid = msg["sid"]
        with self._cond:
            boundary = self.boundaries[part]
            if sid in boundary.cache:
                boundary.acked.add(sid)
            self._check_stage_done_locked()

    def _check_stage_done_locked(self) -> None:
        """调用方须持锁。当前代次所有分区全部确认即阶段完成。"""
        if not self.boundaries:
            return
        if self.current_epoch not in self.epoch_done:
            return
        if all(b.is_complete() for b in self.boundaries.values()):
            self._cond.notify_all()

    # ------------------------------------------------------------------ #
    # 控制连接：SWAP / POLL / RESULT / SHUTDOWN
    # ------------------------------------------------------------------ #

    def _handle_control(self, conn: socket.socket, first: dict) -> None:
        try:
            self._dispatch_control(conn, first)
            while True:
                msg = p.recv_msg(conn)
                if msg is None:
                    return
                self.stats.record_recv(len(json.dumps(msg)) + 4)
                self._dispatch_control(conn, msg)
        except (ConnectionError, OSError):
            conn.close()

    def _dispatch_control(self, conn: socket.socket, msg: dict) -> None:
        mtype = msg["type"]
        if mtype == p.PING:
            self._reply(conn, p.make_msg(p.PONG))
        elif mtype == p.POLL:
            self._reply(conn, self._poll_snapshot())
        elif mtype == p.SWAP:
            self._on_swap(msg)
            self._reply(conn, p.make_msg(p.PONG, swapped=msg["partition"]))
        elif mtype == p.RESULT:
            result = self._request_worker_result(int(msg["partition"]))
            self._reply(conn, p.make_msg(p.RESULT, result=result))
        elif mtype == p.SHUTDOWN:
            self._reply(conn, p.make_msg(p.PONG))
            self._shutdown()
        else:
            raise RuntimeError(f"未知控制消息: {mtype}")

    def _reply(self, conn: socket.socket, msg: dict) -> None:
        n = p.send_msg(conn, msg)
        self.stats.record_send(n)

    def _poll_snapshot(self) -> dict:
        with self._cond:
            return p.make_msg(
                p.STATS,
                epoch=self.current_epoch,
                stage_done=(
                    self.current_epoch in self.epoch_done
                    and all(b.is_complete() for b in self.boundaries.values())
                ),
                partitions=[
                    {
                        "partition": b.partition,
                        "epoch": b.epoch,
                        "cached": len(b.cache),
                        "acked": len(b.acked),
                        "pending": len(b.pending),
                        "complete": b.is_complete(),
                        "resync_count": b.resync_count,
                        "worker_restart": (
                            self.workers[b.partition].restart_count
                            if b.partition in self.workers else None
                        ),
                    }
                    for b in self.boundaries.values()
                ],
                stats=self.stats.snapshot(),
            )

    def _on_swap(self, msg: dict) -> None:
        """driver 已 SIGKILL 旧 worker，通知交换层处理替换。"""
        part = int(msg["partition"])
        new_epoch = int(msg["new_epoch"])
        with self._cond:
            boundary = self.boundaries[part]
            old = self.workers.pop(part, None)
            if old is not None:
                old.closed = True
                try:
                    old.sock.close()
                except OSError:
                    pass

            if self.mode == p.MODE_ROLLBACK:
                # 全阶段回退：边界重置与 NEW_EPOCH 广播统一在新 epoch 的
                # START 消息处理中完成（避免与在途旧分片竞态），这里只请重放
                self._request_source_resend(new_epoch)
            else:
                # shard / naive：缓存与确认边界保留，等新 worker RESYNC 对齐
                boundary.epoch = max(boundary.epoch, new_epoch - 1)

    def _request_source_resend(self, epoch: int) -> None:
        """要求 source 以新 epoch 重放整批（调用方持锁）。"""
        sock = self.source_sock
        if sock is None:
            raise RuntimeError("source 未连接，无法全阶段回退")
        with self.source_send_lock:
            n = p.send_msg(sock, p.make_msg(p.RESEND_ALL, epoch=epoch))
        self.stats.record_send(n)

    # ------------------------------------------------------------------ #
    # 关闭
    # ------------------------------------------------------------------ #

    def _request_worker_result(self, partition: int) -> dict | None:
        """向指定分区的当前 worker 进程请求分组结果并等待回复。"""
        with self._lock:
            wc = self.workers.get(partition)
            self.results.pop(partition, None)
        if wc is None:
            return None
        wc.send(p.make_msg(p.RESULT, partition=partition), self.stats)
        with self._cond:
            ok = self._cond.wait_for(
                lambda: partition in self.results, timeout=30,
            )
            if not ok:
                raise TimeoutError(f"等待 worker-p{partition} 结果超时")
            return self.results[partition]

    def _shutdown(self) -> None:
        with self._lock:
            for wc in list(self.workers.values()):
                try:
                    wc.send(p.make_msg(p.SHUTDOWN), self.stats)
                except OSError:
                    pass
            if self.source_sock is not None:
                try:
                    with self.source_send_lock:
                        n = p.send_msg(self.source_sock, p.make_msg(p.SHUTDOWN))
                    self.stats.record_send(n)
                except OSError:
                    pass
        self._stop.set()
        try:
            self._server.close()
        except OSError:
            pass
        self._flush_stats()

    # ------------------------------------------------------------------ #
    # 驱动侧同步辅助
    # ------------------------------------------------------------------ #

    def wait_stage_done(self, timeout: float) -> bool:
        with self._cond:
            return self._cond.wait_for(
                lambda: (
                    self.current_epoch in self.epoch_done
                    and all(b.is_complete() for b in self.boundaries.values())
                ),
                timeout=timeout,
            )


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="交换层 exchange 进程")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=0, help="0 表示由内核分配")
    ap.add_argument("--num-partitions", type=int, default=4)
    ap.add_argument("--mode", choices=[p.MODE_SHARD, p.MODE_ROLLBACK, p.MODE_NAIVE],
                    required=True)
    ap.add_argument("--workdir", required=True)
    args = ap.parse_args(argv)

    ex = Exchange(args.host, args.port, args.num_partitions, args.mode, args.workdir)
    host, port = ex.serve()
    # 驱动通过 stdout 第一行拿到实际端口
    print(f"EXCHANGE {host}:{port}", flush=True)
    try:
        while not ex._stop.wait(0.5):
            pass
    except KeyboardInterrupt:
        ex._shutdown()


if __name__ == "__main__":
    main()
