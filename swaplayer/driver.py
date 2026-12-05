"""实验驱动：用真实子进程跑分组计算并注入进程替换故障。

时序
----
1. 启动 exchange 子进程（内核分配端口，stdout 回传地址）；
2. 为每个分区启动一个 worker 子进程；
3. 启动 source 子进程，数据开始流动；
4. 轮询交换层进度，在目标分区达到注入阈值时 SIGKILL 对应 worker，
   通知交换层 SWAP，再以 restart_count+1 拉起新进程；
5. 等交换层报告阶段完成，收集各 worker 分组结果与全部进程的线上指标；
6. 与驱动端独立计算的参考结果对比，给出完成时间、网络放大、结果偏差。

三种交换模式
------------
shard    : 确认边界对齐后只补发未确认分片
rollback : 整代缓存作废，source 以新 epoch 全量重放
naive    : 无 journal / 无去重基线，崩溃即整批重投（预期结果偏大）
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from typing import Any

from . import protocol as p
from .protocol import (
    WorkloadConfig,
    generate_records,
    reference_aggregate,
)


@dataclass
class SwapEvent:
    """一次进程替换故障。

    两种触发方式：
    - 轮询触发（默认）：分区 ACK 比例达到阈值后 driver 发 SIGKILL；
    - 确定性崩溃（crash_sid 非空）：worker 在指定分片 journal 落盘前自行
      ``os._exit``，精确制造"已路由未持久化"窗口，driver 监测到退出后拉起。
    """

    partition: int
    trigger_acked_ratio: float = 0.35   # 该分区 ACK 达到此比例时触发
    after_restart: int = 0
    """该分区第几次替换之后才允许触发（0=首轮，1=重连一次后，用于重复启动）。"""
    crash_sid: str | None = None
    """确定性崩溃点的分片 sid（显式指定，shard 模式常用）。"""
    crash_index: int | None = None
    """确定性崩溃点的分片 index（与 epoch 解耦，回退模式按当前代次拼 sid）。"""


@dataclass
class ExperimentConfig:
    mode: str
    workdir: str
    cfg: WorkloadConfig = field(default_factory=WorkloadConfig)
    swaps: list[SwapEvent] = field(default_factory=list)
    compute_delay: float = 0.002
    journal_delay: float = 0.0
    stage_timeout: float = 120.0


# --------------------------------------------------------------------------- #
# 控制连接小工具
# --------------------------------------------------------------------------- #

# --------------------------------------------------------------------------- #
# 主驱动
# --------------------------------------------------------------------------- #

def _raw_send(sock: socket.socket, msg: dict) -> None:
    p.send_msg(sock, msg)


def _raw_recv(sock: socket.socket) -> dict:
    msg = p.recv_msg(sock)
    if msg is None:
        raise ConnectionError("控制连接中断")
    return msg

class ExperimentDriver:
    def __init__(self, conf: ExperimentConfig):
        self.conf = conf
        self.addr: tuple[str, int] | None = None
        self.procs: dict[str, subprocess.Popen] = {}
        self.restart_counts: dict[int, int] = {}
        self.next_epoch = 1
        self.start_wall: float = 0.0
        self.end_wall: float = 0.0
        self.swap_log: list[dict] = []
        # 轮询中已观测到的各分区 worker 重启次数，用于确认新进程已上线对齐
        self._seen_restarts: dict[int, int] = {}
        self._swap_lock = threading.Lock()
        self._monitor_stop = threading.Event()

    # -- 进程管理 ----------------------------------------------------------

    def _stderr_target(self, name: str):
        """调试模式把子进程 stderr 落盘，否则用管道统一回收。"""
        if os.environ.get("SWAPLAYER_DEBUG"):
            log_dir = os.path.join(self.conf.workdir, "logs")
            os.makedirs(log_dir, exist_ok=True)
            return open(os.path.join(log_dir, f"{name}.err"), "w",
                        encoding="utf-8")
        return subprocess.PIPE

    def _start_exchange(self) -> None:
        wd = self.conf.workdir
        proc = subprocess.Popen(
            [
                sys.executable, "-m", "swaplayer.exchange",
                "--host", "127.0.0.1", "--port", "0",
                "--num-partitions", str(self.conf.cfg.num_partitions),
                "--mode", self.conf.mode,
                "--workdir", wd,
            ],
            stdout=subprocess.PIPE,
            stderr=self._stderr_target("exchange"),
            text=True,
            env={**os.environ, "PYTHONPATH": _project_root()},
        )
        self.procs["exchange"] = proc
        line = proc.stdout.readline().strip()
        if not line.startswith("EXCHANGE "):
            err = ""
            if proc.poll() is not None and proc.stderr is not None:
                try:
                    err = proc.stderr.read()
                except (OSError, ValueError):
                    err = "<见 logs/exchange.err>"
            raise RuntimeError(f"exchange 启动异常: {line!r} {err}")
        host, port = line.split()[1].split(":")
        self.addr = (host, int(port))

    def _start_worker(self, partition: int) -> None:
        rc = self.restart_counts.get(partition, 0)
        name = f"worker-p{partition}-r{rc}"
        env = {**os.environ, "PYTHONPATH": _project_root()}
        # 注入当前这一代的确定性崩溃点（after_restart 与重启次数匹配）
        crash_specs: list[str] = []
        # rollback 每次回退消耗一个代次；shard 始终在 epoch 0
        current_epoch = (self.next_epoch - 1) if self.conf.mode == p.MODE_ROLLBACK else 0
        for ev in self.conf.swaps:
            if ev.partition != partition or ev.after_restart != rc:
                continue
            if ev.crash_sid:
                crash_specs.append(f"{ev.crash_sid}:before_journal")
            elif ev.crash_index is not None:
                sid = f"e{current_epoch}:p{partition}:s{ev.crash_index}"
                crash_specs.append(f"{sid}:before_journal")
        if crash_specs:
            env["SWAPLAYER_CRASH"] = ",".join(crash_specs)
        proc = subprocess.Popen(
            [
                sys.executable, "-m", "swaplayer.worker",
                "--exchange", f"{self.addr[0]}:{self.addr[1]}",
                "--partition", str(partition),
                "--workdir", self.conf.workdir,
                "--mode", self.conf.mode,
                "--restart-count", str(rc),
                "--compute-delay", str(self.conf.compute_delay),
                "--journal-delay", str(self.conf.journal_delay),
            ],
            stdout=subprocess.PIPE,
            stderr=self._stderr_target(name),
            text=True,
            env=env,
        )
        self.procs[name] = proc

    def _start_source(self) -> None:
        cfg = self.conf.cfg
        proc = subprocess.Popen(
            [
                sys.executable, "-m", "swaplayer.source",
                "--exchange", f"{self.addr[0]}:{self.addr[1]}",
                "--workdir", self.conf.workdir,
                "--num-records", str(cfg.num_records),
                "--num-keys", str(cfg.num_keys),
                "--num-partitions", str(cfg.num_partitions),
                "--shard-size", str(cfg.shard_size),
                "--seed", str(cfg.seed),
            ],
            stdout=subprocess.PIPE,
            stderr=self._stderr_target("source"),
            text=True,
            env={**os.environ, "PYTHONPATH": _project_root()},
        )
        self.procs["source"] = proc

    # -- 故障注入 ----------------------------------------------------------

    def _kill_worker(self, partition: int) -> None:
        rc = self.restart_counts.get(partition, 0)
        name = f"worker-p{partition}-r{rc}"
        proc = self.procs.get(name)
        if proc is None or proc.poll() is not None:
            return
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=10)
        self.swap_log.append({
            "partition": partition,
            "restart_count": rc,
            "wall_offset": time.monotonic() - self.start_wall,
            "signal": "SIGKILL",
        })

    def _do_swap(self, sock: socket.socket, event: SwapEvent) -> None:
        part = event.partition
        with self._swap_lock:
            rc = self.restart_counts.get(part, 0)
            self._kill_worker(part)
            epoch_for_swap = self.next_epoch
            if self.conf.mode == p.MODE_ROLLBACK:
                self.next_epoch += 1  # 回退真实消耗一个 epoch 代次
            _raw_send(sock, p.make_msg(
                p.SWAP, partition=part, new_epoch=epoch_for_swap,
                mode=self.conf.mode,
            ))
            reply = _raw_recv(sock)
            assert reply["type"] == p.PONG
            self.restart_counts[part] = rc + 1
            self._start_worker(part)

    def _crash_monitor(self) -> None:
        """监测确定性崩溃：worker 自行退出后通知交换层并拉起新进程。"""
        crashed: set[str] = set()
        while not self._monitor_stop.wait(0.02):
            for part in range(self.conf.cfg.num_partitions):
                rc = self.restart_counts.get(part, 0)
                name = f"worker-p{part}-r{rc}"
                proc = self.procs.get(name)
                if proc is None or name in crashed or proc.poll() is None:
                    continue
                # 仅当这一代配置了崩溃点时才视为确定性故障
                has_crash = any(
                    ev.partition == part and ev.after_restart == rc
                    and (ev.crash_sid or ev.crash_index is not None)
                    for ev in self.conf.swaps
                )
                if not has_crash:
                    continue
                crashed.add(name)
                with self._swap_lock:
                    self._handle_dead_worker(part, rc)

    def _handle_dead_worker(self, part: int, dead_rc: int) -> None:
        """worker 已死亡（SIGKILL 或自崩溃）后的统一重启路径。"""
        is_self_crash = any(
            ev.partition == part and ev.after_restart == dead_rc
            and (ev.crash_sid or ev.crash_index is not None)
            for ev in self.conf.swaps
        )
        self.swap_log.append({
            "partition": part,
            "restart_count": dead_rc,
            "wall_offset": time.monotonic() - self.start_wall,
            "signal": "SELF_CRASH" if is_self_crash else "SIGKILL",
        })
        epoch_for_swap = self.next_epoch
        if self.conf.mode == p.MODE_ROLLBACK:
            self.next_epoch += 1
        try:
            with socket.create_connection(self.addr, timeout=5) as ctrl:
                _raw_send(ctrl, p.make_msg(p.PING))
                _raw_recv(ctrl)
                _raw_send(ctrl, p.make_msg(
                    p.SWAP, partition=part, new_epoch=epoch_for_swap,
                    mode=self.conf.mode,
                ))
                _raw_recv(ctrl)
        except OSError:
            pass
        self.restart_counts[part] = dead_rc + 1
        self._start_worker(part)

    # -- 主流程 ------------------------------------------------------------

    def run(self) -> dict:
        os.makedirs(self.conf.workdir, exist_ok=True)
        self._start_exchange()
        # 等待 exchange 监听就绪
        self._wait_ready()
        for part in range(self.conf.cfg.num_partitions):
            self.restart_counts[part] = 0
            self._start_worker(part)
        self._start_source()

        # 确定性崩溃监测线程：worker 自行 os._exit 后自动拉起并通知交换层
        self._monitor_stop = threading.Event()
        monitor = threading.Thread(target=self._crash_monitor, daemon=True)
        monitor.start()

        pending = list(self.conf.swaps)
        fired: set[int] = set()
        self.start_wall = time.monotonic()
        deadline = self.start_wall + self.conf.stage_timeout

        with socket.create_connection(self.addr, timeout=10) as ctrl:
            _raw_send(ctrl, p.make_msg(p.PING))
            assert _raw_recv(ctrl)["type"] == p.PONG

            while time.monotonic() < deadline:
                _raw_send(ctrl, p.make_msg(p.POLL))
                snap = _raw_recv(ctrl)
                if snap["type"] != p.STATS:
                    raise RuntimeError(f"异常轮询响应: {snap}")

                self._maybe_fire_swaps(ctrl, snap, pending, fired)

                if snap["stage_done"]:
                    self.end_wall = time.monotonic()
                    break
                time.sleep(0.02)
            else:
                raise TimeoutError(
                    f"模式 {self.conf.mode} 在 {self.conf.stage_timeout}s 内未完成"
                )

            self._monitor_stop.set()
            monitor.join(timeout=5)
            self._request_results(ctrl)

        result = self._collect()
        self._shutdown_all()
        return result

    def _maybe_fire_swaps(self, ctrl: socket.socket, snap: dict,
                          pending: list[SwapEvent], fired: set[int]) -> None:
        progress = {row["partition"]: row for row in snap["partitions"]}
        # 记录观测到的最大重启次数
        for part, row in progress.items():
            rc = row.get("worker_restart")
            if rc is not None:
                self._seen_restarts[part] = max(
                    self._seen_restarts.get(part, 0), rc
                )

        remaining: list[SwapEvent] = []
        for event in pending:
            event_key = id(event)
            row = progress.get(event.partition)
            if row is None:
                remaining.append(event)
                continue
            # 必须先完成该事件要求的前置替换次数（重复启动场景）
            prior_swaps = sum(
                1 for log in self.swap_log
                if log["partition"] == event.partition
            )
            if prior_swaps < event.after_restart:
                remaining.append(event)
                continue
            # 重复启动：新进程必须已注册并完成 RESYNC（重启次数被观测到），
            # 且当前在线的正是重连后的那一代，避免又杀掉旧进程
            if event.after_restart > 0:
                seen_rc = self._seen_restarts.get(event.partition, 0)
                if (seen_rc != event.after_restart
                        or row.get("resync_count", 0) == 0):
                    remaining.append(event)
                    continue
            # 确定性崩溃事件由监测线程处理，轮询循环不发 SIGKILL
            if event.crash_sid:
                remaining.append(event)
                continue
            total = max(row["cached"], 1)
            ratio = row["acked"] / total
            if ratio >= event.trigger_acked_ratio and event_key not in fired:
                self._do_swap(ctrl, event)
                fired.add(event_key)
            else:
                remaining.append(event)
        pending[:] = remaining

    def _request_results(self, ctrl: socket.socket) -> None:
        """经交换层向每个分区当前存活的 worker 请求结果并落盘。

        被 SIGKILL 的旧进程没机会写 result.json，因此磁盘文件不可靠；
        新进程已通过 journal 重放重建了完整分组状态，以它的上报为准。
        新进程可能尚在 RESYNC，对缺失结果做有限重试。
        """
        for part in range(self.conf.cfg.num_partitions):
            result = None
            for _attempt in range(30):
                _raw_send(ctrl, p.make_msg(p.RESULT, partition=part))
                reply = _raw_recv(ctrl)
                result = reply.get("result")
                if result is not None:
                    break
                time.sleep(0.1)
            if result is None:
                raise RuntimeError(f"分区 {part} 无存活 worker，结果缺失")
            part_dir = os.path.join(self.conf.workdir, f"worker-p{part}")
            os.makedirs(part_dir, exist_ok=True)
            with open(os.path.join(part_dir, "result.json"), "w",
                      encoding="utf-8") as fh:
                json.dump(result, fh, indent=2)
            stats = result.get("stats")
            if stats:
                with open(os.path.join(part_dir, "stats.json"), "w",
                          encoding="utf-8") as fh:
                    json.dump(stats, fh, indent=2)

    # -- 收尾 / 指标 -------------------------------------------------------

    def _wait_ready(self) -> None:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(self.addr, timeout=2) as sock:
                    _raw_send(sock, p.make_msg(p.PING))
                    if _raw_recv(sock)["type"] == p.PONG:
                        return
            except OSError:
                time.sleep(0.05)
        raise TimeoutError("exchange 未就绪")

    def _shutdown_all(self) -> None:
        try:
            with socket.create_connection(self.addr, timeout=5) as ctrl:
                _raw_send(ctrl, p.make_msg(p.PING))
                _raw_recv(ctrl)
                _raw_send(ctrl, p.make_msg(p.SHUTDOWN))
                _raw_recv(ctrl)
        except OSError:
            pass
        # 给子进程一点时间自行退出
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if all(p.poll() is not None for p in self.procs.values()):
                break
            time.sleep(0.05)
        for name, proc in self.procs.items():
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            for stream in (proc.stdout, proc.stderr):
                if stream is not None and not stream.closed:
                    stream.close()

    def _collect(self) -> dict:
        wall = self.end_wall - self.start_wall

        got_agg: dict[str, dict] = {}
        worker_summaries = []
        final_epochs: set[int] = set()
        for part in range(self.conf.cfg.num_partitions):
            path = os.path.join(self.conf.workdir, f"worker-p{part}", "result.json")
            with open(path, encoding="utf-8") as fh:
                payload = json.load(fh)
            final_epochs.add(int(payload.get("epoch", 0)))
            for key, agg in payload["agg"].items():
                got_agg[key] = agg
            worker_summaries.append({
                "partition": part,
                "processed": payload["processed"],
                "duplicates": payload["duplicates"],
                "keys": len(payload["agg"]),
            })

        # 全阶段回退会切换数据代次；参考结果必须按最终代次确定性重生成，
        # 否则会把"代次不同但各自正确"的结果误判为偏差
        final_epoch = max(final_epochs, default=0)
        records = generate_records(self.conf.cfg, epoch=final_epoch)
        reference = reference_aggregate(records)

        deviation = _compare(reference, got_agg)
        network = _load_network_stats(self.conf.workdir, self.conf.cfg.num_records)

        return {
            "mode": self.conf.mode,
            "workdir": self.conf.workdir,
            "wall_seconds": round(wall, 4),
            "final_epoch": final_epoch,
            "swap_events": self.swap_log,
            "workers": worker_summaries,
            "network": network,
            "deviation": deviation,
            "config": {
                "workload": asdict(self.conf.cfg),
                "compute_delay": self.conf.compute_delay,
                "journal_delay": self.conf.journal_delay,
            },
        }


# --------------------------------------------------------------------------- #
# 正确性对比
# --------------------------------------------------------------------------- #

def _compare(reference: dict[str, dict], got: dict[str, dict]) -> dict:
    ref_keys = set(reference)
    got_keys = set(got)
    missing = sorted(ref_keys - got_keys)
    unexpected = sorted(got_keys - ref_keys)

    count_diff = 0
    sum_abs_sum_err = 0.0
    max_rel_err = 0.0
    per_key: list[dict] = []
    for key in sorted(ref_keys & got_keys):
        ref = reference[key]
        cur = got[key]
        dc = int(cur["count"]) - int(ref["count"])
        count_diff += abs(dc)
        abs_err = abs(float(cur["sum"]) - float(ref["sum"]))
        sum_abs_sum_err += abs_err
        rel = abs_err / abs(ref["sum"]) if ref["sum"] else 0.0
        max_rel_err = max(max_rel_err, rel)
        if dc != 0 or rel > 1e-9:
            per_key.append({
                "key": key,
                "ref_count": ref["count"],
                "got_count": cur["count"],
                "ref_sum": round(ref["sum"], 4),
                "got_sum": round(cur["sum"], 4),
                "rel_err": round(rel, 6),
            })

    total_ref_records = sum(v["count"] for v in reference.values())
    return {
        "correct": not missing and not unexpected and count_diff == 0
        and max_rel_err < 1e-9,
        "missing_keys": missing,
        "unexpected_keys": unexpected,
        "total_count_abs_diff": count_diff,
        "count_relative_diff": round(count_diff / total_ref_records, 6),
        "sum_abs_sum_error": round(sum_abs_sum_err, 4),
        "max_relative_sum_error": round(max_rel_err, 6),
        "diverged_keys_sample": per_key[:10],
    }


def _load_network_stats(workdir: str, num_records: int) -> dict:
    def load(name: str) -> dict:
        path = os.path.join(workdir, name)
        try:
            with open(path, encoding="utf-8") as fh:
                return json.load(fh)
        except FileNotFoundError:
            return {}

    source = load("source-stats.json")
    exchange = load("exchange-stats.json")
    workers = []
    for name in sorted(os.listdir(workdir)):
        if name.startswith("worker-p"):
            stats = load(os.path.join(name, "stats.json"))
            if stats:
                workers.append(stats)

    total_bytes = sum(
        int(n.get("bytes_sent", 0)) for n in (source, exchange, *workers)
    )
    total_recv = sum(
        int(n.get("bytes_recv", 0)) for n in (source, exchange, *workers)
    )
    # 重发分片以交换层去重口径为准（同一分片多次重连只计一次），
    # 不再累加各 worker 的接收侧计数
    total_resent = int(exchange.get("shards_resent", 0))
    return {
        "total_bytes_sent": total_bytes,
        "total_bytes_recv": total_recv,
        "shards_resent": total_resent,
        "epochs": source.get("epochs_sent", []),
        "source": {k: source.get(k) for k in
                   ("bytes_sent", "bytes_recv", "msgs_sent", "msgs_recv",
                    "epochs_started", "epochs_sent")},
        "exchange": {k: exchange.get(k) for k in
                     ("bytes_sent", "bytes_recv", "msgs_sent", "msgs_recv",
                      "shards_resent", "epochs_started")},
        "workers": [{k: w.get(k) for k in
                     ("name", "bytes_sent", "bytes_recv", "msgs_sent",
                      "msgs_recv", "shards_resent")} for w in workers],
    }


def _project_root() -> str:
    from . import __file__ as pkg_file
    return os.path.dirname(os.path.dirname(os.path.abspath(pkg_file)))


def run_experiment(mode: str, base_workdir: str,
                   swaps: list[SwapEvent] | None = None,
                   cfg: WorkloadConfig | None = None,
                   compute_delay: float = 0.002,
                   journal_delay: float = 0.0) -> dict:
    """跑一次完整实验并返回结果 dict。"""
    conf = ExperimentConfig(
        mode=mode,
        workdir=os.path.join(base_workdir, mode),
        cfg=cfg or WorkloadConfig(),
        swaps=swaps or [],
        compute_delay=compute_delay,
        journal_delay=journal_delay,
    )
    driver = ExperimentDriver(conf)
    return driver.run()
