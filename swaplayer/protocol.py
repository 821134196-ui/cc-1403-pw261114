"""线路协议与确定性工作负载。

线路帧格式：4 字节大端长度前缀 + JSON 负载。所有消息都是 dict，带 ``type`` 字段。

消息类型
--------
控制面（driver <-> exchange，复用同一 TCP 端口，用首条消息区分角色）：
    REGISTER_WORKER / HELLO_SOURCE / SWAP / POLL / STATS / STAGE_DONE /
    PING / PONG / SHUTDOWN
数据面（source <-> exchange）：
    START / SHARD / SOURCE_DONE / RESEND_ALL
数据面（worker <-> exchange）：
    HANDSHAKE / RESYNC / ACK / RESEND / RESULT

工作负载是确定性的：同样的 (seed, epoch, n) 永远生成同样的记录序列，
因此全阶段回退时 source 可以精确重放整批数据。
"""

from __future__ import annotations

import hashlib
import json
import socket
from dataclasses import dataclass
from typing import Any, Iterable

# ---------------------------------------------------------------------------
# 消息类型常量
# ---------------------------------------------------------------------------

# 角色注册 / 握手
HELLO_SOURCE = "HELLO_SOURCE"
REGISTER_WORKER = "REGISTER_WORKER"
HANDSHAKE = "HANDSHAKE"

# 控制面
SWAP = "SWAP"                  # driver 通知 exchange 某分区进程要被替换
POLL = "POLL"
STATS = "STATS"
STAGE_DONE = "STAGE_DONE"
PING = "PING"
PONG = "PONG"
SHUTDOWN = "SHUTDOWN"

# 数据面 source -> exchange
START = "START"
SHARD = "SHARD"
SOURCE_DONE = "SOURCE_DONE"
RESEND_ALL = "RESEND_ALL"      # 全阶段回退：source 重放整批（新 epoch）

# 数据面 worker -> exchange
RESYNC = "RESYNC"              # 新进程上线后请求对齐确认边界
ACK = "ACK"
RESULT = "RESULT"

# exchange -> worker
RESEND = "RESEND"              # 按分片重发未确认缓存
NEW_EPOCH = "NEW_EPOCH"        # 全阶段回退：通知存活 worker 清空旧代次状态

# 交换模式（命令行 / 实验配置使用）
MODE_SHARD = "shard"           # 按分片重发：只补发未确认分片
MODE_ROLLBACK = "rollback"     # 全阶段回退：整批重放（新 epoch）
MODE_NAIVE = "naive"           # 基线：无去重、无边界对齐，崩溃后整批重投


def make_msg(mtype: str, **fields: Any) -> dict:
    """构造一条消息。"""
    msg = {"type": mtype}
    msg.update(fields)
    return msg


# ---------------------------------------------------------------------------
# 长度前缀帧
# ---------------------------------------------------------------------------

_HEADER = 4
_MAX_FRAME = 64 * 1024 * 1024  # 64MiB 上限，防止畸形长度把内存吃满


def send_msg(sock: socket.socket, msg: dict) -> int:
    """发送一帧，返回线上字节数（含 4 字节长度头）。"""
    payload = json.dumps(msg, separators=(",", ":")).encode("utf-8")
    frame = len(payload).to_bytes(_HEADER, "big") + payload
    sock.sendall(frame)
    return len(frame)


def _recv_exact(sock: socket.socket, n: int) -> bytes | None:
    """精确读取 n 字节；对端关闭返回 None。"""
    chunks: list[bytes] = []
    remaining = n
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_msg(sock: socket.socket) -> dict | None:
    """读取一帧；对端正常关闭返回 None。"""
    header = _recv_exact(sock, _HEADER)
    if header is None:
        return None
    (length,) = int.from_bytes(header, "big"),
    if length <= 0 or length > _MAX_FRAME:
        raise ValueError(f"非法帧长度: {length}")
    payload = _recv_exact(sock, length)
    if payload is None:
        raise ConnectionError("收到帧头后连接中断")
    return json.loads(payload.decode("utf-8"))


# ---------------------------------------------------------------------------
# 确定性工作负载
# ---------------------------------------------------------------------------

def _lcg(seed: int) -> Iterable[int]:
    """48 位 LCG（Numerical Recipes 参数），纯标准库、跨进程确定性。"""
    state = seed & ((1 << 48) - 1)
    modulus = 1 << 48
    while True:
        state = (25214903917 * state + 11) % modulus
        yield state


def shard_id(epoch: int, partition: int, index: int) -> str:
    """分片全局唯一标识：epoch 区分回退重放的代次。"""
    return f"e{epoch}:p{partition}:s{index}"


def parse_shard(sid: str) -> tuple[int, int, int]:
    """解析 ``shard_id``，返回 (epoch, partition, index)。"""
    ep, part, idx = sid.split(":")
    return int(ep[1:]), int(part[1:]), int(idx[1:])


def key_partition(key: str, num_partitions: int) -> int:
    """稳定哈希分区（不能用内置 hash()，它带进程级盐）。"""
    digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % num_partitions


@dataclass(frozen=True)
class WorkloadConfig:
    num_records: int = 4000
    num_keys: int = 200
    num_partitions: int = 4
    shard_size: int = 25          # 每个分片承载的记录数
    seed: int = 20261205


def generate_records(cfg: WorkloadConfig, epoch: int) -> list[dict]:
    """确定性生成整批记录：[(id, key, value)]，同一 epoch 任意进程结果一致。"""
    rng = _lcg(cfg.seed ^ (epoch * 0x9E3779B97F4A7C15 & ((1 << 48) - 1)))
    records: list[dict] = []
    for i in range(cfg.num_records):
        # 少量热 key，让分组结果非平凡（部分 key 记录很多）
        hot = next(rng) % 100 < 20
        if hot:
            key = f"k{next(rng) % max(2, cfg.num_keys // 10)}"
        else:
            key = f"k{next(rng) % cfg.num_keys}"
        value = (next(rng) % 1000) / 10.0
        records.append({"id": i, "key": key, "value": value})
    return records


def build_shards(records: list[dict], cfg: WorkloadConfig, epoch: int) -> dict[int, list[dict]]:
    """按 key 分区，再把每个分区切成固定大小的分片。

    返回 {partition: [shard, ...]}，shard 结构见 :func:`make_shard`。
    """
    buckets: dict[int, list[dict]] = {p: [] for p in range(cfg.num_partitions)}
    for rec in records:
        buckets[key_partition(rec["key"], cfg.num_partitions)].append(rec)

    out: dict[int, list[dict]] = {}
    for partition, recs in buckets.items():
        shards: list[dict] = []
        for index, start in enumerate(range(0, len(recs), cfg.shard_size)):
            chunk = recs[start:start + cfg.shard_size]
            shards.append(make_shard(epoch, partition, index, chunk))
        out[partition] = shards
    return out


def make_shard(epoch: int, partition: int, index: int, records: list[dict],
               attempt: int = 1) -> dict:
    """构造分片消息。``attempt`` 从 1 开始，每次重发 +1，用于网络放大统计。"""
    return make_msg(
        SHARD,
        sid=shard_id(epoch, partition, index),
        epoch=epoch,
        partition=partition,
        index=index,
        attempt=attempt,
        records=records,
    )


def reference_aggregate(records: list[dict]) -> dict[str, dict]:
    """驱动端独立计算的参考分组结果：key -> {count, sum, min, max}。"""
    out: dict[str, dict] = {}
    for rec in records:
        agg = out.get(rec["key"])
        if agg is None:
            out[rec["key"]] = {
                "count": 1, "sum": rec["value"],
                "min": rec["value"], "max": rec["value"],
            }
        else:
            agg["count"] += 1
            agg["sum"] += rec["value"]
            if rec["value"] < agg["min"]:
                agg["min"] = rec["value"]
            if rec["value"] > agg["max"]:
                agg["max"] = rec["value"]
    return out
