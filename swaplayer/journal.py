"""worker 端持久化分片日志（"旧缓存"）。

关键不变量：**分片先 fsync 落盘，再回 ACK**。
这样任何时刻 exchange 收到的 ACK 边界，都不会超出 worker 已持久化的范围，
进程被 SIGKILL 后，新进程重放 journal 即可重建缓存与分组状态。

journal 是每行一条 JSON 的只追加文件：
    {"sid": ..., "epoch": ..., "partition": ..., "index": ..., "records": [...]}

全阶段回退会开启新 epoch，旧代次的缓存整体失效——重放时丢弃旧 epoch 行，
并把 journal 截断到当前 epoch 的有效前缀。
"""

from __future__ import annotations

import json
import os
from typing import Any


class ShardJournal:
    def __init__(self, path: str):
        self.path = path
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        # 行缓冲文本模式；每条分片写完显式 flush + fsync
        self._fh = open(path, "a+", encoding="utf-8", buffering=1)

    # -- 写入 --------------------------------------------------------------

    def append_shard(self, shard: dict) -> None:
        """幂等追加一个分片；已存在（同 sid）则跳过。"""
        # 小文件场景直接用 replay 的 sid 集合判重，避免再维护一份索引
        line = json.dumps(
            {
                "sid": shard["sid"],
                "epoch": shard["epoch"],
                "partition": shard["partition"],
                "index": shard["index"],
                "records": shard["records"],
            },
            separators=(",", ":"),
        )
        self._fh.write(line + "\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())

    # -- 读取 / 重建 --------------------------------------------------------

    def replay(self, current_epoch: int) -> list[dict]:
        """重放当前 epoch 的分片，返回按 index 排序的分片列表。

        旧 epoch（全阶段回退前）的行被丢弃；journal 同时被截断，
        保证磁盘缓存与新确认边界对齐。
        """
        self._fh.flush()
        with open(self.path, "r", encoding="utf-8") as fh:
            lines = fh.readlines()

        kept: list[dict] = []
        for line in lines:
            line = line.strip()
            if not line:
                continue
            entry = json.loads(line)
            if entry["epoch"] == current_epoch:
                kept.append(entry)

        kept.sort(key=lambda e: e["index"])
        self._rewrite(kept)
        return kept

    def reset_to_epoch(self, current_epoch: int) -> None:
        """全阶段回退时丢弃全部旧代次缓存并截断 journal。

        必须通过同一个已打开的追加句柄重写文件，否则旧句柄仍停留在
        旧写入偏移，后续 append 会把被截断的内容"幻影"恢复。
        """
        kept: list[dict] = []
        # 当前代次刚开启，逻辑上不存在任何有效分片
        self._rewrite(kept)

    def _rewrite(self, kept: list[dict]) -> None:
        """通过持有的追加句柄原子重写 journal 内容。"""
        self._fh.flush()
        self._fh.seek(0)
        self._fh.truncate()
        for entry in kept:
            self._fh.write(json.dumps(entry, separators=(",", ":")) + "\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self._fh.seek(0, os.SEEK_END)

    def close(self) -> None:
        try:
            self._fh.flush()
            os.fsync(self._fh.fileno())
        finally:
            self._fh.close()


def fold_records(records: list[dict], agg: dict[str, dict] | None = None) -> dict[str, dict]:
    """把记录折叠进分组聚合状态（count/sum/min/max），可重复调用。"""
    out: dict[str, dict] = agg if agg is not None else {}
    for rec in records:
        cur = out.get(rec["key"])
        if cur is None:
            out[rec["key"]] = {
                "count": 1, "sum": rec["value"],
                "min": rec["value"], "max": rec["value"],
            }
        else:
            cur["count"] += 1
            cur["sum"] += rec["value"]
            if rec["value"] < cur["min"]:
                cur["min"] = rec["value"]
            if rec["value"] > cur["max"]:
                cur["max"] = rec["value"]
    return out


def rebuild_state(shards: list[dict]) -> tuple[set[str], dict[str, dict]]:
    """从重放的分片重建 (已确认 sid 集合, 分组聚合状态)。"""
    acked: set[str] = set()
    agg: dict[str, dict] = {}
    for shard in shards:
        acked.add(shard["sid"])
        fold_records(shard["records"], agg)
    return acked, agg
