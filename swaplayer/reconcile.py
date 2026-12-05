"""确认边界与旧缓存对齐（交换层的核心纯逻辑，便于单测）。

场景
----
worker 进程 P 被替换时，它负责的分区上可能还有一批分片"已发送但未确认"。
新进程 P' 启动后：

1. P' 重放本地持久化 journal，得到旧缓存中已经持久化的分片集合 ``acked``；
2. exchange 端保存着该分区的确认边界 ``acked`` 与全部已路由分片缓存 ``cache``；
3. 双方对齐：exchange 以 P' 上报的边界为准（journal 先于 ACK 落盘，
   P' 的集合一定是 exchange 集合的前缀子集），只重发差集；
4. P' 对重放期与重发期收到的分片统一按 sid 去重——重复启动不会重复聚合。

全阶段回退（rollback）则不做对齐：整代缓存作废，新 epoch 整批重放。
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class PartitionBoundary:
    """exchange 为一个分区维护的发送/确认状态。"""

    partition: int
    epoch: int = 0
    cache: dict[str, dict] = field(default_factory=dict)
    """所有已路由分片（含已确认），sid -> shard。"""
    acked: set[str] = field(default_factory=set)
    """确认边界：已经收到 ACK 的 sid。"""
    attempted: set[str] = field(default_factory=set)
    """已经重发过至少一次的 sid，用于网络放大去重统计。"""
    resync_count: int = 0
    """该分区收到的 RESYNC 对齐次数（首次注册 vs 进程替换）。"""
    expected: int = 0
    """该分区当前 epoch 期望的分片总数（source 流式发送时逐步可知）。"""
    total_announced: bool = False

    @property
    def pending(self) -> list[str]:
        """边界之外、尚未确认的分片 sid，按分片 index 排序保证重发确定。"""
        return sorted(
            (sid for sid in self.cache if sid not in self.acked),
            key=lambda sid: _sid_index(sid),
        )

    def is_complete(self) -> bool:
        return (
            self.total_announced
            and len(self.cache) == self.expected
            and len(self.acked) == self.expected
        )

    def reset_epoch(self, epoch: int) -> None:
        """全阶段回退：清空代次内全部状态，等待新 epoch 的分片。"""
        self.epoch = epoch
        self.cache.clear()
        self.acked.clear()
        self.attempted.clear()
        self.resync_count = 0
        self.expected = 0
        self.total_announced = False

    def realign(self, worker_acked: set[str]) -> list[str]:
        """按 worker 上报的旧缓存边界对齐，返回需要重发的 sid 列表。

        前置不变量：worker 先落盘后回 ACK，因此 worker_acked ⊆ self.acked。
        若发现 worker 报出了 exchange 不认识的 sid（不可能但要防御），
        抛错而不是静默吞掉。
        """
        unknown = worker_acked - set(self.cache)
        if unknown:
            raise RuntimeError(
                f"分区 {self.partition} 对齐失败：worker 上报了未知分片 "
                f"{sorted(unknown)[:3]}..."
            )
        # 以 worker 的持久化边界为准：exchange 多记的 ACK 视为未确认，
        # 退回重发（对应 ACK 在网络上丢失、但分片其实已落盘的极端情况，
        # worker 端仍会按 sid 去重，不会重复聚合）。
        self.acked = set(worker_acked)
        return self.pending

    def resend_shards(self, sids: list[str]) -> list[dict]:
        """取需要重发的分片并把 attempt +1（用于网络放大统计）。"""
        out: list[dict] = []
        for sid in sids:
            shard = dict(self.cache[sid])
            shard["attempt"] = int(shard.get("attempt", 1)) + 1
            out.append(shard)
        return out


def _sid_index(sid: str) -> int:
    return int(sid.rsplit(":", 1)[1][1:])


def dedup_for_worker(
    incoming_sid: str,
    worker_acked: set[str],
) -> bool:
    """worker 端去重判定：返回 True 表示新分片需要处理，False 表示重复丢弃。"""
    if incoming_sid in worker_acked:
        return False
    worker_acked.add(incoming_sid)
    return True
