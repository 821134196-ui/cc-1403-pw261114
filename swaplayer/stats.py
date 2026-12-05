"""网络与处理指标计数器。"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field


@dataclass
class Stats:
    """线程安全的字节 / 消息 / 重发计数。"""

    name: str = "node"
    bytes_sent: int = 0
    bytes_recv: int = 0
    msgs_sent: int = 0
    msgs_recv: int = 0
    shards_resent: int = 0          # 重发的分片数（attempt > 1）
    epochs_started: int = 0         # 全阶段回退次数（含首轮 epoch 0）
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_send(self, nbytes: int) -> None:
        with self._lock:
            self.bytes_sent += nbytes
            self.msgs_sent += 1

    def record_recv(self, nbytes: int) -> None:
        with self._lock:
            self.bytes_recv += nbytes
            self.msgs_recv += 1

    def record_resend(self, count: int = 1) -> None:
        with self._lock:
            self.shards_resent += count

    def record_epoch(self) -> None:
        with self._lock:
            self.epochs_started += 1

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "name": self.name,
                "bytes_sent": self.bytes_sent,
                "bytes_recv": self.bytes_recv,
                "msgs_sent": self.msgs_sent,
                "msgs_recv": self.msgs_recv,
                "shards_resent": self.shards_resent,
                "epochs_started": self.epochs_started,
            }
