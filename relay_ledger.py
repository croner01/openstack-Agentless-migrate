"""中转机迁移台账：卷任务记录的持久化。

台账是"资源不堆积"的前提：凡由平台创建的资源都必须先登记再操作，
服务启动时用台账与云上实际资源对账。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from json_store import (
    atomic_write_json,
    dump_dataclass_records,
    load_dataclass_records,
)


@dataclass
class VolumeTaskRecord:
    job_id: str
    vm_id: str
    volume_id: str
    phase: str = "queued"
    #: 进入当前阶段的时刻（秒）。``updated_at`` 会被长等待里的 ``on_wait`` 每 60s
    #: 刷新（对账 GC 靠它判"这份台账还新鲜"），拿它当阶段起点会把「打快照 3 小时」
    #: 显示成「已等待 ≤60s」——这正是页面看不出"卡在哪一步"的原因之一。
    phase_since: float = 0.0
    snapshot_id: str = ""
    derived_volume_id: str = ""
    target_volume_id: str = ""
    source_relay_id: str = ""
    target_relay_id: str = ""
    copied_bytes: int = 0
    total_bytes: int = 0
    skipped_bytes: int = 0
    attach_state: str = ""
    retry_count: int = 0
    created_at: float = 0.0
    updated_at: float = 0.0
    source_cloud: str = ""
    target_cloud: str = ""
    #: 失败保留：phase=failed_retained 时，派生卷/快照保留到的时间戳（秒）。
    #: 保留期内人工重试可以直接复用，不必再等存储侧打快照 + 派生；0 表示
    #: 没有保留期（老记录/已释放），由对账按静默时长兜底回收。
    retained_until: float = 0.0
    #: 保留原因（失败摘要），前端提示用，避免只看到一个"失败"。
    retain_reason: str = ""

    @property
    def key(self) -> str:
        return f"{self.job_id}:{self.volume_id}"


def set_phase(
    record: Any, phase: str, *, now: float, previous: str | None = None
) -> None:
    """切到新阶段；只有阶段真的变化时才刷新 ``phase_since``。

    阶段停留时长（页面「已等待」/诊断「处于「打快照」已 Nh」）以它为起点，
    而 ``updated_at`` 只服务对账 GC 的新鲜度判断，两者不能混用。

    ``previous`` 供"先把新阶段写进对象、再决定是否重置起点"的调用方
    （如编排层的 ``_save``）显式传入变化前的阶段；不传时按对象当前值判断。
    """
    before = (
        str(getattr(record, "phase", "") or "") if previous is None else str(previous or "")
    )
    if before != str(phase or ""):
        record.phase_since = now
    record.phase = phase


class Ledger:
    """JSON 落盘的卷任务台账，路径形如 uploads/relay-ledger-<job>.json。"""

    def __init__(self, path: Path | str):
        self.path = Path(path)
        self._records: dict[str, VolumeTaskRecord] = {}
        # 并发准备（打快照/派生卷）时会有多个线程同时写台账，页面轮询也在
        # 同时读；没有锁的话 upsert 可能撞上 dump 的迭代，或丢掉更新的记录。
        self._lock = threading.RLock()

    @classmethod
    def load(cls, path: Path | str) -> "Ledger":
        ledger = cls(path)
        for record in load_dataclass_records(
            ledger.path, key="records", cls=VolumeTaskRecord
        ):
            ledger._records[record.key] = record
        return ledger

    def get(self, job_id: str, volume_id: str) -> VolumeTaskRecord | None:
        with self._lock:
            return self._records.get(f"{job_id}:{volume_id}")

    def all(self) -> list[VolumeTaskRecord]:
        with self._lock:
            return list(self._records.values())

    def prune(
        self,
        *,
        prunable_phases: set[str],
        max_age_seconds: float,
        now: float | None = None,
    ) -> int:
        """回收已完结且超过保留期的台账记录，避免台账文件无限增长。

        只清理明确完结的阶段（done/cleaned）；"failed_retained" 是留给对账
        重试的指针，不能在这里丢掉。
        """
        current = time.time() if now is None else now
        cutoff = current - max_age_seconds
        with self._lock:
            stale = [
                key
                for key, record in self._records.items()
                if record.phase in prunable_phases
                and (record.updated_at or record.created_at or 0.0) < cutoff
            ]
            for key in stale:
                self._records.pop(key, None)
        return len(stale)

    def upsert(self, record: VolumeTaskRecord) -> VolumeTaskRecord:
        with self._lock:
            existing = self._records.get(record.key)
            if existing is not None and not record.created_at:
                record.created_at = existing.created_at
            self._records[record.key] = record
        return record

    def save(self) -> None:
        with self._lock:
            payload = dump_dataclass_records(list(self._records.values()), key="records")
        atomic_write_json(self.path, payload, prefix=".relay-ledger-")
