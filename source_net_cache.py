"""源 VM 网卡/卷摘要的进程内短 TTL 缓存。

UI 会在「加载清单 → 全选 → 提交前刷新」多条路径上重复要同一批 VM 的网卡信息，
而后端每取一次都要拉整项目的 ports/subnets/volumes。Neutron/Cinder 慢的时候
这几秒会叠加在勾选和提交上；同一批 VM 在 TTL 内复用结果即可省掉重复取数。

两条刻意的取舍：

* **失败结果不入缓存**。源 VM 不存在、端口查询报错这类结果只带 ``error``，
  缓存住会让行内「重试」一直拿到同一份旧错误，所以它们每次都回源重查。
* **指纹不含密码**。指纹只由 auth_url/用户/项目/域/区域拼出：密码轮换不该
  让同一批 VM 的网卡信息失效，而不同项目/不同用户之间也不会串味。
"""
from __future__ import annotations

import hashlib
import json
import threading
import time
from collections.abc import Callable
from typing import Any


def source_fingerprint(auth_args: dict[str, Any]) -> str:
    """按「同一套源端凭据 + 同一个项目」生成指纹；密码不参与。"""
    material = {
        key: str(auth_args.get(key) or "")
        for key in (
            "auth_url",
            "username",
            "user_domain_name",
            "project_id",
            "project_name",
            "project_domain_name",
            "region_name",
            "interface",
        )
        if auth_args.get(key)
    }
    payload = json.dumps(material, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


class SourceNetworkCache:
    """``(指纹, VM 键) -> (过期时间, 摘要)``，带 TTL 与容量上限。

    ``ttl_seconds <= 0`` 等价于关闭缓存（每次都回源，方便排障）。服务是
    ``threaded=True`` 起的，所有读写都在同一把锁里完成。
    """

    def __init__(
        self,
        ttl_seconds: float = 60.0,
        max_entries: int = 5000,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.ttl_seconds = max(0.0, float(ttl_seconds))
        self.max_entries = max(1, int(max_entries))
        self._clock = clock or time.monotonic
        self._lock = threading.Lock()
        self._entries: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
        self._volume_types: dict[str, tuple[float, list[dict[str, Any]]]] = {}

    # ---------- 键 ----------

    @staticmethod
    def vm_keys(vm_name: str, server_id: str = "") -> list[str]:
        """同一台 VM 同时按 id 与名称建索引：请求里带没带 id 都能命中。"""
        keys: list[str] = []
        if server_id:
            keys.append("id:" + server_id)
        if vm_name:
            keys.append("name:" + vm_name)
        return keys

    # ---------- 网卡/卷摘要 ----------

    def lookup(
        self, fingerprint: str, pairs: list[tuple[str, str]]
    ) -> tuple[dict[str, dict[str, Any]], list[tuple[str, str]]]:
        """返回 ``(命中的 {vm_name: 摘要}, 需要回源取的 pairs)``。"""
        hits: dict[str, dict[str, Any]] = {}
        misses: list[tuple[str, str]] = []
        now = self._clock()
        with self._lock:
            for vm_name, server_id in pairs:
                brief = self._find(fingerprint, vm_name, server_id, now)
                if brief is None:
                    misses.append((vm_name, server_id))
                else:
                    hits[vm_name] = brief
        return hits, misses

    def _find(
        self, fingerprint: str, vm_name: str, server_id: str, now: float
    ) -> dict[str, Any] | None:
        for key in self.vm_keys(vm_name, server_id):
            item = self._entries.get((fingerprint, key))
            if item is None:
                continue
            expires_at, brief = item
            if expires_at > now:
                return brief
        return None

    def store(self, fingerprint: str, briefs: dict[str, dict[str, Any]]) -> None:
        """写入成功结果；带 ``error`` 的条目跳过（留给「重试」回源）。"""
        if self.ttl_seconds <= 0:
            return
        now = self._clock()
        expires_at = now + self.ttl_seconds
        with self._lock:
            for vm_name, brief in briefs.items():
                if not isinstance(brief, dict) or brief.get("error"):
                    continue
                server_id = str(brief.get("server_id") or "")
                for key in self.vm_keys(str(vm_name), server_id):
                    self._entries[(fingerprint, key)] = (expires_at, brief)
            self._evict(now)

    # ---------- 卷类型 ----------

    def lookup_volume_types(self, fingerprint: str) -> list[dict[str, Any]] | None:
        with self._lock:
            item = self._volume_types.get(fingerprint)
            if item is None:
                return None
            expires_at, types = item
            if expires_at <= self._clock():
                return None
            return types

    def store_volume_types(
        self, fingerprint: str, volume_types: list[dict[str, Any]]
    ) -> None:
        if self.ttl_seconds <= 0:
            return
        with self._lock:
            self._volume_types[fingerprint] = (
                self._clock() + self.ttl_seconds,
                list(volume_types or []),
            )

    # ---------- 维护 ----------

    def _evict(self, now: float) -> None:
        """超容量先清过期项，再按过期时间淘汰最旧的，保证内存有上限。"""
        if len(self._entries) <= self.max_entries:
            return
        for key, (expires_at, _brief) in list(self._entries.items()):
            if expires_at <= now:
                del self._entries[key]
        overflow = len(self._entries) - self.max_entries
        if overflow <= 0:
            return
        ordered = sorted(self._entries.items(), key=lambda item: item[1][0])
        for key, _item in ordered[:overflow]:
            self._entries.pop(key, None)

    def clear(self) -> None:
        """清空（测试与排障用）。"""
        with self._lock:
            self._entries.clear()
            self._volume_types.clear()
