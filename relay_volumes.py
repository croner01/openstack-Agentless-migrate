"""卷生命周期：源快照、派生卷、挂载卸载与清理。

源卷全程不 detach，派生卷是唯一拷贝源；所有资源都以台账为准登记与回收。
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, Callable

from env_utils import env_float

from openstack_utils import (
    derive_ready_timeout,
    snapshot_ready_timeout_default,
    volume_ready_timeout_default,
)

#: 挂载 / 卸载卷的等待上限（秒）。与"建卷"不同：Cinder 卡在 attaching 不会自己
#: 往前走（通常意味着宿主机连不上存储后端），保留一个可预期上限、超时后走
#: 卸载回滚，比无限等待更安全。实测一次 libvirt 热插盘失败后卷一直 available，
#: 1800s 的上限让一块盘白占槽位半小时，因此默认收到 600s；商业存储上确实需
#: 要放宽时用 MIGRATION_ATTACH_READY_TIMEOUT 或作业表单覆盖，0 = 不限时。
ATTACH_READY_TIMEOUT_SECONDS = 600.0

#: 挂载命令发出后，至少等这么久再判"attachment 记录缺失"：Nova/Cinder 登记
#: attachment 有延迟，过早判定会把正常挂载误判成失败。
ATTACH_FAILURE_GRACE_SECONDS = 60.0

#: 识别到挂载失败后自动重试一次；仍失败才进入人工重试。
ATTACH_AUTO_RETRIES = 1
ATTACH_RETRY_BACKOFF_SECONDS = 10.0

#: 失败收尾时把卷从中转机卸下来的等待上限（秒）。这不是数据面操作，正常
#: 几秒就完成；给一个短上限是为了不让"卸载卡住"拖慢失败/保留状态的呈现。
PARK_DETACH_TIMEOUT_SECONDS = 300.0


def attach_ready_timeout() -> float:
    """挂载 / 卸载卷的等待上限，MIGRATION_ATTACH_READY_TIMEOUT 可覆盖。"""
    return env_float(
        "MIGRATION_ATTACH_READY_TIMEOUT",
        ATTACH_READY_TIMEOUT_SECONDS,
        minimum=0.0,
    )


@dataclass
class SourceCopy:
    snapshot_id: str
    derived_volume_id: str


def _raise_quota_hint(exc: Exception, *, side: str, size: int, volume_type: str) -> None:
    """把 Cinder 配额拒绝翻译成可操作的提示，其它异常原样抛出。"""
    text = str(exc)
    if "quota" not in text.lower():
        raise exc
    used = volume_type or "__DEFAULT__（未指定卷类型）"
    raise RuntimeError(
        f"{side}卷创建被配额拒绝：请求 {size}G，卷类型 {used}。"
        "请在页面为该侧指定一个有配额的卷类型，或让云管理员调整 "
        f"gigabytes_{volume_type or '__DEFAULT__'} 配额。原始错误：{text}"
    ) from exc


class VolumeLifecycle:
    """卷生命周期：源快照、派生卷、挂载卸载与清理。

    ``ready_timeout`` / ``snapshot_timeout`` 是作业级覆盖（秒）：给了就原样用，
    留空则按环境变量基线 + 卷容量自适应。商业存储上「打快照 → 派生卷」多半是
    存储侧全量拷贝，耗时与卷大小成正比；两者默认都是 0 = 不限时（只按 60s
    打点），避免云上还在建盘、平台已经判失败并回收资源。

    ``should_stop`` 是取消/停机回调：不限时等待必须能被用户取消，否则作业
    取消后工作线程会一直挂在轮询里。
    """

    def __init__(
        self,
        source_os: Any,
        target_os: Any,
        *,
        ready_timeout: float | None = None,
        snapshot_timeout: float | None = None,
        attach_timeout: float | None = None,
        should_stop: Callable[[], bool] | None = None,
        sleeper: Callable[[float], None] | None = None,
    ):
        self.source_os = source_os
        self.target_os = target_os
        self.ready_timeout = float(ready_timeout) if ready_timeout else None
        self.snapshot_timeout = float(snapshot_timeout) if snapshot_timeout else None
        self.attach_timeout = (
            float(attach_timeout) if attach_timeout is not None else None
        )
        self.should_stop = should_stop
        self.sleeper = sleeper or time.sleep

    def _attach_timeout(self) -> float:
        """挂载/卸载等待上限：作业表单优先，否则取环境变量兜底（默认 600s）。"""
        if self.attach_timeout is not None:
            return float(self.attach_timeout)
        return attach_ready_timeout()

    def _stopping(self) -> bool:
        return bool(self.should_stop is not None and self.should_stop())

    def _derive_timeouts(self, size: int) -> tuple[float, float]:
        """返回 (快照等待, 派生卷等待)，单位秒；0 表示不限时。"""
        snapshot = self.snapshot_timeout or derive_ready_timeout(
            snapshot_ready_timeout_default(), size
        )
        volume = self.ready_timeout or derive_ready_timeout(
            volume_ready_timeout_default(), size
        )
        return float(snapshot), float(volume)

    @staticmethod
    def _describe_timeout(seconds: float) -> str:
        return "不限时" if float(seconds or 0) <= 0 else f"{float(seconds):.0f}s"

    def _os_for(self, role: str):
        if role == "source":
            return self.source_os
        if role == "target":
            return self.target_os
        raise ValueError(f"unknown role: {role!r}")

    def _source_volume_type(self, volume_id: str) -> str | None:
        """派生卷默认继承源卷的卷类型：同一阵列、同一配额池，最不容易撞配额。"""
        try:
            volume = self.source_os.get_volume(volume_id)
        except Exception as exc:  # noqa: BLE001 - 读不到就按未指定处理
            logging.debug("[MIGRATION] 读取源卷类型失败 volume=%s: %s", volume_id, exc)
            return None
        value = str(getattr(volume, "volume_type", "") or "").strip()
        return value or None

    def create_source_copy(
        self,
        *,
        volume_id: str,
        vm_name: str,
        index: int,
        size: int = 0,
        volume_type: str | None = None,
        on_wait: Callable[[float], None] | None = None,
        on_created: Callable[["SourceCopy"], None] | None = None,
    ) -> SourceCopy:
        """对源卷打快照并派生一份可挂载的拷贝源。

        ``on_wait`` 在每 60s 打点时回调：这一段的等待可能长达几小时，调用方
        （台账）需要在等待期间保持时间戳新鲜，否则会被对账逻辑当成残留清理。

        ``on_created`` 在资源**刚建出来**时回调（快照建好一次、派生卷建好再
        一次）：等待 available 可能几小时，中途超时/取消时若还没登记，快照与
        派生卷就成了没人认领的孤儿，会一直占着存储配额。
        """
        name = f"mig-{vm_name}-{index}"
        resolved_type = volume_type or self._source_volume_type(volume_id)
        snapshot_timeout, volume_timeout = self._derive_timeouts(size)
        context = f"（源卷派生 {name}，{int(size or 0)}GiB）"
        logging.info(
            "[MIGRATION] 源卷 %s 开始快照派生 %s，等待上限 快照 %s / 派生 %s",
            volume_id,
            context,
            self._describe_timeout(snapshot_timeout),
            self._describe_timeout(volume_timeout),
        )
        snapshot = self.source_os.create_volume_snapshot(volume_id=volume_id, name=name)
        if on_created is not None:
            on_created(SourceCopy(snapshot_id=snapshot.id, derived_volume_id=""))
        self.source_os.wait_snapshot_status(
            snapshot.id,
            timeout=snapshot_timeout,
            context=context,
            should_stop=self.should_stop,
            on_wait=on_wait,
        )
        try:
            derived = self.source_os.create_volume_from_snapshot(
                name=f"{name}-copy",
                snapshot_id=snapshot.id,
                size=size,
                volume_type=resolved_type,
            )
        except Exception as exc:  # noqa: BLE001 - 配额类错误给出可操作提示
            _raise_quota_hint(
                exc, side="源端派生", size=size, volume_type=resolved_type or ""
            )
        if on_created is not None:
            on_created(SourceCopy(snapshot_id=snapshot.id, derived_volume_id=derived.id))
        self.source_os.wait_volume_status(
            derived.id,
            timeout=volume_timeout,
            context=context,
            should_stop=self.should_stop,
            on_wait=on_wait,
        )
        logging.info(
            "[MIGRATION] 源卷派生完成 volume=%s snapshot=%s derived=%s",
            volume_id,
            snapshot.id,
            derived.id,
        )
        return SourceCopy(snapshot_id=snapshot.id, derived_volume_id=derived.id)

    def create_target_volume(
        self,
        *,
        name: str,
        size: int,
        volume_type: str | None = None,
        on_wait: Callable[[float], None] | None = None,
        on_created: Callable[[str], None] | None = None,
    ) -> str:
        """在目标云建空白卷，内容由中转机全量拷贝写入。

        ``on_created`` 在卷刚建出来（还没等 available）时回调，调用方据此立即
        登记 id；等待失败时资源才有主可回收，不会变成孤儿卷。
        """
        try:
            target = self.target_os.create_blank_volume(
                name=name,
                size=size,
                volume_type=volume_type,
            )
        except Exception as exc:  # noqa: BLE001 - 配额类错误给出可操作提示
            _raise_quota_hint(exc, side="目标", size=size, volume_type=volume_type or "")
        if on_created is not None:
            on_created(str(getattr(target, "id", "") or ""))
        self.target_os.wait_volume_status(
            target.id,
            context=f"（目标端空白卷 {name}，{int(size or 0)}GiB）",
            should_stop=self.should_stop,
            on_wait=on_wait,
        )
        return target.id

    def mark_bootable(self, *, volume_id: str, role: str = "target") -> None:
        """把拷完的系统盘标记为可启动，否则 Nova 用 boot_index=0 建机会被拒。"""
        self._os_for(role).set_volume_bootable(volume_id, True)

    def attach(
        self,
        *,
        role: str,
        server_id: str,
        volume_id: str,
        retries: int = ATTACH_AUTO_RETRIES,
    ) -> str:
        """挂载卷并等到 in-use；失败识别后自动重试一次。

        宿主机热插盘失败（libvirt 报错）时 Cinder 卷可能一直是 available，
        旧实现只看卷状态会干等到超时。这里叠加 Nova instance action 与
        attachment 记录两条判据，识别到失败后清理残留再重试一次；仍失败
        才抛错交给上层保留台账/人工重试。
        """
        attempts = max(int(retries), 0) + 1
        last_error: Exception | None = None
        for attempt in range(attempts):
            try:
                return self._attach_once(
                    role=role, server_id=server_id, volume_id=volume_id
                )
            except Exception as exc:  # noqa: BLE001 - 重试后再决定是否抛出
                last_error = exc
                if attempt >= attempts - 1 or self._stopping():
                    raise
                logging.warning(
                    "[MIGRATION] 挂载失败，%.0fs 后自动重试（%s/%s）: %s",
                    ATTACH_RETRY_BACKOFF_SECONDS,
                    attempt + 1,
                    attempts - 1,
                    exc,
                )
                self._sleep_backoff(ATTACH_RETRY_BACKOFF_SECONDS)
        raise last_error  # pragma: no cover - 循环内必返回或抛出

    def _sleep_backoff(self, seconds: float) -> None:
        """可被取消打断的退避等待。"""
        remaining = max(float(seconds), 0.0)
        step = 0.5
        while remaining > 0:
            if self._stopping():
                return
            sleep_for = min(step, remaining)
            self.sleeper(sleep_for)
            remaining -= sleep_for

    def _attach_once(self, *, role: str, server_id: str, volume_id: str) -> str:
        os_utils = self._os_for(role)
        known_actions = self._known_action_ids(os_utils, server_id)
        attachment_id = os_utils.attach_volume(
            server_id=server_id, volume_id=volume_id
        )
        context = f"（{role} 卷挂载到中转机 {server_id}）"
        try:
            # Cinder 的挂载完成状态是 "in-use"（连字符），不是 "in_use"。
            os_utils.wait_volume_status(
                volume_id,
                target="in-use",
                timeout=self._attach_timeout(),
                context=context,
                should_stop=self.should_stop,
                failure_probe=self._attach_failure_probe(
                    os_utils,
                    server_id=server_id,
                    volume_id=volume_id,
                    attachment_id=attachment_id,
                    known_actions=known_actions,
                ),
            )
        except Exception:
            # 挂载失败不能把卷留在 attaching：尽力卸载，否则后续删除会被 Cinder 拒绝。
            try:
                os_utils.detach_volume(server_id=server_id, volume_id=volume_id)
            except Exception:  # noqa: BLE001 - 清理是尽力而为
                logging.exception(
                    "[MIGRATION] 挂载失败后卸载卷也失败 volume=%s server=%s",
                    volume_id,
                    server_id,
                )
            raise
        return attachment_id

    @staticmethod
    def _known_action_ids(os_utils: Any, server_id: str) -> set[str]:
        lister = getattr(os_utils, "list_server_action_ids", None)
        if not callable(lister):
            return set()
        try:
            return set(lister(server_id) or ())
        except Exception:  # noqa: BLE001 - 诊断判据取不到不影响挂载
            return set()

    def _attach_failure_probe(
        self,
        os_utils: Any,
        *,
        server_id: str,
        volume_id: str,
        attachment_id: str,
        known_actions: set[str],
    ) -> Callable[[], str | None]:
        started = time.time()

        def probe() -> str | None:
            detector = getattr(os_utils, "attach_volume_failure", None)
            if callable(detector):
                try:
                    detail = detector(
                        server_id,
                        volume_id,
                        exclude_ids=known_actions,
                        attachment_id=attachment_id,
                    )
                except Exception:  # noqa: BLE001 - 查询失败不误判
                    detail = None
                if detail:
                    return str(detail)
            if time.time() - started < ATTACH_FAILURE_GRACE_SECONDS:
                return None
            finder = getattr(os_utils, "find_volume_attachment", None)
            if callable(finder):
                try:
                    if finder(server_id, volume_id) is None:
                        return (
                            "Nova 未登记卷 attachment（挂载命令可能未下发或已被"
                            "拒绝），卷状态仍未 in-use"
                        )
                except Exception:  # noqa: BLE001 - 查询失败不误判
                    return None
            return None

        return probe

    def detach(
        self,
        *,
        role: str,
        server_id: str,
        volume_id: str,
        force: bool = False,
        timeout: float | None = None,
    ) -> None:
        os_utils = self._os_for(role)
        if not force and os_utils.find_volume_attachment(server_id, volume_id) is None:
            return
        try:
            os_utils.detach_volume(server_id=server_id, volume_id=volume_id)
        except Exception:
            if not force:
                raise
            logging.exception(
                "[MIGRATION] 强制卸载卷失败 volume=%s server=%s", volume_id, server_id
            )
            return
        os_utils.wait_volume_status(
            volume_id,
            target="available",
            timeout=self._attach_timeout() if timeout is None else float(timeout),
            should_stop=self.should_stop,
            context=f"（卸载 {role} 卷 {volume_id}）",
        )

    def park_volume(
        self,
        *,
        role: str,
        server_id: str,
        volume_id: str,
        timeout: float = PARK_DETACH_TIMEOUT_SECONDS,
    ) -> None:
        """失败收尾：把卷从中转机卸下来但保留卷本身，供后续重试复用。

        与 ``cleanup_source_copy`` 的区别是不删除：卷回到 available 后重试
        可以直接重新挂载；不卸载的话重试 attach 会被 Nova 以 409 拒绝。
        卸载失败只记录，不覆盖调用方真正要抛的失败原因。
        """
        if not server_id or not volume_id:
            return
        try:
            os_utils = self._os_for(role)
            if os_utils.find_volume_attachment(server_id, volume_id):
                self.detach(
                    role=role,
                    server_id=server_id,
                    volume_id=volume_id,
                    timeout=timeout,
                )
        except Exception:  # noqa: BLE001 - 保留场景下卸载失败不算致命
            logging.exception(
                "[MIGRATION] 保留卷前卸载失败 role=%s volume=%s server=%s",
                role,
                volume_id,
                server_id,
            )

    def validate_source_copy(
        self,
        copy: SourceCopy,
        *,
        volume_id: str = "",
        size: int = 0,
        volume_type: str | None = None,
    ) -> tuple[bool, str]:
        """校验上次失败保留的派生卷/快照还能不能直接复用。

        目标是"能省几小时的派生就省"：任何一项对不上都返回 False（附原因），
        调用方回退到重新派生。检查项包括快照/派生卷是否还在、状态是否正常、
        容量与卷类型是否与本次请求一致。读接口失败（含 404）同样按不可复用处理。
        """
        if not copy.snapshot_id or not copy.derived_volume_id:
            return False, "台账未记录快照/派生卷"
        try:
            snapshot = self.source_os.get_volume_snapshot(copy.snapshot_id)
        except Exception as exc:  # noqa: BLE001 - 查不到就重建
            return False, f"快照不可用（{exc}）"
        if snapshot is None:
            return False, "快照已被删除"
        snapshot_status = str(getattr(snapshot, "status", "") or "").lower()
        if snapshot_status and snapshot_status != "available":
            return False, f"快照状态 {snapshot_status} 不适合复用"
        try:
            derived = self.source_os.get_volume(copy.derived_volume_id)
        except Exception as exc:  # noqa: BLE001 - 查不到就重建
            return False, f"派生卷不可用（{exc}）"
        if derived is None:
            return False, "派生卷已被删除"
        status = str(getattr(derived, "status", "") or "").lower()
        if status not in {"available", "in-use"}:
            return False, f"派生卷状态 {status or 'unknown'} 不适合复用"
        derived_size = int(getattr(derived, "size", 0) or 0)
        if size and derived_size and derived_size != int(size):
            return False, f"派生卷容量 {derived_size}GiB 与源卷 {int(size)}GiB 不一致"
        if volume_type:
            actual = str(getattr(derived, "volume_type", "") or "").strip()
            if actual and actual != str(volume_type):
                return False, f"派生卷类型 {actual} 与本次要求的 {volume_type} 不一致"
        return True, "可复用"

    def cleanup_source_copy(self, copy: SourceCopy, relay_server_id: str) -> None:
        """清理派生卷与快照；任一步失败只记录，不阻塞后续清理。

        两个 id 都可能为空：只建出快照就失败时没有派生卷，反之亦然。空 id 直接
        跳过，不要拿空字符串去调云 API。
        """
        derived_volume_id = str(getattr(copy, "derived_volume_id", "") or "")
        snapshot_id = str(getattr(copy, "snapshot_id", "") or "")
        if relay_server_id and derived_volume_id:
            self._detach_best_effort(relay_server_id, derived_volume_id)
        if (
            derived_volume_id
            and not self._delete_volume(derived_volume_id)
            and relay_server_id
        ):
            # Cinder 报 "must not be attached" 说明还有残留挂载：强制卸载后再删一次。
            self._detach_best_effort(relay_server_id, derived_volume_id, force=True)
            self._delete_volume(derived_volume_id)
        if not snapshot_id:
            return
        try:
            self.source_os.delete_volume_snapshot(snapshot_id)
        except Exception:  # noqa: BLE001
            logging.exception("[MIGRATION] 删除快照失败 snapshot=%s", snapshot_id)

    def _detach_best_effort(
        self, server_id: str, volume_id: str, *, force: bool = False
    ) -> None:
        try:
            if force or self.source_os.find_volume_attachment(server_id, volume_id):
                self.detach(
                    role="source",
                    server_id=server_id,
                    volume_id=volume_id,
                    force=force,
                )
        except Exception:  # noqa: BLE001 - 清理是尽力而为
            logging.exception("[MIGRATION] 卸载派生卷失败 volume=%s", volume_id)

    def _delete_volume(self, volume_id: str) -> bool:
        try:
            self.source_os.delete_volume(volume_id)
            return True
        except Exception:  # noqa: BLE001
            logging.exception("[MIGRATION] 删除派生卷失败 volume=%s", volume_id)
            return False
