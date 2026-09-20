import base64
import logging
import os
import time
from typing import Any, Callable

from env_utils import env_float, env_int


# Version marker: bump whenever the diagnostic path changes so a running
# deployment can be verified against the code that produced the fix.
DIAG_VERSION = "20260908-diagnostic-no-vars"


def _normalize_status(value: Any) -> str:
    """归一化 Cinder 状态字符串。

    Cinder 混用连字符与下划线：卷挂载完成是 ``in-use``，
    但错误态又是 ``error_deleting``。比较前统一成下划线，避免因写法差异误判。
    """
    return str(value or "").strip().lower().replace("-", "_")


def _summarize_host_attach_error(traceback_text: str) -> str:
    """把 Nova instance action 的 traceback 压成一行可读的挂载失败原因。"""
    lines = [line.strip() for line in str(traceback_text or "").splitlines()]
    lines = [line for line in lines if line]
    if not lines:
        return "宿主机挂载卷失败（Nova 未给出 traceback）"
    tail = lines[-1]
    for line in reversed(lines):
        lowered = line.lower()
        if "libvirterror" in lowered or "failed" in lowered or "error" in lowered:
            tail = line
            break
    # 去掉 Python 常见的 "libvirt.libvirtError: " 前缀，保留可检索的关键报错。
    for marker in (": ",):
        if marker in tail and tail.split(marker, 1)[0].strip().lower().endswith(
            "error"
        ):
            tail = tail.split(marker, 1)[1].strip()
            break
    return tail[:300]


def _instance_action_mentions(event: dict[str, Any], wanted: set[str]) -> bool:
    """判断 instance action 事件是否指向目标卷 / attachment。

    常驻模式一台节点会并发挂多块盘，同一实例上的 attach_volume 失败事件
    可能属于别的卷；只有事件里明确出现目标卷/attachment 标识时才认领，
    否则交由"attachment 记录缺失"这条按卷判据处理，避免误伤健康盘。
    """
    if not wanted:
        return True
    direct = {
        str(event.get(key) or "")
        for key in ("volume_id", "attachment_id", "resource_id", "volume")
    }
    if wanted & direct:
        return True
    text = " ".join(
        str(event.get(key) or "")
        for key in ("event", "traceback", "details", "message")
    )
    return any(item and item in text for item in wanted)


def _unique_ids(values: Any) -> list[str]:
    """规范化 id 列表：去重、去空白、保持原有顺序。"""
    result: list[str] = []
    for value in values or []:
        text = str(value or "").strip()
        if text and text not in result:
            result.append(text)
    return result


def relay_boot_volume_size(image_bytes: int, *, extra_gib: int = 10) -> int:
    """中转机启动卷大小：镜像大小 + extra_gib，向上取整到 GiB。"""
    size = int(image_bytes or 0) + int(extra_gib) * 1024**3
    return -(-size // (1024**3))


def volume_ready_timeout_default() -> int:
    """卷等待 available 的默认超时；0 = 不限时（默认）。

    Cinder 建卷/派生卷的耗时完全取决于存储后端：商业存储上「快照 → 派生卷」
    常是存储侧全量拷贝，一块 1TiB 盘几小时很正常，实测 200GiB 也能超过 1
    小时。按时间判死只会把"只是慢"的卷判失败，而云上其实还在正常建盘，
    平台却已经把资源回收掉——重试又得从头等一遍。
    因此默认不限时，只按 60s 打点记录等待时长；需要兜底时用
    MIGRATION_VOLUME_READY_TIMEOUT 或页面上的作业级超时。
    """
    return env_int("MIGRATION_VOLUME_READY_TIMEOUT", 0, minimum=0)


#: Cinder 快照等待 available 的默认超时；0 = 不限时（默认），同
#: `volume_ready_timeout_default()` 的理由。
SNAPSHOT_READY_TIMEOUT_SECONDS = 0

#: 仅在显式配置了超时基线时参与"按卷大小放大"的折算系数（秒/GiB）。
DERIVE_SECONDS_PER_GIB = 20.0


def snapshot_ready_timeout_default() -> int:
    """快照等待 available 的默认超时；0 = 不限时。

    用 MIGRATION_SNAPSHOT_READY_TIMEOUT 配置硬上限。
    """
    return env_int(
        "MIGRATION_SNAPSHOT_READY_TIMEOUT",
        SNAPSHOT_READY_TIMEOUT_SECONDS,
        minimum=0,
    )


def derive_ready_timeout(base: float, size_gib: Any) -> float:
    """按卷大小放大「快照 / 派生卷」的等待超时；基数为 0 时返回 0（不限时）。

    显式配了基线（环境变量或页面上的作业级超时）才按容量放大：商业存储上
    `create_snapshot` 与 `create_volume(snapshot_id=...)` 常常是存储侧全量
    拷贝，耗时与卷容量成正比，取 `max(base, size_gib × 每秒GiB折算)` 让大卷
    自动放宽；小卷仍按基线等。
    """
    if float(base or 0) <= 0:
        return 0.0
    per_gib = env_float(
        "MIGRATION_DERIVE_SECONDS_PER_GIB",
        DERIVE_SECONDS_PER_GIB,
        minimum=0.0,
    )
    try:
        size = max(float(size_gib or 0.0), 0.0)
    except (TypeError, ValueError):
        size = 0.0
    return max(float(base), size * per_gib)


#: Cinder 卷可用区（与 Nova 的 AZ 是两套独立命名空间）。
#:
#: 页面上的「目标 AZ」/中转机 AZ 来自 Nova（``compute.availability_zones()``），
#: 直接透传给 Cinder 建卷会报 ``Availability zone 'xxx' is invalid``。这套环境
#: Cinder 侧固定为 ``default-az``，所有建卷统一走这里，不再接受调用方的 Nova AZ。
CINDER_VOLUME_AZ = "default-az"


#: Cinder 因卷仍被实例占用而拒绝删除时的报错特征。
_ATTACHMENT_BUSY_MARKERS = (
    "must not be attached",
    "in-use",
    "in use",
    "is attached",
    "attachment",
)


def _is_attachment_busy_error(exc: Exception) -> bool:
    """判断删除卷失败是否只是 attachment 未释放（值得重试）。"""
    text = str(exc).lower()
    return any(marker in text for marker in _ATTACHMENT_BUSY_MARKERS)


#: 平台侧"残留锁"把建机卡死的报错特征。
#:
#: 典型现场：宿主机上的 etcdlock-manager 因重启/续租竞态留下
#: ``volume-<boot-vol>.json`` 锁，锁里的 qemu pid 还指向同一节点上的常驻中转机；
#: Nova 起目标机时 libvirt ``virDomainResume`` 拿不到锁，实例被打成 ERROR。
#: 这类失败和建机请求本身无关，换一个计算节点就会好，值得自动重试一次。
PLATFORM_LOCK_ERROR_MARKERS = (
    "resume operation failed",
    "failed to acquire lock",
    "virlockmanageretcdacquire",
    "failed to resume",
)


def is_platform_lock_error(*texts: Any) -> bool:
    """报错是否属于"平台残留锁"（宿主机锁/qemu resume 失败）。

    入参可以是异常文本、Nova ``instance.fault`` 的 message/details 等任意多段
    文本，任意一段命中特征即判定为残留锁。
    """
    haystack = " ".join(str(text or "") for text in texts).lower()
    return any(marker in haystack for marker in PLATFORM_LOCK_ERROR_MARKERS)


#: 目标端建机撞上平台残留锁后，重试前的随机抖动上限（秒）。
#:
#: etcdlock 的 lease TTL 约 60s，抖动只是给平台一点自愈窗口并错开并发重试，
#: 只在"失败重试"这条路径上生效，不会拖慢正常的首次建机。
TARGET_BUILD_RETRY_JITTER_SECONDS = 60.0


def target_build_retry_jitter_default() -> float:
    """建机重试前的随机抖动上限（秒）；0 = 不抖动。

    只在重试之间生效。首次建机前的统一 sleep 不在考虑范围内：残留锁是
    宿主机本地的，随机 sleep 并不能决定调度落到哪台机器，只会让每台 VM 都
    多等一段时间。
    """
    return env_float(
        "MIGRATION_TARGET_BUILD_RETRY_JITTER_SECONDS",
        TARGET_BUILD_RETRY_JITTER_SECONDS,
        minimum=0.0,
    )


def pair_vm_and_server_ids(
    vm_names: list[str],
    server_ids: list[str] | None,
) -> list[tuple[str, str]]:
    """把两个数组按位置配对；长度不一致时按"没有 id"处理，避免索引错位。

    app.py 拼缓存键与 OpenStackUtils 取数必须用同一套规则，否则会出现
    「按 id 缓存、按名字查询」这类错位命中。
    """
    ids = list(server_ids or [])
    aligned = len(ids) == len(vm_names)
    pairs: list[tuple[str, str]] = []
    for index, raw_name in enumerate(vm_names):
        vm_name = str(raw_name or "").strip()
        server_id = str(ids[index]).strip() if aligned else ""
        pairs.append((vm_name, server_id))
    return pairs


class OpenStackUtils:
    def __init__(self, auth_args: dict[str, Any] | None = None, conn=None):
        """Wrap an openstacksdk connection.

        A real connection is created lazily when ``auth_args`` is supplied.
        Tests can inject a fake ``conn`` object.
        """
        if conn is not None:
            self.conn = conn
        else:
            if not auth_args:
                raise ValueError("auth_args 或 conn 必须提供一个")
            import openstack

            resolved = self._resolve_project_id(auth_args)
            self.conn = openstack.connect(**resolved)
        # 名字/网段在一次批量请求里会被反复问到，缓存起来避免同一次调用里
        # 对同一个 network/subnet 重复发请求。
        self._network_name_cache: dict[str, str] = {}
        self._subnet_cidr_cache: dict[str, str] = {}

    @staticmethod
    def _probe_args_without_project_scope(
        auth_args: dict[str, Any],
    ) -> dict[str, Any]:
        """Keep only user-scope credentials so Keystone issues an unscoped token."""
        return {
            key: value
            for key, value in auth_args.items()
            if key
            not in {
                "project_name",
                "project_domain_name",
                "project_id",
                "project_domain_id",
            }
        }

    @staticmethod
    def _fetch_accessible_projects(
        auth_args: dict[str, Any],
        probe_conn=None,
    ) -> list[dict[str, Any]]:
        """Return projects the user can access using an unscoped token."""
        probe_args = OpenStackUtils._probe_args_without_project_scope(auth_args)
        if not probe_args.get("auth_url"):
            raise ValueError("缺少 auth_url")

        import requests

        if probe_conn is None:
            import openstack

            probe_conn = openstack.connect(**probe_args)
        token = probe_conn.authorize()
        auth_url = str(probe_args["auth_url"]).rstrip("/")
        response = requests.get(
            f"{auth_url}/auth/projects",
            headers={"X-Auth-Token": token},
            timeout=30,
        )
        response.raise_for_status()
        return (response.json() or {}).get("projects", []) or []

    @staticmethod
    def fetch_token_scope(auth_args: dict[str, Any]) -> dict[str, Any]:
        """Authorize and return the scope Keystone actually granted."""
        probe_args = OpenStackUtils._probe_args_without_project_scope(auth_args)
        if not probe_args.get("auth_url"):
            raise ValueError("缺少 auth_url")

        import requests
        import openstack

        conn = openstack.connect(**probe_args)
        token = conn.authorize()
        auth_url = str(probe_args["auth_url"]).rstrip("/")
        response = requests.get(
            f"{auth_url}/auth/tokens",
            headers={
                "X-Auth-Token": token,
                "X-Subject-Token": token,
            },
            timeout=30,
        )
        response.raise_for_status()
        body = response.json() or {}
        token_body = body.get("token") or {}
        project = token_body.get("project") or {}
        domain = token_body.get("domain") or {}
        return {
            "scoped_project_id": (project or {}).get("id"),
            "scoped_project_name": (project or {}).get("name"),
            "scoped_domain_id": (domain or {}).get("id")
            or (project or {}).get("domain", {}).get("id"),
            "scoped_domain_name": (domain or {}).get("name")
            or (project or {}).get("domain", {}).get("name"),
            "scope_type": token_body.get("methods"),
            "expires_at": token_body.get("expires_at"),
        }

    @staticmethod
    def _resolve_project_id(
        auth_args: dict[str, Any],
        probe_conn=None,
    ) -> dict[str, Any]:
        """Resolve ``project_name`` to ``project_id`` when only a name is given."""
        if auth_args.get("project_id") or not auth_args.get("project_name"):
            return auth_args

        project_name = str(auth_args["project_name"]).strip()
        project_domain_name = str(
            auth_args.get("project_domain_name") or ""
        ).strip()
        projects = OpenStackUtils._fetch_accessible_projects(
            auth_args, probe_conn=probe_conn
        )
        matched = [
            project
            for project in projects
            if project.get("name") == project_name
            and (
                not project_domain_name
                or project.get("domain_name") == project_domain_name
                or project.get("domain_id") == project_domain_name
            )
        ]
        if not matched:
            accessible = ", ".join(
                f"{project.get('name')}@{project.get('domain_name') or project.get('domain_id') or '?'}"
                for project in projects
            )
            raise RuntimeError(
                f"当前用户可访问的项目中没有匹配到 {project_name}"
                f"{'@' + project_domain_name if project_domain_name else ''}"
                f"（可访问项目：{accessible or '无'}），"
                "请核对项目名/项目域，或直接在页面填写项目 UUID"
            )
        if len(matched) > 1:
            ids = ", ".join(project.get("id", "?") for project in matched)
            raise RuntimeError(
                f"存在多个名为 {project_name} 的项目（{ids}），"
                "请在页面填写目标项目 UUID"
            )

        resolved = {
            key: value
            for key, value in auth_args.items()
            if key
            not in {
                "project_name",
                "project_domain_name",
                "project_domain_id",
            }
        }
        resolved["project_id"] = matched[0]["id"]
        return resolved

    # ---------- source/target shared queries ----------

    def get_server_by_name(self, name: str):
        return self.conn.compute.find_server(name)

    def get_server_detail(self, server_id: str):
        return self.conn.compute.get_server(server_id)

    def server_exists(self, server_id: str) -> bool:
        """实例是否还存在（404 视为不存在）。

        建机前清理残留资源时用它区分两类情况：实例还在（走 Nova 卸载/报人工
        处理）与实例已经被删（Nova 侧没有入口，只能清 Cinder 的 attachment
        记录）。查询失败但不是 404 时按"存在"处理——宁可多报一次人工处理，
        也不能在判断失误时把别人的卷/端口拆了。
        """
        if not server_id:
            return False
        try:
            server = self.conn.compute.get_server(server_id)
        except Exception as exc:  # noqa: BLE001 - 404 是唯一"确定不存在"的信号
            if self._is_not_found(exc):
                return False
            raise
        return server is not None

    def get_volume(self, volume_id: str):
        return self.conn.block_storage.get_volume(volume_id)

    def get_volume_snapshot(self, snapshot_id: str):
        """按 id 取卷快照；不存在时抛 404（调用方据此判定复用指针已失效）。"""
        return self.conn.block_storage.get_snapshot(snapshot_id)

    def get_server_volumes_with_device(
        self,
        server_id: str,
        server=None,
    ) -> list[dict[str, Any]]:
        """源 VM 的卷清单（含挂载点）。

        ``server`` 已由调用方取到时直接传入，省掉一次重复的 get_server：
        批量摘要场景下每台 VM 多一次 Nova 请求会成倍放大耗时。
        """
        if server is None:
            server = self.conn.compute.get_server(server_id)
        server_dict = server.to_dict()
        attachments = server_dict.get("attached_volumes", []) or []
        entries = []
        for index, attachment in enumerate(attachments):
            volume_id = attachment["id"]
            volume = self.conn.block_storage.get_volume(volume_id)
            volume_dict = volume.to_dict()
            device = self._find_attachment_device(volume_dict, server_id)
            entries.append(
                {
                    "volume": volume,
                    "volume_id": volume_id,
                    "device": device or f"auto-{index}",
                    "is_bootable": bool(getattr(volume, "is_bootable", False)),
                    "size": int(getattr(volume, "size", 0) or 0),
                    "name": getattr(volume, "name", "") or "",
                }
            )
        return entries

    @staticmethod
    def _find_attachment_device(volume_dict: dict[str, Any], server_id: str) -> str:
        attachments = volume_dict.get("attachments") or []
        for attachment in attachments:
            if attachment.get("server_id") == server_id:
                return attachment.get("device") or ""
        return ""

    def get_server_addresses(self, server_id: str) -> dict[str, list[dict[str, Any]]]:
        server = self.conn.compute.get_server(server_id)
        addresses = server.to_dict().get("addresses", {}) or {}
        result = {}
        for network_name, entries in addresses.items():
            fixed = [
                entry
                for entry in entries
                if entry.get("type") != "floating"
            ]
            result[network_name] = fixed
        return result

    def get_server_port_details(self, server_id: str) -> list[dict[str, Any]]:
        """Return per-port fixed-IP info (IP + subnet cidr + network) for a VM."""
        details: list[dict[str, Any]] = []
        try:
            ports = self.conn.network.ports(device_id=server_id)
        except Exception as exc:  # noqa: BLE001 - Neutron 不可用时降级
            logging.warning("[MIGRATION] 查询端口失败（尝试由 server.addresses 降级）: %s", exc)
            ports = []
        for port in ports:
            network_name = self._network_name(port.network_id)
            for fixed_ip in (getattr(port, "fixed_ips", None) or []):
                ip = (fixed_ip or {}).get("ip_address") or ""
                subnet_id = (fixed_ip or {}).get("subnet_id") or ""
                if ip:
                    details.append(
                        {
                            "network_id": port.network_id,
                            "network_name": network_name,
                            "ip": ip,
                            "subnet_id": subnet_id,
                            "cidr": self._subnet_cidr(subnet_id),
                            "mac": getattr(port, "mac_address", "") or "",
                        }
                    )
        return details

    def _network_name(self, network_id: str) -> str:
        """网络名（带缓存）：同一批 VM 常常落在同一批网络里。"""
        key = str(network_id or "")
        if not key:
            return ""
        if key not in self._network_name_cache:
            name = ""
            try:
                network = self.conn.network.get_network(key)
                name = getattr(network, "name", "") or ""
            except Exception as exc:  # noqa: BLE001
                logging.debug("[MIGRATION] 网络名查询失败: %s", exc)
            self._network_name_cache[key] = name
        return self._network_name_cache[key]

    def _subnet_cidr(self, subnet_id: str) -> str:
        """子网网段（带缓存）。"""
        key = str(subnet_id or "")
        if not key:
            return ""
        if key not in self._subnet_cidr_cache:
            cidr = ""
            try:
                subnet = self.conn.network.get_subnet(key)
                cidr = getattr(subnet, "cidr", "") or ""
            except Exception as exc:  # noqa: BLE001
                logging.debug("[MIGRATION] 子网查询失败: %s", exc)
            self._subnet_cidr_cache[key] = cidr
        return self._subnet_cidr_cache[key]

    #: 清单超过这个台数时，一次性拉全量端口/卷再按 device_id 分组更划算；
    #: 台数少时定向查询更省，避免为了 3 台 VM 拉整个项目的资源。
    BULK_LOOKUP_MIN_VMS = 8

    def collect_vm_network_briefs(
        self,
        vm_names: list[str],
        server_ids: list[str] | None = None,
    ) -> dict[str, dict[str, Any]]:
        """批量取多台源 VM 的网卡与卷摘要，返回 ``{vm_name: {...}}``。

        逐台调用会放大成 O(N × (端口 + 卷)) 次请求：50 台 VM 就是数百次串行
        HTTP，页面表现为长时间「获取中」乃至超时失败。清单较大时这里改成
        「整体拉一次 + 按 device_id 分组」，请求次数与 VM 台数无关。

        每台 VM 的失败互相隔离：查不到的 VM 只在自己那份结果里带 ``error``。
        """
        pairs = pair_vm_and_server_ids(vm_names, server_ids)
        if len(pairs) >= self.BULK_LOOKUP_MIN_VMS:
            return self._collect_briefs_bulk(pairs)
        return self._collect_briefs_per_vm(pairs)

    def _collect_briefs_per_vm(
        self,
        pairs: list[tuple[str, str]],
    ) -> dict[str, dict[str, Any]]:
        """台数少时的定向查询：每台一次 server + 一次 ports + 一次 volumes。"""
        result: dict[str, dict[str, Any]] = {}
        for vm_name, server_id in pairs:
            if not server_id:
                server = self._find_server_by_name(vm_name)
                if server is None:
                    result[vm_name] = {"error": "源 VM 不存在"}
                    continue
                server_id = str(getattr(server, "id", "") or "")
            else:
                try:
                    server = self.conn.compute.get_server(server_id)
                except Exception as exc:  # noqa: BLE001 - 单台失败不拖垮整批
                    logging.warning(
                        "[MIGRATION] VM %s（%s）查询失败: %s", vm_name, server_id, exc
                    )
                    result[vm_name] = {"error": "源 VM 不存在"}
                    continue
            try:
                ports = self.get_server_port_details(server_id)
            except Exception as exc:  # noqa: BLE001
                logging.exception("[MIGRATION] VM %s 端口信息查询失败", vm_name)
                result[vm_name] = {"error": str(exc)}
                continue
            result[vm_name] = {
                "server_id": server_id,
                "ports": ports,
                "volumes": self._volume_briefs_for_server(server, server_id),
            }
        return result

    def _find_server_by_name(self, vm_name: str):
        if not vm_name:
            return None
        try:
            return self.conn.compute.find_server(vm_name)
        except Exception as exc:  # noqa: BLE001
            logging.debug("[MIGRATION] 按名字查 VM 失败 name=%s: %s", vm_name, exc)
            return None

    def _volume_briefs_for_server(self, server, server_id: str) -> list[dict[str, Any]]:
        """单台的卷摘要；查不到返回空列表，不阻塞网卡信息。"""
        try:
            entries = self.get_server_volumes_with_device(server_id, server=server)
        except Exception as exc:  # noqa: BLE001 - 卷清单拿不到不阻塞网络映射
            logging.debug("[MIGRATION] 查询源 VM 卷清单失败 server=%s: %s", server_id, exc)
            return []
        return [
            {
                "volume_id": str(entry.get("volume_id") or ""),
                "size": int(entry.get("size") or 0),
                "device": str(entry.get("device") or ""),
                "is_bootable": bool(entry.get("is_bootable")),
            }
            for entry in entries
        ]

    def _collect_briefs_bulk(
        self,
        pairs: list[tuple[str, str]],
    ) -> dict[str, dict[str, Any]]:
        """台数多时的批量查询：端口/卷/网络/子网各拉一次再本地分组。"""
        servers = self._list_all_servers()
        server_by_id: dict[str, Any] = {}
        id_by_name: dict[str, str] = {}
        if servers is not None:
            for server in servers:
                server_id = str(getattr(server, "id", "") or "")
                if server_id:
                    server_by_id[server_id] = server
                name = str(getattr(server, "name", "") or "")
                if name:
                    id_by_name.setdefault(name, server_id)

        ports_by_device = self._bulk_ports_by_device()
        networks, subnets = self._bulk_network_maps()
        volumes_by_server = self._bulk_volumes_by_server()

        result: dict[str, dict[str, Any]] = {}
        for vm_name, payload_id in pairs:
            server_id = payload_id or id_by_name.get(vm_name, "")
            if not server_id:
                result[vm_name] = {"error": "源 VM 不存在"}
                continue
            server = server_by_id.get(server_id)
            if servers is not None and server is None:
                result[vm_name] = {"error": "源 VM 不存在"}
                continue
            if ports_by_device is None:
                # 整体拉端口失败（例如 Neutron 策略受限）：退回定向查询。
                try:
                    ports = self.get_server_port_details(server_id)
                except Exception as exc:  # noqa: BLE001
                    logging.exception("[MIGRATION] VM %s 端口信息查询失败", vm_name)
                    result[vm_name] = {"error": str(exc)}
                    continue
            else:
                ports = []
                for port in ports_by_device.get(server_id, []):
                    ports.extend(self._port_briefs(port, networks, subnets))
            if volumes_by_server is None:
                volumes = (
                    self._volume_briefs_for_server(server, server_id)
                    if server is not None
                    else []
                )
            else:
                volumes = volumes_by_server.get(server_id, [])
            result[vm_name] = {
                "server_id": server_id,
                "ports": ports,
                "volumes": volumes,
            }
        return result

    def _list_all_servers(self) -> list[Any] | None:
        """列一次项目内所有 VM；失败返回 None（调用方据此跳过存在性校验）。"""
        try:
            return list(self.conn.compute.servers())
        except Exception as exc:  # noqa: BLE001
            logging.warning("[MIGRATION] 整体列举 VM 失败，跳过存在性校验: %s", exc)
            return None

    def _bulk_ports_by_device(self) -> dict[str, list[Any]] | None:
        """一次拉取项目内端口并按 device_id 分组；失败返回 None。"""
        grouped: dict[str, list[Any]] = {}
        try:
            for port in self.conn.network.ports():
                device_id = str(getattr(port, "device_id", "") or "")
                if device_id:
                    grouped.setdefault(device_id, []).append(port)
        except Exception as exc:  # noqa: BLE001 - 退回逐台查询
            logging.warning("[MIGRATION] 批量查询端口失败，改为逐台查询: %s", exc)
            return None
        return grouped

    def _bulk_network_maps(self) -> tuple[dict[str, str], dict[str, str]]:
        """一次拉取网络名与子网网段映射，失败时退化为空表（只少显示名字）。"""
        networks: dict[str, str] = {}
        subnets: dict[str, str] = {}
        try:
            for network in self.conn.network.networks():
                network_id = str(getattr(network, "id", "") or "")
                if network_id:
                    networks[network_id] = str(getattr(network, "name", "") or "")
        except Exception as exc:  # noqa: BLE001
            logging.warning("[MIGRATION] 批量查询网络失败: %s", exc)
        try:
            for subnet in self.conn.network.subnets():
                subnet_id = str(getattr(subnet, "id", "") or "")
                if subnet_id:
                    subnets[subnet_id] = str(getattr(subnet, "cidr", "") or "")
        except Exception as exc:  # noqa: BLE001
            logging.warning("[MIGRATION] 批量查询子网失败: %s", exc)
        return networks, subnets

    def _bulk_volumes_by_server(self) -> dict[str, list[dict[str, Any]]] | None:
        """一次拉取项目内卷并按挂载的 server_id 分组；失败返回 None。"""
        try:
            volumes = list(self.conn.block_storage.volumes())
        except Exception as exc:  # noqa: BLE001 - 退回逐台查询
            logging.warning("[MIGRATION] 批量查询卷失败，改为逐台查询: %s", exc)
            return None
        grouped: dict[str, list[dict[str, Any]]] = {}
        for volume in volumes:
            volume_id = str(getattr(volume, "id", "") or "")
            for attachment in self._volume_attachments(volume):
                server_id = str(attachment.get("server_id") or "")
                if not server_id:
                    continue
                grouped.setdefault(server_id, []).append(
                    {
                        "volume_id": volume_id,
                        "size": int(getattr(volume, "size", 0) or 0),
                        "device": str(attachment.get("device") or ""),
                        "is_bootable": bool(getattr(volume, "is_bootable", False)),
                    }
                )
        for entries in grouped.values():
            entries.sort(key=lambda item: (item["device"] or "zz", item["volume_id"]))
        return grouped

    @staticmethod
    def _volume_attachments(volume) -> list[dict[str, Any]]:
        to_dict = getattr(volume, "to_dict", None)
        data = to_dict() if callable(to_dict) else {}
        attachments = (data or {}).get("attachments") or []
        return [item for item in attachments if isinstance(item, dict)]

    def _port_briefs(
        self,
        port,
        networks: dict[str, str],
        subnets: dict[str, str],
    ) -> list[dict[str, Any]]:
        """单个端口的 fixed-IP 明细，形状与 get_server_port_details 一致。"""
        network_id = str(getattr(port, "network_id", "") or "")
        briefs = []
        for fixed_ip in (getattr(port, "fixed_ips", None) or []):
            ip = (fixed_ip or {}).get("ip_address") or ""
            if not ip:
                continue
            subnet_id = str((fixed_ip or {}).get("subnet_id") or "")
            briefs.append(
                {
                    "network_id": network_id,
                    "network_name": networks.get(network_id, ""),
                    "ip": ip,
                    "subnet_id": subnet_id,
                    "cidr": subnets.get(subnet_id, ""),
                    "mac": getattr(port, "mac_address", "") or "",
                }
            )
        return briefs

    def get_server_flavor_spec(self, server) -> dict[str, Any]:
        flavor_id = (server.to_dict().get("flavor") or {}).get("id")
        if not flavor_id:
            raise RuntimeError("无法从源 VM 获取 flavor id")
        flavor = self.conn.compute.get_flavor(flavor_id)
        return {
            "id": flavor.id,
            "name": flavor.name,
            "vcpus": int(flavor.vcpus or 0),
            "ram": int(flavor.ram or 0),
            "disk": int(flavor.disk or 0),
            "ephemeral": int(getattr(flavor, "ephemeral", 0) or 0),
            "swap": int(getattr(flavor, "swap", 0) or 0),
        }

    @staticmethod
    def _summarize_source_server(
        server,
        flavor_by_id,
        image_by_id,
        image_id_override: str | None = None,
        image_name_hint: str | None = None,
        volume_stats: dict[str, dict[str, int]] | None = None,
    ) -> dict[str, Any]:
        data = server.to_dict()
        flavor_id = (data.get("flavor") or {}).get("id") or ""
        image_id = image_id_override or (data.get("image") or {}).get("id") or ""
        flavor = flavor_by_id.get(flavor_id)
        stats = (volume_stats or {}).get(str(getattr(server, "id", "") or ""), {})
        return {
            "server_id": str(getattr(server, "id", "") or ""),
            "name": str(getattr(server, "name", "") or data.get("name") or ""),
            "status": str(getattr(server, "status", "") or data.get("status") or ""),
            "availability_zone": str(
                data.get("OS-EXT-AZ:availability_zone")
                or getattr(server, "availability_zone", None)
                or ""
            ),
            "flavor": {
                "id": flavor_id,
                "name": getattr(flavor, "name", None) or flavor_id,
                "vcpus": int(getattr(flavor, "vcpus", 0) or 0),
                "ram": int(getattr(flavor, "ram", 0) or 0),
                "disk": int(getattr(flavor, "disk", 0) or 0),
            },
            "image_id": image_id,
            "image_name": (
                image_by_id.get(image_id)
                or image_name_hint
                or (image_id if image_id else "")
                or "BFV（卷启动）"
            ),
            # 盘数/总容量用于批量筛选（例如"只看 5 块盘以上的 VM"）与提交前
            # 的容量估算；取不到卷清单时保持 0，不影响清单本身可用。
            "volume_count": int(stats.get("count", 0) or 0),
            "volume_gb": int(stats.get("gb", 0) or 0),
        }

    @staticmethod
    def _volume_stats_by_server(volumes: list[Any]) -> dict[str, dict[str, int]]:
        """按 server_id 汇总挂载的卷数与容量（含启动盘）。"""
        stats: dict[str, dict[str, int]] = {}
        for volume in volumes:
            try:
                data = volume.to_dict()
            except Exception:  # noqa: BLE001 - 单块卷读不出来不影响清单
                continue
            size = int(data.get("size", getattr(volume, "size", 0)) or 0)
            for attachment in data.get("attachments") or []:
                server_id = str(attachment.get("server_id") or "").strip()
                if not server_id:
                    continue
                item = stats.setdefault(server_id, {"count": 0, "gb": 0})
                item["count"] += 1
                item["gb"] += size
        return stats

    @staticmethod
    def _boot_image_records_by_server(
        volumes: list[Any],
    ) -> dict[str, dict[str, str]]:
        """Return per-attached-server boot-volume image facts.

        Cinder keeps both ``image_id`` and ``image_name`` in
        ``volume_image_metadata`` from the moment the BFV volume was created,
        so the name can still be displayed after the Glance image is deleted
        or becomes invisible to the current user.
        """
        records: dict[str, dict[str, str]] = {}
        for volume in volumes:
            data = volume.to_dict()
            # openstacksdk 的 to_dict() 默认使用 Python 属性名 is_bootable；
            # 少数返回体/旧版本可能仍是服务端字段 bootable，这里兼容两种。
            raw_bootable = data.get("is_bootable", data.get("bootable"))
            bootable = str(raw_bootable or "false").lower()
            if bootable not in {"true", "1", "yes"}:
                continue
            metadata = data.get("volume_image_metadata") or {}
            image_id = str(metadata.get("image_id") or "").strip()
            image_name = str(metadata.get("image_name") or "").strip()
            if not image_id and not image_name:
                continue
            record = {
                "image_id": image_id,
                "image_name": image_name,
            }
            for attachment in data.get("attachments") or []:
                server_id = str(attachment.get("server_id") or "").strip()
                if server_id and server_id not in records:
                    records[server_id] = record
        return records

    def list_source_servers(
        self,
        search: str = "",
        limit: int = 100,
        marker: str | None = None,
        *,
        fetch_all: bool = False,
        max_results: int = 0,
    ) -> list[dict[str, Any]]:
        """List source-project VMs with flavor/image/disk facts for the picker.

        ``fetch_all`` 用于批量迁移：内部按 marker 循环翻页，把整个项目（或
        到 ``max_results`` 为止）一次取回，避免前端"加载更多"点几十次；翻页
        只做一次 flavor/image/volume 的公共查询。
        """
        servers, _next_marker = self._collect_source_servers(
            search=search,
            limit=limit,
            marker=marker,
            fetch_all=fetch_all,
            max_results=max_results,
        )
        return self._summarize_source_servers(servers)

    def _summarize_source_servers(self, servers: list[Any]) -> list[dict[str, Any]]:
        """把服务器对象补成清单行：flavor/镜像名 + 盘数/容量。"""
        flavor_ids = {
            (server.to_dict().get("flavor") or {}).get("id")
            for server in servers
        }
        flavor_by_id = {
            flavor.id: flavor
            for flavor in self.conn.compute.flavors()
            if flavor.id in flavor_ids
        }
        volumes = self._list_volumes_safe()
        boot_records_by_server = self._boot_image_records_by_server(volumes)
        volume_stats = self._volume_stats_by_server(volumes)
        boot_image_by_server = {
            server_id: record["image_id"]
            for server_id, record in boot_records_by_server.items()
            if record["image_id"]
        }
        image_name_hint_by_server = {
            server_id: record["image_name"]
            for server_id, record in boot_records_by_server.items()
            if record["image_name"]
        }
        image_ids = {
            (server.to_dict().get("image") or {}).get("id")
            for server in servers
        }
        image_ids.update(boot_image_by_server.values())
        image_by_id = {
            image.id: getattr(image, "name", "") or ""
            for image in self.conn.image.images()
            if image.id in image_ids
        }
        summaries = []
        for server in servers:
            raw_image_id = (server.to_dict().get("image") or {}).get("id") or ""
            resolved_image_id = (
                raw_image_id or boot_image_by_server.get(server.id) or ""
            )
            summaries.append(
                self._summarize_source_server(
                    server,
                    flavor_by_id,
                    image_by_id,
                    image_id_override=resolved_image_id or None,
                    image_name_hint=image_name_hint_by_server.get(server.id),
                    volume_stats=volume_stats,
                )
            )
        return summaries

    def list_source_servers_bundle(
        self,
        search: str = "",
        limit: int = 100,
        marker: str | None = None,
        *,
        fetch_all: bool = False,
        max_results: int = 0,
    ) -> dict[str, Any]:
        """清单 + 下一页游标；``fetch_all`` 时游标为 None（已取全）。"""
        servers, next_marker = self._collect_source_servers(
            search=search,
            limit=limit,
            marker=marker,
            fetch_all=fetch_all,
            max_results=max_results,
        )
        return {"servers": self._summarize_source_servers(servers), "next_marker": next_marker}

    def _collect_source_servers(
        self,
        *,
        search: str,
        limit: int,
        marker: str | None,
        fetch_all: bool,
        max_results: int,
    ) -> tuple[list[Any], str | None]:
        """按需翻页拉取服务器；返回 (servers, 下一页游标)。"""
        page_size = max(1, int(limit))
        cap = max(0, int(max_results or 0))
        collected: list[Any] = []
        cursor = marker
        while True:
            filters: dict[str, Any] = {"limit": page_size}
            if search:
                filters["name"] = search
            if cursor:
                filters["marker"] = cursor
            page = list(self.conn.compute.servers(**filters))
            collected.extend(page)
            if not fetch_all or len(page) < page_size:
                if fetch_all:
                    return collected, None
                return collected, (page[-1].id if len(page) >= page_size and page else None)
            if cap and len(collected) >= cap:
                # 还有更多但已到上限：把游标留下，页面可以继续加载。
                return collected, page[-1].id
            cursor = page[-1].id

    def _list_volumes_safe(self) -> list[Any]:
        """尽力列出项目卷（磁盘统计与 BFV 启动盘镜像名都要用）。"""
        try:
            return list(self.conn.block_storage.volumes())
        except AttributeError:
            return []
        except Exception as exc:  # noqa: BLE001 - 卷列表拿不到不该拖垮 VM 清单
            logging.debug("[MIGRATION] 读取源端卷列表失败: %s", exc)
            return []

    # ---------- target resource discovery ----------

    def list_images(self) -> list[Any]:
        return list(self.conn.image.images())

    def list_flavors(self) -> list[Any]:
        return list(self.conn.compute.flavors())

    def list_availability_zones(self) -> list[dict[str, Any]]:
        """Return available zones from the target compute service."""
        zones = []
        for method_name in ("availability_zones", "list_availability_zones"):
            method = getattr(self.conn.compute, method_name, None)
            if method is None:
                continue
            try:
                zones = list(method())
                break
            except (AttributeError, TypeError):
                zones = []
        normalized = []
        for zone in zones:
            if isinstance(zone, dict):
                raw_name = zone.get("zoneName") or zone.get("name") or ""
                state = zone.get("zoneState") or {}
            else:
                raw_name = (
                    getattr(zone, "zoneName", None)
                    or getattr(zone, "name", None)
                    or ""
                )
                state = getattr(zone, "zoneState", {}) or {}
            name = str(raw_name).strip()
            if not name:
                continue
            available = bool(
                state.get("available", True) if isinstance(state, dict) else True
            )
            normalized.append(
                {"id": name, "name": name, "available": available}
            )
        return normalized

    # ---------- 建机失败取证 / 换节点 ----------

    @staticmethod
    def _fault_to_text(fault: Any) -> str:
        """把 Nova ``instance.fault`` 压成一段可检索文本。"""
        if fault is None:
            return ""
        if isinstance(fault, dict):
            parts = [
                str(fault.get(key) or "")
                for key in ("message", "details", "code")
            ]
            return " ".join(part for part in parts if part).strip()
        to_dict = getattr(fault, "to_dict", None)
        if callable(to_dict):
            try:
                return OpenStackUtils._fault_to_text(to_dict())
            except Exception:  # noqa: BLE001 - 取不到就用 str()
                pass
        return str(fault).strip()

    def get_server_fault(self, server_id: str) -> dict[str, Any]:
        """读取实例 ``fault`` 字段（建机失败原因）；取不到返回空 dict。

        Nova 把 ``wrap_instance_fault`` 捕获到的异常原文放在这里，是判断
        "平台残留锁"还是"请求本身有错"最直接的一手材料。
        """
        if not server_id:
            return {}
        try:
            server = self.conn.compute.get_server(server_id)
        except Exception as exc:  # noqa: BLE001 - 查不到不是错误，交给调用方兜底
            logging.debug("[MIGRATION] 读取实例 %s fault 失败：%s", server_id, exc)
            return {}
        fault = getattr(server, "fault", None)
        if fault is None:
            return {}
        text = self._fault_to_text(fault)
        result: dict[str, Any] = {"text": text}
        if isinstance(fault, dict):
            result["raw"] = dict(fault)
        else:
            to_dict = getattr(fault, "to_dict", None)
            if callable(to_dict):
                try:
                    result["raw"] = dict(to_dict() or {})
                except Exception:  # noqa: BLE001
                    result["raw"] = {}
        return result

    def server_host(self, server_id: str) -> str:
        """实例所在计算节点 host 名（读不到返回空串）。"""
        if not server_id:
            return ""
        try:
            server = self.conn.compute.get_server(server_id)
        except Exception as exc:  # noqa: BLE001
            logging.debug("[MIGRATION] 读取实例 %s 所在节点失败：%s", server_id, exc)
            return ""
        for attr in ("compute_host", "host", "hypervisor_hostname"):
            value = str(getattr(server, attr, "") or "").strip()
            if value:
                return value
        return ""

    @staticmethod
    def _compute_node_unusable(record: Any) -> bool:
        state = str(getattr(record, "state", "") or "").strip().lower()
        status = str(getattr(record, "status", "") or "").strip().lower()
        if state and state != "up":
            return True
        if status and status not in ("enabled", ""):
            return True
        return False

    @staticmethod
    def _compute_record_host(record: Any) -> str:
        for attr in ("host", "hypervisor_hostname", "name"):
            value = str(getattr(record, attr, "") or "").strip()
            if value:
                return value
        return ""

    @staticmethod
    def _compute_record_zone(record: Any) -> str:
        value = getattr(record, "availability_zone", None)
        if value is None:
            service = getattr(record, "service", None)
            if isinstance(service, dict):
                value = service.get("availability_zone")
        return str(value or "").strip()

    def list_compute_hosts(self, availability_zone: str = "") -> list[str]:
        """列出指定 AZ 内可用于建机的计算节点 host；取不到返回空列表。

        优先走 ``compute.services(binary="nova-compute")``，失败再退到
        ``compute.hypervisors(details=True)``。两者都需要管理员权限；取不到时
        上层回退为"不钉 host、交给 Nova 重新调度"，不影响主流程。
        """
        zone = str(availability_zone or "").strip()
        matched: set[str] = set()
        unknown_zone: set[str] = set()

        def _collect(records: Any) -> None:
            for record in records or []:
                if self._compute_node_unusable(record):
                    continue
                host = self._compute_record_host(record)
                if not host:
                    continue
                record_zone = self._compute_record_zone(record)
                if zone and record_zone and record_zone != zone:
                    continue
                if zone and not record_zone:
                    unknown_zone.add(host)
                else:
                    matched.add(host)

        services = getattr(self.conn.compute, "services", None)
        if callable(services):
            try:
                _collect(services(binary="nova-compute"))
            except Exception as exc:  # noqa: BLE001 - 无权限/旧云时回退
                logging.debug("[MIGRATION] 列举计算服务失败：%s", exc)
        if not matched and not unknown_zone:
            hypervisors = getattr(self.conn.compute, "hypervisors", None)
            if callable(hypervisors):
                try:
                    try:
                        _collect(hypervisors(details=True))
                    except TypeError:
                        _collect(hypervisors())
                except Exception as exc:  # noqa: BLE001
                    logging.debug("[MIGRATION] 列举 hypervisor 失败：%s", exc)
        # 有明确属于该 AZ 的节点就只在这些节点里选；否则退而用"AZ 信息缺失"的
        # 节点，避免把请求钉到别的 AZ 上直接失败。
        return sorted(matched) if matched else sorted(unknown_zone)

    @staticmethod
    def list_accessible_projects(
        auth_args: dict[str, Any],
    ) -> dict[str, Any]:
        """Return projects the authenticated user can access.

        Uses an unscoped token against ``GET /v3/auth/projects``.  When the
        account is a cloud/system admin the token may only carry role
        assignments for a single project, so we additionally enumerate all
        projects via the identity service and merge them.
        """
        projects = OpenStackUtils._fetch_accessible_projects(auth_args)
        all_projects = OpenStackUtils._list_all_projects(auth_args)
        by_id: dict[str, dict[str, Any]] = {}
        for project in [*projects, *all_projects]:
            project_id = project.get("id")
            if not project_id:
                continue
            current = by_id.get(project_id) or {}
            by_id[project_id] = {
                "id": project_id,
                "name": project.get("name") or current.get("name"),
                "domain_id": project.get("domain_id") or current.get("domain_id"),
                "domain_name": project.get("domain_name")
                or current.get("domain_name"),
            }
        merged = sorted(
            by_id.values(),
            key=lambda item: (
                item.get("domain_name") or "",
                item.get("name") or "",
            ),
        )
        return {
            "projects": merged,
            "summary": {
                "role_scoped_count": len(projects),
                "all_projects_count": len(all_projects),
                "total_count": len(merged),
            },
        }

    @staticmethod
    def _list_all_projects(auth_args: dict[str, Any]) -> list[dict[str, Any]]:
        """Best-effort full project list via the identity service.

        ``GET /v3/auth/projects`` only returns projects where the token has an
        explicit role assignment.  A cloud admin often has a system-level role
        instead; we first try a system-scoped token (``system_scope=all``) and
        fall back to a domain/project-scoped one.  Returns [] when the account
        lacks ``identity:list_projects`` permission.
        """
        probe_args = OpenStackUtils._probe_args_without_project_scope(auth_args)
        if not probe_args.get("auth_url"):
            return []
        import openstack

        def _flatten(conn) -> list[dict[str, Any]]:
            return [
                {
                    "id": project.id,
                    "name": getattr(project, "name", None),
                    "domain_id": getattr(project, "domain_id", None),
                    "domain_name": getattr(project, "domain_name", None),
                }
                for project in conn.identity.projects()
            ]

        # 系统级角色（云管理员）用 system_scope 能列出所有项目；
        # 普通账号无该角色时 Keystone 会拒绝，这里安静降级。
        try:
            conn = openstack.connect(**probe_args, system_scope="all")
            return _flatten(conn)
        except Exception as exc:  # noqa: BLE001
            logging.debug(
                "[MIGRATION] 全量项目列举不可用（非系统级账号）: %s", exc
            )
        return []

    @staticmethod
    def accessible_project_diagnostics(
        auth_args: dict[str, Any],
    ) -> dict[str, Any]:
        """Human-readable explanation of what the project picker shows."""
        try:
            scope = OpenStackUtils.fetch_token_scope(auth_args)
        except Exception as exc:  # noqa: BLE001
            scope = {"error": str(exc)}
        return scope

    def list_networks(self) -> list[dict[str, Any]]:
        """列出网络，供中转机池的网络下拉使用。"""
        networks = []
        for network in self.conn.network.networks():
            network_id = str(getattr(network, "id", "") or "")
            name = str(getattr(network, "name", "") or "")
            entry: dict[str, Any] = {"id": network_id, "name": name or network_id}
            if getattr(network, "is_router_external", False):
                entry["external"] = True
            networks.append(entry)
        return networks

    def list_external_networks(self) -> list[dict[str, Any]]:
        """外部网络（浮动 IP 池），供跨云数据面 FIP 选择。"""
        return [
            {"id": item["id"], "name": item["name"]}
            for item in self.list_networks()
            if item.get("external")
        ]

    def find_subnet(self, name_or_id: str):
        return self.conn.network.find_subnet(name_or_id)

    def find_network(self, name_or_id: str):
        return self.conn.network.find_network(name_or_id)

    def find_image(self, name_or_id: str):
        return self.conn.image.find_image(name_or_id)

    def find_flavor(self, name_or_id: str):
        return self.conn.compute.find_flavor(name_or_id)

    # ---------- target resource creation ----------

    def create_port_with_fixed_ip(
        self,
        network_id: str,
        subnet_id: str,
        fixed_ip: str | None = None,
    ):
        fixed_ips = [{"subnet_id": subnet_id}]
        if fixed_ip:
            fixed_ips[0]["ip_address"] = fixed_ip
        return self.conn.network.create_port(
            network_id=network_id,
            fixed_ips=fixed_ips,
        )

    def create_blank_volume(
        self,
        name: str,
        size: int,
        volume_type: str | None = None,
    ):
        kwargs = {
            "name": name,
            "size": size,
            "availability_zone": CINDER_VOLUME_AZ,
        }
        if volume_type:
            kwargs["volume_type"] = volume_type
        logging.info(
            "[MIGRATION] 创建空白卷 name=%s size=%s type=%s az=%s (conn scope=%s)",
            name,
            size,
            volume_type,
            CINDER_VOLUME_AZ,
            self._scope_hint(),
        )
        try:
            volume = self.conn.block_storage.create_volume(**kwargs)
            logging.info("[MIGRATION] 空白卷创建成功 volume_id=%s", volume.id)
            return volume
        except Exception as exc:  # noqa: BLE001
            logging.exception(
                "[MIGRATION] 空白卷创建失败 name=%s size=%s kwargs=%s",
                name,
                size,
                kwargs,
            )
            raise

    def get_image_size(self, image_id: str) -> int:
        """镜像大小（字节），用于推算中转机启动卷容量。"""
        image = self.conn.image.get_image(image_id)
        size = int(getattr(image, "size", 0) or 0)
        if size <= 0:
            raise ValueError(
                f"镜像 {image_id} 未返回 size，无法推算中转机启动卷大小；"
                "请改用其它镜像或在池参数中显式指定启动卷大小"
            )
        return size

    def create_boot_volume(
        self,
        name: str,
        image_id: str,
        size: int,
        volume_type: str,
    ):
        """用镜像生成一块可启动云硬盘（中转机系统盘）。"""
        kwargs: dict[str, Any] = {
            "name": name,
            "size": int(size),
            "image_id": image_id,
            "volume_type": volume_type,
            "availability_zone": CINDER_VOLUME_AZ,
        }
        logging.info(
            "[MIGRATION] 创建中转机启动卷 name=%s size=%s type=%s image=%s az=%s",
            name,
            size,
            volume_type,
            image_id,
            CINDER_VOLUME_AZ,
        )
        volume = self.conn.block_storage.create_volume(**kwargs)
        logging.info(
            "[MIGRATION] 中转机启动卷已提交 volume=%s status=%s",
            getattr(volume, "id", "?"),
            getattr(volume, "status", "?"),
        )
        return volume

    def _scope_hint(self) -> str:
        """Best-effort textual scope for log lines (never logs the password)."""
        auth = getattr(self.conn, "auth", None)
        auth_vars = self._collect_auth_attrs(auth)
        return "project_id=" + str(
            auth_vars.get("project_id")
            or auth_vars.get("project_name")
            or getattr(self.conn, "project_id", "")
        )

    @staticmethod
    def _collect_auth_attrs(auth: Any) -> dict[str, Any]:
        """Return safe auth-plugin attributes (works with __slots__ plugins)."""
        if auth is None:
            return {}
        attrs: dict[str, Any] = {}
        # keystoneauth plugins may store fields in __dict__ OR __slots__.
        # Never call vars() here: plugins without __dict__ raise TypeError.
        for name in (
            "auth_url",
            "username",
            "password",
            "user_domain_name",
            "user_domain_id",
            "project_name",
            "project_id",
            "project_domain_name",
            "project_domain_id",
            "system_scope",
            "interface",
            "region_name",
            "reauthenticate",
            "project_domain_id",
        ):
            try:
                value = getattr(auth, name)
            except (AttributeError, TypeError):
                continue
            if not callable(value):
                attrs[name] = value
        return attrs

    @staticmethod
    def _build_bfv_block_device_mapping(
        image_id: str,
        boot_volume_size: int,
        data_volume_ids: list[str],
        volume_type: str | None = None,
    ) -> list[dict[str, Any]]:
        boot_entry = {
            "uuid": image_id,
            "source_type": "image",
            "destination_type": "volume",
            "boot_index": 0,
            "volume_size": boot_volume_size,
            "delete_on_termination": False,
        }
        if volume_type:
            boot_entry["volume_type"] = volume_type
        bdm = [boot_entry]
        for volume_id in data_volume_ids:
            bdm.append(
                {
                    "uuid": volume_id,
                    "source_type": "volume",
                    "destination_type": "volume",
                    "boot_index": -1,
                    "delete_on_termination": False,
                }
            )
        return bdm

    def create_bfv_server(
        self,
        name: str,
        image_id: str,
        flavor_id: str,
        port_ids: list[str],
        boot_volume_size: int,
        data_volume_ids: list[str],
        availability_zone: str,
        admin_password: str,
        volume_type: str | None = None,
    ):
        bdm = self._build_bfv_block_device_mapping(
            image_id,
            boot_volume_size,
            data_volume_ids,
            volume_type,
        )
        logging.info(
            "[MIGRATION] 创建 BFV VM name=%s image_id=%s flavor_id=%s "
            "ports=%s az=%s boot_size=%s data_volumes=%s bdm=%s conn_scope=%s",
            name,
            image_id,
            flavor_id,
            port_ids,
            availability_zone,
            boot_volume_size,
            data_volume_ids,
            bdm,
            self._scope_hint(),
        )
        try:
            logging.info(
                "[MIGRATION] BFV VM admin_pass_set=%s",
                "yes" if admin_password else "no",
            )
            server = self.conn.compute.create_server(
                name=name,
                flavor_id=flavor_id,
                networks=[{"port": port_id} for port_id in port_ids],
                block_device_mapping_v2=bdm,
                availability_zone=availability_zone,
                # openstacksdk Server.admin_password -> Nova adminPass.
                # 不要使用 admin_pass：它不是 Server 的属性，会被 SDK 静默丢弃，
                # 导致 Nova 自动生成随机密码（nova show 可见随机 adminPass）。
                admin_password=admin_password,
            )
            logging.info("[MIGRATION] BFV VM 创建成功 server_id=%s", server.id)
            return server
        except Exception as exc:  # noqa: BLE001
            logging.exception(
                "[MIGRATION] BFV VM 创建失败 name=%s image_id=%s flavor_id=%s "
                "ports=%s az=%s boot_size=%s data_volumes=%s",
                name,
                image_id,
                flavor_id,
                port_ids,
                availability_zone,
                boot_volume_size,
                data_volume_ids,
            )
            raise

    def create_relay_server(
        self,
        name: str,
        image_id: str,
        flavor_id: str,
        port_ids: list[str],
        availability_zone: str,
        user_data: str,
        admin_password: str | None = None,
        system_volume_type: str = "",
        boot_volume_size: int | None = None,
        volume_ready_timeout: float = 900.0,
    ):
        """创建中转机：先从镜像生成启动云硬盘，再以云硬盘启动。

        必须走云硬盘启动：这套环境的 libvirt 对"镜像直起"的本地根盘做
        etcd 分布式锁时会在 resume 阶段失败
        （``virLockManagerEtcdAcquire: Failed to acquire lock`` →
        ``operation failed: resume operation failed``），而页面手工建机
        默认是云硬盘启动所以正常。配置仍由 cloud-init 注入。
        """
        volume_type = str(system_volume_type or "").strip()
        if not volume_type:
            raise ValueError(
                "未配置中转机系统盘类型：中转机走云硬盘启动，必须在页面上选择云盘类型"
            )
        size = int(boot_volume_size or 0) or relay_boot_volume_size(
            self.get_image_size(image_id)
        )
        logging.info(
            "[MIGRATION] 创建中转机 name=%s image=%s flavor=%s az=%s "
            "boot_volume=%sGiB type=%s admin_pass_set=%s",
            name,
            image_id,
            flavor_id,
            availability_zone,
            size,
            volume_type,
            "yes" if admin_password else "no",
        )
        volume = None
        volume_id = ""
        try:
            volume = self.create_boot_volume(
                name=f"{name}-root",
                image_id=image_id,
                size=size,
                volume_type=volume_type,
            )
            volume_id = str(getattr(volume, "id", "") or "")
            self.wait_volume_status(
                volume_id,
                "available",
                timeout=int(volume_ready_timeout),
                context=f"（中转机 {name} 启动卷）",
            )
            # Nova 要求 user_data 必须是 base64（openstacksdk 不会替我们编码，
            # 见 openstack/compute/v2/server.py 的 "Must be Base64 encoded"）。
            encoded_user_data = base64.b64encode(user_data.encode("utf-8")).decode(
                "ascii"
            )
            kwargs: dict[str, Any] = {
                "name": name,
                "flavor_id": flavor_id,
                "networks": [{"port": port_id} for port_id in port_ids],
                "block_device_mapping_v2": [
                    {
                        "uuid": volume_id,
                        "source_type": "volume",
                        "destination_type": "volume",
                        "boot_index": 0,
                        "delete_on_termination": True,
                    }
                ],
                "availability_zone": availability_zone,
                "user_data": encoded_user_data,
            }
            if admin_password:
                kwargs["admin_password"] = admin_password
            server = self.conn.compute.create_server(**kwargs)
        except Exception:  # noqa: BLE001 - 记录可定位的现场后原样抛出
            logging.exception(
                "[MIGRATION] 创建中转机失败 name=%s image=%s flavor=%s az=%s "
                "ports=%s user_data_bytes=%s volume_type=%s（密码不记录）",
                name,
                image_id,
                flavor_id,
                availability_zone,
                port_ids,
                len(user_data.encode("utf-8")),
                volume_type,
            )
            if volume_id:
                try:
                    self.conn.block_storage.delete_volume(volume_id)
                except Exception:  # noqa: BLE001 - 清理失败不覆盖原始错误
                    logging.exception(
                        "[MIGRATION] 清理中转机启动卷失败 volume=%s", volume_id
                    )
            raise
        logging.info(
            "[MIGRATION] 中转机已提交 name=%s server=%s boot_volume=%s，等待 agent 回连平台",
            name,
            getattr(server, "id", "?"),
            volume_id,
        )
        # 调用方（池/节点清单）要记录启动卷，删机时显式回收。
        try:
            server.root_volume_id = volume_id
        except Exception:  # noqa: BLE001 - 只影响清理路径，不影响建机
            logging.debug("[MIGRATION] 无法在实例对象上记录启动卷 id")
        return server

    def create_server_from_volumes(
        self,
        name: str,
        flavor_id: str,
        port_ids: list[str],
        boot_volume_id: str,
        data_volume_ids: list[str],
        availability_zone: str,
        admin_password: str,
    ):
        """用已建好的卷作启动盘建 VM（中转机路径的目标 VM）。"""
        bdm = [
            {
                "uuid": boot_volume_id,
                "source_type": "volume",
                "destination_type": "volume",
                "boot_index": 0,
                "delete_on_termination": False,
            }
        ]
        for volume_id in data_volume_ids:
            bdm.append(
                {
                    "uuid": volume_id,
                    "source_type": "volume",
                    "destination_type": "volume",
                    "boot_index": -1,
                    "delete_on_termination": False,
                }
            )
        logging.info(
            "[MIGRATION] 用目标卷建 VM name=%s boot=%s data=%s az=%s",
            name,
            boot_volume_id,
            data_volume_ids,
            availability_zone,
        )
        return self.conn.compute.create_server(
            name=name,
            flavor_id=flavor_id,
            networks=[{"port": port_id} for port_id in port_ids],
            block_device_mapping_v2=bdm,
            availability_zone=availability_zone,
            admin_password=admin_password,
        )

    def set_volume_bootable(self, volume_id: str, bootable: bool = True) -> None:
        """设置卷的启动标记。

        中转机通道的目标启动盘是空白卷，Cinder 默认 ``bootable=false``；
        Nova 在 BDM 里遇到 ``boot_index=0`` 的不可启动卷会直接 400 拒绝建机。
        """
        self.conn.block_storage.set_volume_bootable_status(volume_id, bootable)

    def create_volume_snapshot(self, volume_id: str, name: str, *, force: bool = True):
        """对卷打快照；force 允许对 in-use（仍挂在源 VM 上）的卷打快照。"""
        return self.conn.block_storage.create_snapshot(
            volume_id=volume_id,
            name=name,
            force=force,
        )

    def create_volume_from_snapshot(
        self,
        name: str,
        snapshot_id: str,
        size: int,
        volume_type: str | None = None,
    ):
        kwargs: dict[str, Any] = {
            "name": name,
            "snapshot_id": snapshot_id,
            "size": size,
            "availability_zone": CINDER_VOLUME_AZ,
        }
        if volume_type:
            kwargs["volume_type"] = volume_type
        return self.conn.block_storage.create_volume(**kwargs)

    def attach_volume(self, server_id: str, volume_id: str) -> str:
        """把卷挂到实例上，返回 attachment id。

        openstacksdk 4.x 的方法是 create_volume_attachment(server, volume)；
        更老的版本用的是 create_server_volume(server_id, volume_id)，这里做兼容。
        """
        create = getattr(self.conn.compute, "create_volume_attachment", None)
        if callable(create):
            attachment = create(server=server_id, volume=volume_id)
        else:
            attachment = self.conn.compute.create_server_volume(
                server_id=server_id, volume_id=volume_id
            )
        return getattr(attachment, "id", "") or ""

    def list_server_action_ids(self, server_id: str) -> set[str]:
        """列出实例最近的 instance action request id。

        挂载前先记下已存在的动作，之后只把"新出现的 attach_volume 且失败"
        当成本次挂载失败，避免把上一次重试/手工挂载留下的旧失败当成现场。
        """
        ids: set[str] = set()
        try:
            actions = self.conn.compute.server_actions(server_id)
        except Exception:  # noqa: BLE001 - 老版本 SDK/权限不足时放弃该判据
            return ids
        for action in actions or []:
            request_id = str(getattr(action, "id", "") or "")
            if request_id:
                ids.add(request_id)
        return ids

    def attach_volume_failure(
        self,
        server_id: str,
        volume_id: str,
        *,
        exclude_ids: Any = (),
        attachment_id: str = "",
    ) -> str | None:
        """返回 Nova 侧最近一次 attach_volume 的失败摘要；没有则 None。

        Cinder 卷在宿主机热插盘失败（libvirt 报错）时可能一直是 available，
        只盯卷状态会干等到超时，所以补一条 instance action 判据：
        openstacksdk 的 ServerAction.events 里会带 ``result=Error`` 与
        ``traceback``，能直接看到 ``virDomainAttachDeviceFlags() failed``。

        一台中转机可能并发挂多块盘，只认事件里明确指向本卷/本 attachment
        的失败，避免把别的卷的挂载失败算到这一块上。
        """
        excluded = {str(item) for item in (exclude_ids or ())}
        wanted = {str(volume_id), str(attachment_id)} - {""}
        try:
            actions = self.conn.compute.server_actions(server_id)
        except Exception:  # noqa: BLE001 - 查询失败时退回卷状态判据
            return None
        for action in actions or []:
            request_id = str(getattr(action, "id", "") or "")
            if request_id and request_id in excluded:
                continue
            data = action.to_dict() if hasattr(action, "to_dict") else {}
            name = str(
                data.get("action") or getattr(action, "action", "") or ""
            ).strip()
            if name != "attach_volume":
                continue
            events = data.get("events")
            if events is None:
                events = getattr(action, "events", None) or []
            for event in events:
                if hasattr(event, "to_dict"):
                    event = event.to_dict()
                if not isinstance(event, dict):
                    continue
                if str(event.get("result") or "").strip().lower() not in {
                    "error",
                    "failed",
                }:
                    continue
                if not _instance_action_mentions(event, wanted):
                    continue
                return _summarize_host_attach_error(
                    str(event.get("traceback") or "")
                    or str(event.get("event") or "attach_volume 失败")
                )
        return None

    def detach_volume(self, server_id: str, volume_id: str) -> None:
        delete = getattr(self.conn.compute, "delete_volume_attachment", None)
        if callable(delete):
            delete(server=server_id, volume=volume_id)
            return
        self.conn.compute.delete_server_volume(
            server_id=server_id, volume_id=volume_id
        )

    def delete_volume_attachment_record(self, attachment_id: str) -> bool:
        """删除 Cinder 里残留的 attachment 记录（持有实例已经不存在时用）。

        走 Cinder 的 ``DELETE /attachments/{id}``（3.44+）；SDK 没有这个方法
        或云侧拒绝时返回 False，由调用方给出人工处理提示——清理失败不该把
        一次建机直接判死。
        """
        if not attachment_id:
            return False
        remover = getattr(self.conn.block_storage, "delete_attachment", None)
        if not callable(remover):
            return False
        try:
            remover(attachment_id)
        except Exception as exc:  # noqa: BLE001 - 清不掉就交给人工
            logging.warning(
                "[MIGRATION] 清理残留 attachment 失败 id=%s: %s", attachment_id, exc
            )
            return False
        logging.warning(
            "[MIGRATION] 已清理残留 attachment id=%s（持有实例已不存在）",
            attachment_id,
        )
        return True

    def volume_attachments(self, volume_id: str) -> list[dict[str, str]]:
        """卷当前挂在哪些实例上（Cinder 侧口径）。

        只看 Nova 的 ``/servers/{id}/os-volume_attachments`` 会漏掉"实例已经
        没了、attachment 还留着"的残留。建机前核对一遍，能挡住 Nova 因为卷
        还在 in-use 而把实例打成 ERROR（中转机被强删、卸载竞态都会留下）。
        """
        volume = self.get_volume(volume_id)
        raw: Any = getattr(volume, "attachments", None)
        if raw is None:
            to_dict = getattr(volume, "to_dict", None)
            if callable(to_dict):
                try:
                    raw = (to_dict() or {}).get("attachments")
                except Exception:  # noqa: BLE001 - 读不到按"没有 attachment"处理
                    raw = None
        entries: list[dict[str, str]] = []
        for item in raw or []:
            if not isinstance(item, dict):
                to_dict = getattr(item, "to_dict", None)
                if callable(to_dict):
                    try:
                        item = to_dict() or {}
                    except Exception:  # noqa: BLE001
                        item = {}
                else:
                    item = {
                        key: getattr(item, key, "")
                        for key in ("server_id", "device", "id", "attachment_id")
                    }
            entries.append(
                {
                    "server_id": str(item.get("server_id") or ""),
                    "attachment_id": str(
                        item.get("attachment_id") or item.get("id") or ""
                    ),
                    "device": str(item.get("device") or ""),
                }
            )
        return entries

    def find_volume_attachment(self, server_id: str, volume_id: str) -> str | None:
        getter = getattr(self.conn.compute, "get_volume_attachment", None)
        if callable(getter):
            try:
                attachment = getter(server=server_id, volume=volume_id)
                return getattr(attachment, "id", None) if attachment else None
            except Exception:  # noqa: BLE001 - 查询失败时回退到列举接口
                pass
        for attachment in self.conn.compute.volume_attachments(server_id):
            if attachment.volume_id == volume_id:
                return attachment.id
        return None

    def list_server_volume_attachments(self, server_id: str) -> list[dict[str, str]]:
        """列出实例上的卷 attachment，供常驻节点孤儿对账使用。"""
        attachments: list[dict[str, str]] = []
        for attachment in self.conn.compute.volume_attachments(server_id):
            attachments.append(
                {
                    "volume_id": str(getattr(attachment, "volume_id", "") or ""),
                    "attachment_id": str(getattr(attachment, "id", "") or ""),
                    "device": str(getattr(attachment, "device", "") or ""),
                }
            )
        return attachments

    def wait_attachment_device(
        self,
        server_id: str,
        volume_id: str,
        *,
        timeout: float = 120.0,
        poll_interval: float = 2.0,
        sleeper=time.sleep,
    ) -> str:
        """等待 attachment 的 device 字段就绪，返回块设备路径。"""
        deadline = time.monotonic() + timeout
        while True:
            for attachment in self.conn.compute.volume_attachments(server_id):
                if attachment.volume_id == volume_id and attachment.device:
                    return attachment.device
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"等待卷 {volume_id} 在实例 {server_id} 上的设备路径超时"
                )
            sleeper(poll_interval)

    def delete_volume(self, volume_id: str) -> None:
        self.conn.block_storage.delete_volume(volume_id)

    def create_relay_floating_ip(self, port_id: str, floating_network_id: str):
        """给中转机端口绑一个浮动 IP，供跨云数据面互通使用。"""
        logging.info(
            "[MIGRATION] 为中转机端口绑定浮动 IP port=%s network=%s",
            port_id,
            floating_network_id,
        )
        floating_ip = self.conn.network.create_ip(
            floating_network_id=floating_network_id, port_id=port_id
        )
        logging.info(
            "[MIGRATION] 浮动 IP 已绑定 address=%s fip=%s",
            getattr(floating_ip, "floating_ip_address", "?"),
            getattr(floating_ip, "id", "?"),
        )
        return floating_ip

    def delete_relay_floating_ip(self, floating_ip_id: str) -> None:
        """释放浮动 IP；端口还挂着时 Neutron 会拒绝，交给调用方决定是否重试。"""
        self.conn.network.delete_ip(floating_ip_id)

    def delete_volume_wait(
        self,
        volume_id: str,
        *,
        timeout: float = 120.0,
        poll_interval: float = 5.0,
        sleeper=time.sleep,
        monotonic=time.monotonic,
    ) -> bool:
        """删除卷；实例刚删完时 attachment 可能还没释放，重试到超时。

        Nova 对实例的删除是异步的：即使实例已经查不到，卷可能还是 in-use，
        Cinder 会以 "must not be attached" 拒绝删除。
        """
        deadline = monotonic() + float(timeout)
        while True:
            try:
                self.conn.block_storage.delete_volume(volume_id)
                return True
            except Exception as exc:  # noqa: BLE001 - 可能只是 attachment 未释放
                # 只有"卷仍被实例占用"值得重试；鉴权失败/卷不存在之类重试到
                # 超时只会白等 120s 并掩盖真正原因。
                if not _is_attachment_busy_error(exc) or monotonic() >= deadline:
                    raise
                logging.info(
                    "[MIGRATION] 删除卷 %s 失败（attachment 可能未释放），%.0fs 后重试",
                    volume_id,
                    poll_interval,
                )
                sleeper(poll_interval)

    def delete_volume_snapshot(self, snapshot_id: str) -> None:
        self.conn.block_storage.delete_snapshot(snapshot_id)

    def create_relay_port(
        self,
        network_id: str,
        subnet_id: str | None = None,
        fixed_ip: str | None = None,
    ):
        """为中转机建端口；给了网段就固定在该网段，给了 IP 就固定该地址。"""
        kwargs: dict[str, Any] = {"network_id": network_id}
        if subnet_id:
            entry: dict[str, Any] = {"subnet_id": subnet_id}
            if fixed_ip:
                entry["ip_address"] = fixed_ip
            kwargs["fixed_ips"] = [entry]
        return self.conn.network.create_port(**kwargs)

    def list_subnets(self) -> list[dict[str, Any]]:
        """列出子网（含所属网络与网段），供中转机池的网段下拉使用。"""
        subnets = []
        for subnet in self.conn.network.subnets():
            subnet_id = str(getattr(subnet, "id", "") or "")
            name = str(getattr(subnet, "name", "") or "")
            subnets.append(
                {
                    "id": subnet_id,
                    "name": name or subnet_id,
                    "cidr": str(getattr(subnet, "cidr", "") or ""),
                    "network_id": str(getattr(subnet, "network_id", "") or ""),
                }
            )
        return subnets

    def list_volume_types(self) -> list[dict[str, str]]:
        """列出卷类型，供中转机池选择源/目标卷类型（影响配额与后端）。"""
        types = []
        for volume_type in self.conn.block_storage.types():
            type_id = str(getattr(volume_type, "id", "") or "")
            name = str(getattr(volume_type, "name", "") or "")
            types.append({"id": type_id, "name": name or type_id})
        return types

    def get_volume_quota(self, project_id: str | None = None) -> dict[str, int]:
        """尽力读取卷配额（含按卷类型的 gigabytes_<类型>）；读不到返回空字典。"""
        target = project_id or ""
        if not target:
            auth_vars = self._collect_auth_attrs(getattr(self.conn, "auth", None))
            target = str(auth_vars.get("project_id") or "")
        if not target:
            return {}
        try:
            quota = self.conn.block_storage.get_quota_set(target)
            raw = quota.to_dict() if hasattr(quota, "to_dict") else dict(quota)
        except Exception as exc:  # noqa: BLE001 - 配额读取失败不影响主流程
            logging.debug("[MIGRATION] 读取卷配额失败: %s", exc)
            return {}
        limits: dict[str, int] = {}
        for key, value in (raw or {}).items():
            try:
                limits[str(key)] = int(value)
            except (TypeError, ValueError):
                continue
        return limits

    def delete_port(self, port_id: str) -> None:
        self.conn.network.delete_port(port_id)

    def get_port(self, port_id: str):
        """按 id 取端口；不存在时抛 404（续跑复用旧端口前用它核对）。"""
        return self.conn.network.get_port(port_id)

    def get_compute_limits(self) -> dict[str, int]:
        """尽力读取计算配额用量（vCPU/RAM/实例数）；读不到返回空字典。

        中转机是"临时批量建机"，建 2×并发 台机器前先看剩余配额，比建到一半
        撞 QuotaExceeded 再回滚便宜得多。
        """
        raw: Any = None
        try:
            raw = self.conn.compute.limits()
            raw = raw.to_dict() if hasattr(raw, "to_dict") else dict(raw)
        except Exception as exc:  # noqa: BLE001 - 读不到就当没有配额信息
            logging.debug("[MIGRATION] 读取计算配额失败: %s", exc)
            return {}
        absolute = (raw or {}).get("absolute") if isinstance(raw, dict) else None
        source = absolute if isinstance(absolute, dict) else (raw or {})
        limits: dict[str, int] = {}
        for key, value in source.items():
            try:
                limits[str(key)] = int(value)
            except (TypeError, ValueError):
                continue
        return limits

    def get_network_quota(self, project_id: str | None = None) -> dict[str, int]:
        """尽力读取网络配额（端口/浮动 IP）；读不到返回空字典。"""
        target = project_id or ""
        if not target:
            auth_vars = self._collect_auth_attrs(getattr(self.conn, "auth", None))
            target = str(auth_vars.get("project_id") or "")
        if not target:
            return {}
        try:
            quota = self.conn.network.get_quota(target)
            raw = quota.to_dict() if hasattr(quota, "to_dict") else dict(quota)
        except Exception as exc:  # noqa: BLE001 - 配额读取失败不影响主流程
            logging.debug("[MIGRATION] 读取网络配额失败: %s", exc)
            return {}
        limits: dict[str, int] = {}
        for key, value in (raw or {}).items():
            try:
                limits[str(key)] = int(value)
            except (TypeError, ValueError):
                continue
        return limits

    @staticmethod
    def enable_http_debug_logging() -> None:
        """Enable openstacksdk HTTP request/response logging for debugging."""
        root = logging.getLogger()
        root.setLevel(logging.DEBUG)
        if root.handlers:
            for handler in root.handlers:
                handler.setLevel(logging.DEBUG)
        for logger_name in (
            "openstack",
            "openstack.sdk",
            "keystoneauth",
            "urllib3",
        ):
            logger = logging.getLogger(logger_name)
            logger.setLevel(logging.DEBUG)

    # ---------- lifecycle helpers ----------

    def stop_server(self, server_id: str):
        self.conn.compute.stop_server(server_id)

    def start_server(self, server_id: str):
        self.conn.compute.start_server(server_id)

    def delete_server(self, server_id: str, *, force: bool = True) -> None:
        """删除实例；默认走 Nova os-force_delete 硬删。

        软删除云（``nova.conf: reclaim_instance_interval > 0``）上的普通 delete
        只把实例置为 ``SOFT_DELETED``：实例、启动卷、端口都会滞留整个回收窗口，
        中转机/失败实例这类一次性资源会白占一天配额。因此默认硬删；个别云禁用
        os-force_delete 策略时回退普通删除，并给出软删除提示，避免删除直接失败
        把资源永久卡住。
        """
        if not server_id:
            return
        if force:
            try:
                self.conn.compute.delete_server(server_id, force=True)
                return
            except Exception as exc:  # noqa: BLE001 - 策略禁用/旧版本时回退普通删除
                if self._is_not_found(exc):
                    return
                logging.warning(
                    "[MIGRATION] 强删实例失败 server=%s（%s），回退普通删除；"
                    "若该云启用了 reclaim_instance_interval 软删除，实例/启动卷/"
                    "端口会滞留整个回收窗口，需人工确认是否手动回收",
                    server_id,
                    exc,
                )
        self.conn.compute.delete_server(server_id)

    #: 释放失败 VM 的目标资源时，等待实例真正消失的上限（秒）。实例删了但
    #: 卷还显示 in-use 是常态，卷删除本身还有 attachment-busy 重试兜底。
    RELEASE_SERVER_TIMEOUT = 120.0
    #: 单块目标卷的删除等待上限（秒）。
    RELEASE_VOLUME_TIMEOUT = 300.0

    def release_target_resources(
        self,
        *,
        server_ids: list[str] | None = None,
        volume_ids: list[str] | None = None,
        port_ids: list[str] | None = None,
        server_timeout: float | None = None,
        volume_timeout: float | None = None,
        poll_interval: float = 5.0,
        sleeper=time.sleep,
        monotonic=time.monotonic,
    ) -> dict[str, list[dict[str, str]]]:
        """按「实例 → 卷 → 端口」回收目标端资源，供放弃迁移的失败 VM 归还配额。

        顺序不能反：实例不先删，卷还是 in-use，Cinder 会以 "must not be
        attached" 拒绝删除；端口不先随实例解绑，Neutron 同样拒绝删除。

        单个资源删不掉不中断整批——能清多少清多少，剩下的如实报给用户，让
        人工只处理真正卡住的那几个。返回 ``{"released": [...], "failed": [...]}``，
        每项形如 ``{"type", "id", "error"}``。

        卷的残留挂载只自动卸载"本批要删的实例"或"已经消失的实例"：卷还挂在
        别的实例上（说明人工把卷接去了别处）时宁可报错也不硬拆。
        """
        servers = _unique_ids(server_ids)
        volumes = _unique_ids(volume_ids)
        ports = _unique_ids(port_ids)
        server_timeout = (
            self.RELEASE_SERVER_TIMEOUT
            if server_timeout is None
            else max(0.0, float(server_timeout))
        )
        volume_timeout = (
            self.RELEASE_VOLUME_TIMEOUT
            if volume_timeout is None
            else max(0.0, float(volume_timeout))
        )
        released: list[dict[str, str]] = []
        failed: list[dict[str, str]] = []

        for server_id in servers:
            try:
                self.delete_server(server_id, force=True)
            except Exception as exc:  # noqa: BLE001 - 删不掉如实回报，继续清下一个
                if self._is_not_found(exc):
                    released.append({"type": "server", "id": server_id, "error": ""})
                else:
                    failed.append(
                        {"type": "server", "id": server_id, "error": str(exc)[:300]}
                    )
                continue
            if self._wait_server_gone(
                server_id,
                timeout=server_timeout,
                poll_interval=poll_interval,
                sleeper=sleeper,
                monotonic=monotonic,
            ):
                released.append({"type": "server", "id": server_id, "error": ""})
            else:
                failed.append(
                    {
                        "type": "server",
                        "id": server_id,
                        "error": (
                            f"删除后 {server_timeout:.0f}s 内实例仍未消失，"
                            "它占用卷/端口的挂载关系可能还没释放"
                        ),
                    }
                )

        for volume_id in volumes:
            try:
                self.get_volume(volume_id)
            except Exception as exc:  # noqa: BLE001 - 卷没了就是已经释放
                if self._is_not_found(exc):
                    released.append({"type": "volume", "id": volume_id, "error": ""})
                else:
                    failed.append(
                        {"type": "volume", "id": volume_id, "error": str(exc)[:300]}
                    )
                continue
            try:
                self._clear_release_volume_attachments(
                    volume_id, releasing_servers=set(servers)
                )
                self.delete_volume_wait(
                    volume_id,
                    timeout=volume_timeout,
                    poll_interval=poll_interval,
                    sleeper=sleeper,
                    monotonic=monotonic,
                )
                released.append({"type": "volume", "id": volume_id, "error": ""})
            except Exception as exc:  # noqa: BLE001 - 单卷失败不影响其余卷
                if self._is_not_found(exc):
                    released.append({"type": "volume", "id": volume_id, "error": ""})
                else:
                    failed.append(
                        {"type": "volume", "id": volume_id, "error": str(exc)[:300]}
                    )

        for port_id in ports:
            try:
                self.delete_port(port_id)
                released.append({"type": "port", "id": port_id, "error": ""})
            except Exception as exc:  # noqa: BLE001
                if self._is_not_found(exc):
                    released.append({"type": "port", "id": port_id, "error": ""})
                else:
                    failed.append(
                        {"type": "port", "id": port_id, "error": str(exc)[:300]}
                    )

        return {"released": released, "failed": failed}

    def _wait_server_gone(
        self,
        server_id: str,
        *,
        timeout: float,
        poll_interval: float,
        sleeper,
        monotonic,
    ) -> bool:
        """等实例真正消失；查询异常按"还在"处理（宁可多等也不抢删卷）。"""
        deadline = monotonic() + timeout
        while True:
            try:
                if not self.server_exists(server_id):
                    return True
            except Exception:  # noqa: BLE001 - 查询抖动不能当成"已删除"
                pass
            if monotonic() >= deadline:
                return False
            sleeper(poll_interval)

    def _clear_release_volume_attachments(
        self, volume_id: str, *, releasing_servers: set[str]
    ) -> None:
        """删卷前清掉残留挂载；卷挂在别的活实例上时抛错，不硬拆。"""
        try:
            attachments = self.volume_attachments(volume_id)
        except Exception as exc:  # noqa: BLE001 - 读不到就交给删除重试兜底
            logging.warning(
                "[MIGRATION] 释放卷 %s 前查询挂载关系失败：%s", volume_id, exc
            )
            return
        for item in attachments:
            server_id = str(item.get("server_id") or "")
            if server_id and self._server_exists_safe(server_id):
                if server_id not in releasing_servers:
                    raise RuntimeError(
                        f"卷仍挂在实例 {server_id} 上（不是本 VM 要释放的目标机），"
                        "请人工确认后再删除"
                    )
                self.detach_volume(server_id=server_id, volume_id=volume_id)
                logging.info(
                    "[MIGRATION] 释放卷 %s：先从实例 %s 卸载", volume_id, server_id
                )
                continue
            attachment_id = str(item.get("attachment_id") or "")
            if attachment_id and self.delete_volume_attachment_record(attachment_id):
                logging.info(
                    "[MIGRATION] 释放卷 %s：清理无主 attachment %s",
                    volume_id,
                    attachment_id,
                )

    def _server_exists_safe(self, server_id: str) -> bool:
        try:
            return bool(self.server_exists(server_id))
        except Exception:  # noqa: BLE001 - 查不到按"还在"处理，宁可不拆
            return True

    def wait_server_status(
        self,
        server_id: str,
        target: str,
        fail_states: set[str] | None = None,
        timeout: int = 900,
        poll_interval: int = 5,
        not_found_grace: float = 120.0,
    ):
        """等待实例达到目标状态，容忍 create 之后的短暂 404。

        实例刚创建时可能还没落到 Nova 的 cell DB，立刻查询会拿到 404
        "Instance could not be found"；把它当成立即失败会把一次成功的建机
        判死。这里在 not_found_grace 秒内继续轮询，超时才报错。
        """
        return self._wait_server_state(
            server_id,
            target=target,
            fail_states=fail_states,
            timeout=timeout,
            poll_interval=poll_interval,
            not_found_grace=not_found_grace,
            start_if_shutoff=False,
        )

    def wait_server_booted(
        self,
        server_id: str,
        *,
        target: str = "ACTIVE",
        fail_states: set[str] | None = None,
        timeout: int = 900,
        poll_interval: int = 5,
        not_found_grace: float = 120.0,
    ):
        """等待建机流程把实例带到目标状态；只有停在 SHUTOFF 才补一次 start。

        多数云在 create 后会自动开机，插队调 os-start 只会撞上 404/409。
        """
        return self._wait_server_state(
            server_id,
            target=target,
            fail_states=fail_states,
            timeout=timeout,
            poll_interval=poll_interval,
            not_found_grace=not_found_grace,
            start_if_shutoff=True,
        )

    @staticmethod
    def _is_not_found(exc: Exception) -> bool:
        """识别 openstacksdk 的 NotFoundException，兼容测试里的鸭子类型。"""
        return (
            getattr(exc, "status_code", None) == 404
            or type(exc).__name__ == "NotFoundException"
        )

    def _wait_server_state(
        self,
        server_id: str,
        *,
        target: str,
        fail_states: set[str] | None,
        timeout: int,
        poll_interval: int,
        not_found_grace: float,
        start_if_shutoff: bool,
    ):
        fail_states = fail_states or {"ERROR", "PAUSED", "SUSPENDED"}
        # timeout <= 0 表示不限时，与 wait_volume_status 的语义保持一致。
        deadline = time.time() + timeout if float(timeout or 0) > 0 else None
        visibility_deadline = time.time() + not_found_grace
        started = False
        while True:
            try:
                server = self.conn.compute.get_server(server_id)
            except Exception as exc:  # noqa: BLE001 - 404 是建机后的可见性竞态
                if not self._is_not_found(exc):
                    raise
                if time.time() >= visibility_deadline:
                    raise RuntimeError(
                        f"实例 {server_id} 创建后仍不可见（Nova 返回 404），"
                        "可能是构建失败被云侧回收，请检查 nova-compute 日志"
                    ) from exc
                time.sleep(poll_interval)
                continue
            if server is None:
                if time.time() >= visibility_deadline:
                    raise RuntimeError(f"实例 {server_id} 创建后仍不可见")
                time.sleep(poll_interval)
                continue
            status = str(getattr(server, "status", "") or "")
            if status == target:
                return server
            if status in fail_states:
                # 把 Nova 的 fault 原文带上：区分"平台残留锁"和"请求本身有错"
                # 全靠它，只报一个 ERROR 状态排查成本极高。
                fault_text = self._fault_to_text(getattr(server, "fault", None))
                detail = f"：{fault_text}" if fault_text else ""
                raise RuntimeError(
                    f"VM {server_id} 状态异常: {status}（期望 {target}）{detail}"
                )
            if start_if_shutoff and status == "SHUTOFF" and not started:
                # 只有云侧确实没有自动开机时才兜底启动，避免创建后立刻插队。
                self.start_server(server_id)
                started = True
            if deadline is not None and time.time() >= deadline:
                break
            time.sleep(poll_interval)
        raise TimeoutError(f"等待 VM {server_id} 达到 {target} 超时")

    def wait_snapshot_status(
        self,
        snapshot_id: str,
        target: str = "available",
        timeout: float | None = None,
        poll_interval: int = 5,
        *,
        context: str = "",
        should_stop: Callable[[], bool] | None = None,
        on_wait: Callable[[float], None] | None = None,
    ):
        """等待快照达到目标状态。

        ``timeout`` <= 0 表示不限时（默认，见 ``snapshot_ready_timeout_default``）：
        商业存储上打快照常是存储侧全量拷贝，200GiB 的卷也可能超过 1 小时，按
        时间判死只会把"只是慢"的快照判失败，而云上其实还在正常打快照，
        平台却已经回收了资源。等待期间每 60s 打点一次记录进度（同时调用
        ``on_wait``，调用方用它刷新台账时间戳，避免长等待期间被对账逻辑当成
        孤儿资源清理），需要中止时由 ``should_stop`` 回调决定（例如用户取消
        作业）。
        """
        if timeout is None:
            timeout = snapshot_ready_timeout_default()
        deadline = time.time() + float(timeout) if float(timeout or 0) > 0 else None
        last_status = "unknown"
        polls = 0
        while True:
            if should_stop is not None and should_stop():
                raise RuntimeError(
                    f"等待快照 {snapshot_id} 达到 {target} 被取消"
                    f"（已等待 {polls * poll_interval}s，最后状态 {last_status}）{context}"
                )
            snapshot = self.conn.block_storage.get_snapshot(snapshot_id)
            last_status = str(snapshot.status or "unknown")
            status = _normalize_status(last_status)
            if status == _normalize_status(target):
                return snapshot
            if status.startswith("error"):
                raise RuntimeError(
                    f"快照 {snapshot_id} 状态异常: {last_status}{context}"
                )
            polls += 1
            if polls % 12 == 0:
                # 商业存储打快照可能是全量拷贝，几分钟没有任何输出会让用户
                # 以为任务卡死；按同样的节奏打点，日志里能看出还在推进。
                logging.warning(
                    "[MIGRATION] 快照 %s 等待 %s，当前状态 %s，已等待 %ss%s",
                    snapshot_id,
                    target,
                    last_status,
                    polls * poll_interval,
                    context,
                )
                if on_wait is not None:
                    on_wait(float(polls * poll_interval))
            if deadline is not None and time.time() >= deadline:
                break
            time.sleep(poll_interval)
        raise TimeoutError(
            f"等待快照 {snapshot_id} 达到 {target} 超时"
            f"（等待 {float(timeout):.0f}s，最后状态 {last_status}）{context}"
        )

    def wait_volume_status(
        self,
        volume_id: str,
        target: str = "available",
        timeout: float | None = None,
        poll_interval: int = 5,
        *,
        context: str = "",
        should_stop: Callable[[], bool] | None = None,
        on_wait: Callable[[float], None] | None = None,
        failure_probe: Callable[[], str | None] | None = None,
        failure_probe_interval_polls: int = 6,
    ):
        """等待卷达到目标状态。

        ``timeout`` <= 0 表示不限时（默认，见 ``volume_ready_timeout_default``）：
        商业存储上「快照 → 派生卷」常是存储侧全量拷贝，一块 1TiB 盘几小时很
        正常，按时间判死会让平台在云上还在建盘时就判失败并回收资源。等待期间
        每 60s 打点一次记录进度（同时调用 ``on_wait``，调用方用它刷新台账
        时间戳，避免长等待期间被对账逻辑当成孤儿资源清理），需要中止时由
        ``should_stop`` 回调决定。``failure_probe`` 是可选的外部失败判据
        （如 Nova instance action / attachment 记录），返回非空字符串即
        立刻按挂载失败收尾，不必干等到超时。
        """
        if timeout is None:
            timeout = volume_ready_timeout_default()
        deadline = time.time() + float(timeout) if float(timeout or 0) > 0 else None
        wanted = _normalize_status(target)
        last_status = "unknown"
        polls = 0
        seen_attaching = False
        while True:
            if should_stop is not None and should_stop():
                raise RuntimeError(
                    f"等待卷 {volume_id} 达到 {target} 被取消"
                    f"（已等待 {polls * poll_interval}s，最后状态 {last_status}）{context}"
                )
            volume = self.conn.block_storage.get_volume(volume_id)
            last_status = str(volume.status or "unknown")
            status = _normalize_status(last_status)
            if status == wanted:
                return volume
            if status.startswith("error"):
                raise RuntimeError(
                    f"卷 {volume_id} 状态异常: {last_status}{context}"
                )
            if wanted == "in_use":
                # attach 失败会被 Cinder 回滚：先 attaching 再回到 available。
                # 这通常意味着挂载目标所在宿主机连不上存储后端，不能干等到超时。
                if status == "attaching":
                    seen_attaching = True
                elif seen_attaching and status == "available":
                    raise RuntimeError(
                        f"卷 {volume_id} 挂载被回滚：先进入 attaching 又回到 available。"
                        "通常表示挂载目标的宿主机无法连接该卷的存储后端"
                        "（主机组/LUN 映射/iSCSI、FC 链路），请检查该宿主机与阵列的对接。"
                        f"{context}"
                    )
            polls += 1
            if (
                failure_probe is not None
                and polls % max(int(failure_probe_interval_polls or 1), 1) == 0
            ):
                detail = failure_probe()
                if detail:
                    raise RuntimeError(
                        f"卷 {volume_id} 挂载失败: {detail}{context}"
                    )
            if polls % 12 == 0:
                logging.warning(
                    "[MIGRATION] 卷 %s 等待 %s，当前状态 %s，已等待 %ss%s",
                    volume_id,
                    target,
                    last_status,
                    polls * poll_interval,
                    context,
                )
                if on_wait is not None:
                    on_wait(float(polls * poll_interval))
            if deadline is not None and time.time() >= deadline:
                break
            time.sleep(poll_interval)
        raise TimeoutError(
            f"等待卷 {volume_id} 达到 {target} 超时"
            f"（等待 {float(timeout):.0f}s，最后状态 {last_status}）{context}"
        )

    def log(self, message: str, level: str = "info") -> None:
        getattr(logging, level)(f"[MIGRATION] {message}")

    def diagnostic_info(self) -> dict[str, Any]:
        """Return facts about the connection scope for manual debugging."""
        conn = self.conn
        auth = getattr(conn, "auth", None)
        # Authorize first so the plugin finishes name/UUID resolution.
        try:
            conn.authorize()
        except Exception as exc:  # noqa: BLE001
            return {"authorize_error": str(exc)}
        auth_vars = self._collect_auth_attrs(auth)
        auth_vars.pop("password", None)

        def _primitive(value: Any) -> Any:
            if isinstance(value, (str, int, float, bool)) or value is None:
                return value
            return repr(value)[:240]

        info: dict[str, Any] = {
            "diag_version": DIAG_VERSION,
            "auth_url": getattr(auth, "auth_url", None),
            "auth_plugin": type(auth).__name__ if auth else None,
            # Full attribute dump (password removed) lets us verify the scope
            # that openstacksdk actually resolved for this account.
            "auth_attrs": {
                key: _primitive(value)
                for key, value in auth_vars.items()
                if "pass" not in key.lower()
                and "token" not in key.lower()
                and not callable(value)
            },
        }
        # Real API probe with the same connection exposes scope/quota problems.
        info["probe"] = {}
        try:
            volumes = list(conn.block_storage.volumes(limit=1))
            info["probe"]["volume_list_ok"] = True
            info["probe"]["volume_count_sample"] = len(volumes)
        except Exception as exc:  # noqa: BLE001
            info["probe"]["volume_list_ok"] = False
            info["probe"]["volume_list_error"] = str(exc)
        try:
            servers = list(conn.compute.servers(limit=1))
            info["probe"]["compute_list_ok"] = True
            info["probe"]["compute_count_sample"] = len(servers)
        except Exception as exc:  # noqa: BLE001
            info["probe"]["compute_list_ok"] = False
            info["probe"]["compute_list_error"] = str(exc)
        return info
