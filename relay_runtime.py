"""中转机通道的运行时装配：表单参数 → 池 / 搬运器 / 对账器。"""
from __future__ import annotations

import logging
import re
import time
from relay_transfer import rate_schedule as build_rate_schedule
from dataclasses import asdict, dataclass, field
from typing import Any, Callable

from env_utils import env_float, env_int, env_str

from relay_ledger import set_phase as set_record_phase
from relay_orchestrator import RelayVolumeMover, slot_wait_snapshot
from relay_pool import RelayPool
from relay_protocol import DEFAULT_CHUNK, issue_token
from relay_reaper import TERMINAL_PHASES, RelayReaper
from relay_scheduler import NodeNotReadyError, NoCapacityError
from relay_volumes import VolumeLifecycle

#: 台账里已完结记录的保留时长；超过后由 finish() 机会性回收，避免无限增长。
LEDGER_RETENTION_SECONDS = 7 * 24 * 3600.0

#: 单卷数据面拷贝的墙钟上限（秒），0 = 不限时。真正防卡死的是 stall_timeout 的
#: 字节进度看门狗：1TiB 盘按 50MB/s 要 5.8 小时，按 6 小时墙钟判死会把"只是慢"
#: 的拷贝判失败。用 MIGRATION_RELAY_RESULT_TIMEOUT 配置上限。
RELAY_RESULT_TIMEOUT_SECONDS = 0.0

#: 对账清理"残留"记录的最短静默窗口（秒）。等待建盘/派生卷期间台账会按 60s
#: 打点刷新 updated_at，所以这个窗口只要覆盖"挂载"这类无打点的步骤即可。
RELAY_REAPER_MIN_STALE_SECONDS = 3600.0

#: ephemeral 自动扩池的硬上限。池大小只为"对齐传输并发"而扩，不能无限建机：
#: 峰值需求（vm_concurrency × 每 VM 并发盘数）靠不限时排队兜底，不是靠扩池。
EPHEMERAL_POOL_HARD_CAP_DEFAULT = 16

#: 传输并发的绝对上限，与「传输并发」表单的 max=8 保持一致。
TRANSFER_CONCURRENCY_LIMIT = 8


def relay_pool_hard_cap() -> int:
    """ephemeral 自动扩池的硬上限，MIGRATION_RELAY_MAX_POOL_SIZE 可覆盖。"""
    return env_int(
        "MIGRATION_RELAY_MAX_POOL_SIZE",
        EPHEMERAL_POOL_HARD_CAP_DEFAULT,
        minimum=1,
    )


def effective_transfer_concurrency(options: dict[str, Any]) -> int:
    """表单口径的传输并发：relay_transfer_concurrency 缺省时沿用卷拷贝并发。"""
    raw = options.get("relay_transfer_concurrency")
    if raw is None or str(raw).strip() == "":
        raw = options.get("volume_concurrency") or 1
    try:
        value = int(raw)
    except (TypeError, ValueError):
        value = 1
    return max(1, min(value, TRANSFER_CONCURRENCY_LIMIT))


def expand_ephemeral_pool_size(
    configured: int,
    port_ids: list[str],
    options: dict[str, Any],
    *,
    side: str,
) -> int:
    """临时池大小与传输并发对齐（口径 A，仅 ephemeral）。

    池小并发大时，多出来的盘只能在 1800s 里排队；把池扩到并发即可让每块
    在途盘都有机器。显式给了中转机端口列表时不扩池——节点数超过端口数会
    有机器拿不到网络，改为由「传输并发」收敛到端口数并告警。
    """
    effective = effective_transfer_concurrency(options)
    if port_ids:
        if effective > len(port_ids):
            logging.warning(
                "[MIGRATION] %s中转机显式指定了 %s 个端口，传输并发 %s 将收敛到端口数",
                side,
                len(port_ids),
                effective,
            )
        return configured
    cap = relay_pool_hard_cap()
    target = min(max(int(configured), effective), cap)
    if target > configured:
        logging.info(
            "[MIGRATION] %s中转机池大小由 %s 扩到 %s（传输并发=%s，硬上限=%s）",
            side,
            configured,
            target,
            effective,
            cap,
        )
    return target


def relay_result_timeout_default() -> float:
    """单卷拷贝的墙钟上限；0 = 不限时（默认）。"""
    return env_float(
        "MIGRATION_RELAY_RESULT_TIMEOUT", RELAY_RESULT_TIMEOUT_SECONDS, minimum=0.0
    )


RELAY_PHASE_LABELS = {
    "queued": "排队中",
    "snapshotting": "打快照",
    "cloning": "派生中转卷",
    "attaching_source": "挂载源卷",
    "attaching_target": "挂载目标卷",
    "copying": "全量传输",
    "verifying": "校验数据",
    "detaching": "卸载卷",
    "cleaning": "收尾清理",
    "done": "完成",
    "cleaned": "已清理",
    "failed": "失败",
    "failed_retained": "失败（已保留中间卷）",
}

# 采样窗口太短时（页面高频轮询、其他接口也在取快照）差分噪声极大，
# 这种时候沿用上一次的速率，避免页面出现 0 或几十 GiB/s 的抖动。
MIN_THROUGHPUT_WINDOW = 0.5


def relay_phase_label(phase: str) -> str:
    """把台账里的英文阶段映射成与 RBD 路径同风格的中文标签。"""
    return RELAY_PHASE_LABELS.get(phase or "", phase or "")


@dataclass
class PoolConfig:
    size: int
    image: str
    flavor: str
    az: str
    network: str
    subnet: str = ""
    volume_type: str = ""
    system_volume_type: str = ""
    data_floating_network: str = ""
    fixed_ips: list[str] = field(default_factory=list)
    port_ids: list[str] = field(default_factory=list)
    #: 作业启动时先建几台；0 = 用 size（临时池按需扩到 size，见 expand 逻辑）。
    initial_size: int = 0


@dataclass
class RelayChannelConfig:
    platform_url: str
    source: PoolConfig
    target: PoolConfig
    token_ttl: int = 3600
    agent_install: str = "bootstrap"
    data_port: int = 9200
    admin_password: str = ""
    ssh_public_key: str = ""
    copy_retries: int = 3
    full_verify: bool = False
    heartbeat_interval: int = 10
    heartbeat_timeout: int = 30
    stall_timeout: float = 300.0
    slot_wait_timeout: float = 1800.0
    #: 挂载 / 卸载等待上限（秒）；None = 用环境变量兜底（默认 600s），0 = 不限时。
    attach_ready_timeout: float | None = None
    #: 「打快照 / 快照派生卷」的等待超时（秒）。0 = 不限时（默认）：商业存储
    #: 上这一步常是存储侧全量拷贝，200GiB 也能超过 1 小时，按时间判死会让
    #: 平台在云上还在建盘时就判失败并回收资源。给了正数则按下面 env 的
    #: 基线一同参与"按卷大小自适应"。
    volume_ready_timeout: float = 0.0
    snapshot_ready_timeout: float = 0.0
    hole_mode: str = "skip"
    source_cloud: str = ""
    target_cloud: str = ""
    rate_limit_bytes_per_sec: float = 0.0
    #: 时段限速切换表：absolute epoch → bytes/sec，空表 = 不限速。
    rate_schedule: list[dict[str, float]] = field(default_factory=list)
    chunk_size: int = DEFAULT_CHUNK
    ready_timeout: float = 180.0
    #: 单卷拷贝的墙钟上限（秒），0 = 不限时；防卡死靠 stall_timeout。
    result_timeout: float = 0.0
    node_mode: str = "persistent"
    slots_per_node: int = 5
    max_nodes: int = 6
    min_nodes: int = 1
    idle_scale_down_seconds: float = 86400.0
    queue_timeout_seconds: float = 1800.0


_REQUIRED_FIELDS = (
    ("relay_platform_url", "中转机回连平台地址"),
    ("relay_source_image", "源端中转机镜像"),
    ("relay_source_flavor", "源端中转机 flavor"),
    ("relay_source_az", "源端中转机可用区"),
    ("relay_source_system_volume_type", "源端中转机系统盘类型"),
    ("relay_target_image", "目标端中转机镜像"),
    ("relay_target_flavor", "目标端中转机 flavor"),
    ("relay_target_az", "目标端中转机可用区"),
    ("relay_target_system_volume_type", "目标端中转机系统盘类型"),
)

_FORM_SCALAR_FIELDS = (
    "relay_platform_url",
    "relay_source_image",
    "relay_source_flavor",
    "relay_source_az",
    "relay_source_network",
    "relay_source_subnet",
    "relay_source_ips",
    "relay_source_volume_type",
    "relay_source_system_volume_type",
    "relay_source_data_floating_network",
    "relay_source_size",
    "relay_target_image",
    "relay_target_flavor",
    "relay_target_az",
    "relay_target_network",
    "relay_target_subnet",
    "relay_target_ips",
    "relay_target_volume_type",
    "relay_target_system_volume_type",
    "relay_target_data_floating_network",
    "relay_target_size",
    "relay_token_ttl",
    "relay_agent_install",
    "relay_data_port",
    "relay_admin_password",
    "relay_ssh_public_key",
    "relay_ready_timeout",
    "relay_heartbeat_interval",
    "relay_heartbeat_timeout",
    "relay_copy_retries",
    "relay_stall_timeout",
    "relay_slot_wait_seconds",
    "relay_attach_ready_timeout",
    "relay_transfer_concurrency",
    "relay_disk_retry_wait_seconds",
    "relay_hole_mode",
    # 时段限速：RBD 直连与中转机通道共用，两条通道都要能拿到这两个字段
    # （以前只塞进了表单、没有进 options，等于没生效）。
    "offpeak_window",
    "offpeak_rate_limit_mb_s",
    "relay_full_verify",
    "relay_node_mode",
    "relay_slots_per_node",
    "relay_max_nodes",
    "relay_min_nodes",
    "relay_idle_scale_down_hours",
)

_FORM_LIST_FIELDS = ("relay_source_ports", "relay_target_ports")


def _as_list(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(item) for item in value]
    if value in (None, ""):
        return []
    return [str(value)]


def _form_float(
    options: dict[str, Any], key: str, *, default: float | None = None
) -> float | None:
    """读表单数值：空值返回 default，非法值也回退 default。

    不能写成 ``float(options.get(key) or default)``：``0`` 是合法取值
    （如「等待空闲槽位」的 0 = 不限时），但 falsy 会被 or 吃掉。
    """
    raw = options.get(key)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        return float(raw)
    except (TypeError, ValueError):
        return default


def _split_ips(value: Any) -> list[str]:
    """解析固定 IP 输入：支持逗号、分号、空白分隔，多台按顺序取用。"""
    if isinstance(value, list):
        raw = value
    else:
        raw = re.split(r"[,;\s]+", str(value or ""))
    return [item.strip() for item in raw if str(item).strip()]


def relay_options_from_form(form: Any) -> dict[str, Any]:
    """把表单字段收敛成 options 片段，便于单测与复用。"""
    options: dict[str, Any] = {
        "data_channel": str(form.get("data_channel") or "rbd").strip().lower()
    }
    for key in _FORM_SCALAR_FIELDS:
        options[key] = str(form.get(key) or "").strip()
    for key in _FORM_LIST_FIELDS:
        getlist = getattr(form, "getlist", None)
        options[key] = list(getlist(key)) if callable(getlist) else []
    return options


def parse_relay_options(options: dict[str, Any]) -> RelayChannelConfig | None:
    """解析中转机通道配置；未启用该通道时返回 None。"""
    if str(options.get("data_channel") or "rbd").strip().lower() != "relay":
        return None

    node_mode = (
        "persistent"
        if str(options.get("relay_node_mode") or "").strip().lower() == "persistent"
        else "ephemeral"
    )
    # 常驻模式的镜像/flavor/网络/卷类型来自资源页的池参数，作业表单只需选 AZ。
    required = (
        (
            ("relay_source_az", "源端中转机可用区"),
            ("relay_target_az", "目标端中转机可用区"),
        )
        if node_mode == "persistent"
        else _REQUIRED_FIELDS
    )
    missing = [
        label
        for key, label in required
        if not str(options.get(key) or "").strip()
    ]
    if missing:
        raise ValueError("中转机通道缺少必填项: " + "、".join(missing))

    source_size = int(options.get("relay_source_size") or 2)
    target_size = int(options.get("relay_target_size") or 2)
    source_configured, target_configured = source_size, target_size
    source_ports = _as_list(options.get("relay_source_ports"))
    target_ports = _as_list(options.get("relay_target_ports"))
    if node_mode == "ephemeral":
        source_size = expand_ephemeral_pool_size(
            source_size, source_ports, options, side="源端"
        )
        target_size = expand_ephemeral_pool_size(
            target_size, target_ports, options, side="目标端"
        )
    if source_size < 1 or target_size < 1:
        raise ValueError("中转机池大小必须大于 0")
    # 临时池默认"先按表单配置的台数建，用满后按需扩到并发上限"，不再开工
    # 就把 2×并发 台全建出来；MIGRATION_RELAY_EAGER_POOL=1 可回到旧行为。
    eager = env_str("MIGRATION_RELAY_EAGER_POOL", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    source_initial = source_size if eager else min(max(source_configured, 1), source_size)
    target_initial = target_size if eager else min(max(target_configured, 1), target_size)

    slot_wait = max(
        _form_float(options, "relay_slot_wait_seconds", default=1800.0) or 0.0,
        0.0,
    )
    attach_timeout = _form_float(options, "relay_attach_ready_timeout")
    if attach_timeout is not None:
        attach_timeout = max(min(float(attach_timeout), 7 * 24 * 3600.0), 0.0)

    rate_limit_mb = float(options.get("rate_limit_mb_s") or 0)
    # 时段限速：只在填了时段或低谷速率时才算切换表（否则保持"不限速"语义）。
    offpeak_window = str(options.get("offpeak_window") or "").strip()
    offpeak_rate_mb = float(options.get("offpeak_rate_limit_mb_s") or 0)
    rate_schedule = build_rate_schedule(
        rate_limit_mb * 1024 * 1024,
        offpeak_rate_mb * 1024 * 1024 if offpeak_rate_mb else None,
        offpeak_window,
    )
    hole_mode = str(options.get("relay_hole_mode") or "").strip().lower() or "skip"
    if hole_mode not in {"skip", "zero", "off"}:
        hole_mode = "skip"
    return RelayChannelConfig(
        platform_url=str(options["relay_platform_url"]).strip().rstrip("/"),
        source=PoolConfig(
            size=source_size,
            initial_size=source_initial,
            image=str(options.get("relay_source_image") or "").strip(),
            flavor=str(options.get("relay_source_flavor") or "").strip(),
            az=str(options.get("relay_source_az") or "").strip(),
            network=str(options.get("relay_source_network") or "").strip(),
            subnet=str(options.get("relay_source_subnet") or "").strip(),
            volume_type=str(options.get("relay_source_volume_type") or "").strip(),
            system_volume_type=(
                str(options.get("relay_source_system_volume_type") or "").strip()
            ),
            data_floating_network=(
                str(options.get("relay_source_data_floating_network") or "").strip()
            ),
            fixed_ips=_split_ips(options.get("relay_source_ips")),
            port_ids=_as_list(options.get("relay_source_ports")),
        ),
        target=PoolConfig(
            size=target_size,
            initial_size=target_initial,
            image=str(options.get("relay_target_image") or "").strip(),
            flavor=str(options.get("relay_target_flavor") or "").strip(),
            az=str(options.get("relay_target_az") or "").strip(),
            network=str(options.get("relay_target_network") or "").strip(),
            subnet=str(options.get("relay_target_subnet") or "").strip(),
                    volume_type=(
                        str(options.get("relay_target_volume_type") or "").strip()
                        or str(options.get("target_volume_type") or "").strip()
                    ),
            system_volume_type=(
                str(options.get("relay_target_system_volume_type") or "").strip()
            ),
            data_floating_network=(
                str(options.get("relay_target_data_floating_network") or "").strip()
            ),
            fixed_ips=_split_ips(options.get("relay_target_ips")),
            port_ids=_as_list(options.get("relay_target_ports")),
        ),
        token_ttl=int(options.get("relay_token_ttl") or 3600),
        agent_install=(
            "baked"
            if str(options.get("relay_agent_install") or "").strip().lower()
            == "baked"
            else "bootstrap"
        ),
        data_port=int(options.get("relay_data_port") or 9200),
        admin_password=str(options.get("relay_admin_password") or ""),
        ssh_public_key=str(options.get("relay_ssh_public_key") or "").strip(),
        copy_retries=max(int(options.get("relay_copy_retries") or 3), 0),
        full_verify=str(options.get("relay_full_verify") or "").strip().lower()
        in {"1", "true", "yes", "on"},
        heartbeat_interval=max(int(options.get("relay_heartbeat_interval") or 10), 1),
        heartbeat_timeout=max(int(options.get("relay_heartbeat_timeout") or 30), 1),
        stall_timeout=max(float(options.get("relay_stall_timeout") or 300.0), 30.0),
        # 0 = 不限时：拷多慢都不判死，卡住由 stall_timeout 的进度看门狗兜底。
        result_timeout=max(
            float(
                options.get("relay_result_timeout")
                or relay_result_timeout_default()
                or 0.0
            ),
            0.0,
        ),
        # 「等待空闲槽位」两种模式统一口径：0 = 不限时；空值取默认 1800s。
        slot_wait_timeout=slot_wait,
        # 挂载等待：空值 = 用环境变量兜底（默认 600s），0 = 不限时。
        attach_ready_timeout=attach_timeout,
        volume_ready_timeout=max(float(options.get("volume_ready_timeout") or 0.0), 0.0),
        # 页面只有一个「卷/快照就绪超时」输入；未单独给快照超时时沿用它。
        snapshot_ready_timeout=max(
            float(
                options.get("snapshot_ready_timeout")
                or options.get("volume_ready_timeout")
                or 0.0
            ),
            0.0,
        ),
        hole_mode=hole_mode,
        ready_timeout=max(float(options.get("relay_ready_timeout") or 180), 1.0),
        source_cloud=str(options.get("source_cloud") or ""),
        target_cloud=str(options.get("target_cloud") or ""),
        rate_limit_bytes_per_sec=rate_limit_mb * 1024 * 1024,
        rate_schedule=rate_schedule,
        # 常驻模式在 Task 14 完成前不可用，因此表单默认仍走 ephemeral；
        # 只有显式传 relay_node_mode=persistent 才启用常驻池。
        node_mode=node_mode,
        slots_per_node=max(int(options.get("relay_slots_per_node") or 5), 1),
        max_nodes=max(int(options.get("relay_max_nodes") or 6), 1),
        min_nodes=max(int(options.get("relay_min_nodes") or 1), 0),
        idle_scale_down_seconds=(
            max(float(options.get("relay_idle_scale_down_hours") or 24), 0.0) * 3600.0
        ),
    )


class SchedulerPoolAdapter:
    """把 RelayScheduler 适配成 RelayVolumeMover 期望的池接口。"""

    def __init__(self, scheduler: Any, *, job_id: str, role: str, tenant_key: str, az: str):
        self.scheduler = scheduler
        self.job_id = job_id
        self.role = role
        self.tenant_key = tenant_key
        self.az = az

    def acquire(self, task_id: str) -> Any:
        """返回空闲槽位；没有容量时返回 None，交给搬运器统一排队。

        常驻池旧实现把池满当成异常抛错，导致「等待空闲槽位」只对临时池生效。
        这里改用调度器的 try_acquire：能扩容就扩容，扩不动就返回 None，由
        ``RelayVolumeMover._acquire_with_wait`` 用作业表单的超时（0=不限时）
        排队，两种模式口径一致。
        """
        try:
            return self.scheduler.try_acquire(
                task_id,
                job_id=self.job_id,
                role=self.role,
                tenant_key=self.tenant_key,
                az=self.az,
                vm_id=task_id,
            )
        except NodeNotReadyError:
            # 建出来的中转机注册不上是硬故障，不是"池满"：当成池满会让上层
            # 按轮询反复建机/删机，最后只报"没有空闲机器"，把真正可操作的
            # 原因（cloud-init / 平台连通性 / bootstrap 401）盖掉。
            raise
        except NoCapacityError as exc:
            logging.info("[MIGRATION] 常驻中转机暂无空闲槽位: %s", exc)
            return None

    def release(self, node_id: str, *, lease_id: str = "") -> None:
        # 带上 job_id / lease_id：同一常驻节点会被同租户的多个作业共享，
        # 串作业释放会把别人在拷的卷判成空闲。
        self.scheduler.release(node_id, job_id=self.job_id, lease_id=lease_id)

    def describe(self) -> list[str]:
        pool = getattr(self.scheduler, "describe", None)
        if callable(pool):
            return pool(self.tenant_key, self.role, self.az)
        return []

    def has_live_holder(self) -> bool:
        """池内是否还有在线节点；全部失联时不再无限排队。"""
        described = self.describe()
        if not described:
            return False
        return any("(agent-unreachable)" not in item for item in described)


class RelayRuntime:
    """一次作业共享一套池与搬运器；作业结束统一收尾。"""

    def __init__(
        self,
        *,
        config: RelayChannelConfig,
        source_os: Any,
        target_os: Any,
        state: Any,
        ledger: Any,
        job_id: str,
        admin_password: str = "",
        inventory: Any = None,
        leases: Any = None,
        registry: Any = None,
        scheduler: Any = None,
        scheduler_factory: Any = None,
        should_stop: Callable[[], bool] | None = None,
        extra_live_jobs: Callable[[], set[str]] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.config = config
        self.state = state
        self.ledger = ledger
        self.job_id = job_id
        self.inventory = inventory
        self.leases = leases
        self.registry = registry or state
        self.scheduler = scheduler
        self.scheduler_factory = scheduler_factory
        # 卷/快照等待默认不限时，必须能感知用户取消，否则工作线程会一直挂着。
        self.should_stop = should_stop or (lambda: False)
        #: 进程内活跃作业之外的"还在用中间产物"的作业（进程重启后被中断、等待
        #: 续跑的作业）。没有它，重启后对账会把别人在途的派生卷当孤儿删掉。
        self.extra_live_jobs = extra_live_jobs
        self.clock = clock
        self._progress_samples: dict[str, tuple[float, int, float | None]] = {}
        self._progress_percent: dict[str, float] = {}
        self._created_ports: dict[str, list[str]] = {"source": [], "target": []}
        self.lifecycle = VolumeLifecycle(
            source_os,
            target_os,
            ready_timeout=config.volume_ready_timeout or None,
            snapshot_timeout=config.snapshot_ready_timeout or None,
            attach_timeout=config.attach_ready_timeout,
            should_stop=self.should_stop,
        )
        self.source_pool = RelayPool(
            role="source",
            job_id=job_id,
            az=config.source.az,
            size=config.source.size,
            initial_size=config.source.initial_size,
            image_id=config.source.image,
            flavor_id=config.source.flavor,
            port_ids=config.source.port_ids,
            admin_password=config.admin_password or admin_password,
            platform_url=config.platform_url,
            token_factory=self._token,
            os_utils=source_os,
            state=state,
            data_port=config.data_port,
            bootstrap=config.agent_install == "bootstrap",
            ssh_public_key=config.ssh_public_key,
            heartbeat_timeout=config.heartbeat_timeout,
            subnet_id=config.source.subnet,
            fixed_ips=config.source.fixed_ips,
            system_volume_type=config.source.system_volume_type,
            data_floating_network=config.source.data_floating_network,
        )
        self.target_pool = RelayPool(
            role="target",
            job_id=job_id,
            az=config.target.az,
            size=config.target.size,
            initial_size=config.target.initial_size,
            image_id=config.target.image,
            flavor_id=config.target.flavor,
            port_ids=config.target.port_ids,
            admin_password=config.admin_password or admin_password,
            platform_url=config.platform_url,
            token_factory=self._token,
            os_utils=target_os,
            state=state,
            data_port=config.data_port,
            bootstrap=config.agent_install == "bootstrap",
            ssh_public_key=config.ssh_public_key,
            heartbeat_timeout=config.heartbeat_timeout,
            subnet_id=config.target.subnet,
            fixed_ips=config.target.fixed_ips,
            system_volume_type=config.target.system_volume_type,
            data_floating_network=config.target.data_floating_network,
        )
        self.reaper = RelayReaper(
            ledger=ledger,
            lifecycle=self.lifecycle,
            pools={"source": self.source_pool, "target": self.target_pool},
            # 对账窗口不能跟着 result_timeout 一起被调小到 0：它必须覆盖
            # 「挂载」等没有 60s 打点的步骤，否则会把在途卷当残留删掉。
            stale_seconds=max(
                float(config.result_timeout or 0.0),
                RELAY_REAPER_MIN_STALE_SECONDS,
            ),
            # 对账只回收"没有活作业认领"的残留：本进程里还在跑的作业，它的
            # 卷就算几小时不刷新 updated_at 也归它自己的线程收拾，绝不能被
            # 巡检当孤儿删掉（否则后续挂载会 404 Volume not found）。
            active_jobs=self.live_job_ids,
        )

    def live_job_ids(self) -> set[str]:
        """对账认可"活作业"的作业集合：本进程在跑的 + 调用方补充的。

        读不到补充来源时直接抛错：``RelayReaper`` 会把异常当成"判断不了"，
        本轮什么都不删（宁可不清理，也不能删掉在途卷）。
        """
        live = set(_RUNTIMES)
        if self.extra_live_jobs is not None:
            live |= {str(item) for item in (self.extra_live_jobs() or ())}
        return live

    def _token(self, job_id: str, role: str) -> str:
        return issue_token(
            self.state.secret, job_id, role, now=time.time(), ttl=self.config.token_ttl
        )

    def start(self) -> None:
        """建池并等待 agent 注册；失败时抛错由调用方决定是否降级。"""
        if self.config.node_mode == "persistent":
            if self.inventory is None or self.leases is None:
                raise ValueError("persistent 模式缺少平台级节点清单或租约存储")
            # 常驻节点由调度器按需扩容，作业启动不建机、不删机。
            # 心跳参数也不在这里覆盖：RELAY_STATE 是进程级共享的，用单次作业的
            # 表单值改它会影响所有常驻节点，而 agent 的间隔只在注册时下发一次，
            # 一旦 timeout 比 agent 的间隔还小，整池节点会被周期性判死并重建。
            # 平台级取值见 app.relay_heartbeat_settings（MIGRATION_RELAY_HEARTBEAT_*）。
            return

        # 用当前这对云的凭据，先把上一轮遗留的中间产物收掉（平台重启后尤其重要）。
        if self.config.source_cloud or self.config.target_cloud:
            cleaned = self.reaper.sweep(
                cloud_filter=(self.config.source_cloud, self.config.target_cloud)
            )
            if cleaned:
                logging.info("[MIGRATION] 启动对账清理遗留资源: %s", cleaned)
        # 心跳间隔下发给 agent（注册响应里带回），单作业场景下取最新一次配置。
        self.state.heartbeat_interval = self.config.heartbeat_interval
        self.state.heartbeat_timeout = self.config.heartbeat_timeout
        self._created_ports["source"] = self._ensure_ports(
            self.source_pool, self.config.source, self.source_pool.os_utils
        )
        self._created_ports["target"] = self._ensure_ports(
            self.target_pool, self.config.target, self.target_pool.os_utils
        )
        # 跨云迁移：两侧中转机各自绑浮动 IP，agent 用 FIP 作为对端可连地址。
        self._bind_data_floating_ips(
            self.source_pool, self.config.source, self.source_pool.os_utils
        )
        self._bind_data_floating_ips(
            self.target_pool, self.config.target, self.target_pool.os_utils
        )
        self.source_pool.provision()
        self.target_pool.provision()
        self.source_pool.wait_ready(timeout=self.config.ready_timeout)
        self.target_pool.wait_ready(timeout=self.config.ready_timeout)

    @staticmethod
    def _ensure_ports(pool: Any, pool_config: PoolConfig, os_utils: Any) -> list[str]:
        """池未显式给端口时，按配置的网络为每台中转机建一个端口。"""
        if pool.port_ids:
            return []
        if not pool_config.network:
            raise ValueError("中转机池必须指定网络，或显式提供端口")
        created: list[str] = []
        for index in range(pool_config.size):
            fixed_ip = (
                pool_config.fixed_ips[index]
                if index < len(pool_config.fixed_ips)
                else None
            )
            port = os_utils.create_relay_port(
                pool_config.network,
                subnet_id=pool_config.subnet or None,
                fixed_ip=fixed_ip,
            )
            created.append(str(port.id))
        pool.port_ids = created
        return created

    @staticmethod
    def _bind_data_floating_ips(
        pool: Any, pool_config: PoolConfig, os_utils: Any
    ) -> list[str]:
        """给池内每个端口绑一个数据面浮动 IP；失败时回收已绑定的。"""
        network = str(
            getattr(pool_config, "data_floating_network", "") or ""
        ).strip()
        if not network:
            return []
        bound: list[dict[str, str]] = []
        try:
            for port_id in list(pool.port_ids):
                floating_ip = os_utils.create_relay_floating_ip(port_id, network)
                bound.append(
                    {
                        "id": str(getattr(floating_ip, "id", "") or ""),
                        "address": str(
                            getattr(floating_ip, "floating_ip_address", "") or ""
                        ),
                        "port_id": str(port_id),
                    }
                )
        except Exception:
            for item in bound:
                try:
                    os_utils.delete_relay_floating_ip(item["id"])
                except Exception:  # noqa: BLE001 - 回收失败不覆盖原始错误
                    logging.exception(
                        "[MIGRATION] 回收浮动 IP 失败 fip=%s", item.get("id")
                    )
            raise
        pool.data_fips = bound
        pool.data_addresses = [item["address"] for item in bound]
        logging.info(
            "[MIGRATION] 中转机数据面浮动 IP 就绪 role=%s addresses=%s",
            getattr(pool, "role", ""),
            ", ".join(pool.data_addresses) or "无",
        )
        return pool.data_addresses

    def mover_factory(self, vm: Any, options: dict[str, Any]) -> RelayVolumeMover:
        if self.config.node_mode == "persistent":
            source_scheduler = self._scheduler_for("source", self.config.source.az)
            target_scheduler = self._scheduler_for("target", self.config.target.az)
            source_pool = SchedulerPoolAdapter(
                source_scheduler,
                job_id=self.job_id,
                role="source",
                tenant_key=self.config.source_cloud,
                az=self.config.source.az,
            )
            target_pool = SchedulerPoolAdapter(
                target_scheduler,
                job_id=self.job_id,
                role="target",
                tenant_key=self.config.target_cloud,
                az=self.config.target.az,
            )
        else:
            source_pool, target_pool = self.source_pool, self.target_pool
        return RelayVolumeMover(
            source_pool=source_pool,
            target_pool=target_pool,
            lifecycle=self.lifecycle,
            state=self.state,
            ledger=self.ledger,
            job_id=self.job_id,
            chunk_size=self.config.chunk_size,
            rate_limit_bytes_per_sec=self.config.rate_limit_bytes_per_sec,
            rate_schedule=self.config.rate_schedule,
            ready_timeout=self.config.ready_timeout,
            result_timeout=self.config.result_timeout,
            copy_retries=self.config.copy_retries,
            full_verify=self.config.full_verify,
            stall_timeout=self.config.stall_timeout,
            slot_wait_timeout=self.config.slot_wait_timeout,
            should_stop=self.should_stop,
            hole_mode=self.config.hole_mode,
            clock=self.clock,
            source_cloud=self.config.source_cloud,
            target_cloud=self.config.target_cloud,
            source_volume_type=self.config.source.volume_type,
            target_volume_type=self.config.target.volume_type,
        )

    def _scheduler_for(self, role: str, az: str) -> Any:
        """常驻模式下按池取调度器：容量参数来自该池的建机参数。

        调度器池满时的长等待口径（queue_timeout_seconds）与作业表单
        「等待空闲槽位」对齐（0 = 不限时），这样两种模式都听同一个字段；
        真正排队由搬运器负责，这里只保证偶发 wait=True 调用不会用旧默认值。
        """
        tenant_key = (
            self.config.source_cloud if role == "source" else self.config.target_cloud
        )
        scheduler = None
        if self.scheduler_factory is not None:
            scheduler = self.scheduler_factory(tenant_key, role, az)
        if scheduler is None:
            scheduler = self.scheduler
        if scheduler is None:
            raise ValueError("persistent 模式缺少 RelayScheduler")
        config = getattr(scheduler, "config", None)
        if config is not None:
            config.queue_timeout_seconds = float(self.config.slot_wait_timeout or 0.0)
        return scheduler

    def finish(self) -> None:
        """作业收尾：对账清理中间产物；persistent 模式只归还租约。"""
        try:
            self.reaper.reconcile_job(self.job_id)
        except Exception:  # noqa: BLE001 - 收尾失败不能阻止销毁中转机
            logging.exception("[MIGRATION] 作业 %s 对账清理失败", self.job_id)
        self.seal_ledger()
        # 已完结的台账记录不会再被对账/界面引用，定期回收防止文件无限增长。
        if self.ledger.prune(
            prunable_phases={"done", "cleaned"},
            max_age_seconds=LEDGER_RETENTION_SECONDS,
        ):
            self.ledger.save()

        if self.config.node_mode == "persistent":
            # 槽位租约由调度器在 acquire/release 上维护：
            # 作业收尾按其 job_id 统一归还，绝不删除或重建节点。
            if self.scheduler is not None:
                self.scheduler.release_job(self.job_id)
            elif self.leases is not None:
                self.leases.release_job(self.job_id)
                self.leases.save()
            return

        self.source_pool.destroy()
        self.target_pool.destroy()
        self._delete_created_ports("source", self.source_pool.os_utils)
        self._delete_created_ports("target", self.target_pool.os_utils)

    def seal_ledger(self) -> list[str]:
        """作业结束后把仍非终态的卷记录标成 failed。

        否则一条中断的拷贝会让台账一直停在 "copying"，页面永远显示"在途卷"。
        cleanup_failed 例外：它还要留给对账重试。
        """
        sealed: list[str] = []
        for record in self.ledger.all():
            if record.job_id != self.job_id:
                continue
            if record.phase in TERMINAL_PHASES or record.phase == "cleanup_failed":
                continue
            now = time.time()
            set_record_phase(record, "failed", now=now)
            record.updated_at = now
            self.ledger.upsert(record)
            sealed.append(record.key)
        if sealed:
            self.ledger.save()
        return sealed

    def _delete_created_ports(self, role: str, os_utils: Any) -> None:
        for port_id in self._created_ports.pop(role, []):
            try:
                os_utils.delete_port(port_id)
            except Exception:  # noqa: BLE001 - 端口清理失败不影响作业结果
                logging.exception("[MIGRATION] 删除中转机端口失败 port=%s", port_id)

    def snapshot(self) -> dict[str, Any]:
        """供页面轮询的池状态。"""
        return {
            "job_id": self.job_id,
            "source": [asdict(node) for node in self.source_pool.nodes],
            "target": [asdict(node) for node in self.target_pool.nodes],
            "ledger": self.ledger_summary(),
            "volumes": self.volume_progress(),
            # 排队等槽位的盘：页面显示"排第几、等了多久、为什么"，不必去翻日志。
            "slot_waits": slot_wait_snapshot(self.job_id),
            # 用服务端时钟做基准：浏览器与服务器时间不同步时，页面算出来的
            # "已等待" 才不会凭空多出几小时。
            "now": time.time(),
        }

    def volume_progress(self) -> list[dict[str, Any]]:
        """卷级进度：中转机通道不写 vm.volumes，页面靠这份数据看百分比与速率。"""
        now = self.clock()
        items: list[dict[str, Any]] = []
        for record in self.ledger.all():
            if record.job_id != self.job_id:
                continue
            copied = int(record.copied_bytes or 0)
            total = int(getattr(record, "total_bytes", 0) or 0)
            if total > 0:
                percent = round(min(100.0, copied / total * 100.0), 1)
                if record.phase == "done":
                    percent = 100.0
            else:
                percent = 0.0
            # 重试会按偏移续传、total 也可能在建记录后被修正，进度只许前进，
            # 否则页面上的进度条会莫名回退，和 RBD 路径的观感不一致。
            percent = max(percent, self._progress_percent.get(record.volume_id, 0.0))
            self._progress_percent[record.volume_id] = percent
            previous = self._progress_samples.get(record.volume_id)
            throughput: float | None = None
            last_throughput: float | None = None
            if previous is not None:
                prev_ts, prev_bytes, last_throughput = previous
                elapsed = now - prev_ts
                if elapsed >= MIN_THROUGHPUT_WINDOW and copied >= prev_bytes:
                    throughput = round(
                        (copied - prev_bytes) / elapsed / (1024 * 1024), 1
                    )
                else:
                    throughput = last_throughput
            self._progress_samples[record.volume_id] = (now, copied, throughput)
            items.append(
                {
                    "volume_id": record.volume_id,
                    "vm_id": record.vm_id,
                    "target_volume_id": record.target_volume_id,
                    "phase": record.phase,
                    "progress_label": relay_phase_label(record.phase),
                    "copied_bytes": copied,
                    "total_bytes": total,
                    "skipped_bytes": int(getattr(record, "skipped_bytes", 0) or 0),
                    "sent_bytes": max(
                        copied - int(getattr(record, "skipped_bytes", 0) or 0), 0
                    ),
                    "progress_percent": percent,
                    "throughput_mb_s": throughput,
                    # 打快照/派生卷这类阶段没有字节流动，页面靠阶段起点
                    # 显示"已等待多久"；updated_at 会被长等待里的 on_wait 每
                    # 60s 刷新（对账 GC 用），拿它当起点只会显示"≤60s"。
                    "phase_since": float(
                        getattr(record, "phase_since", 0.0)
                        or getattr(record, "updated_at", 0.0)
                        or 0.0
                    ),
                    "updated_at": float(getattr(record, "updated_at", 0.0) or 0.0),
                    # 失败保留：页面据此提示"保留到什么时候"并给释放入口。
                    "retained_until": float(
                        getattr(record, "retained_until", 0.0) or 0.0
                    ),
                    "retain_reason": str(
                        getattr(record, "retain_reason", "") or ""
                    ),
                }
            )
        return items

    def ledger_summary(self) -> dict[str, int]:
        """在途与已清理计数，页面用它证明"没有堆积"。"""
        summary = {
            "total": 0,
            "in_flight": 0,
            "done": 0,
            "cleaned": 0,
            "failed": 0,
            "retained": 0,
        }
        for record in self.ledger.all():
            if record.job_id != self.job_id:
                continue
            summary["total"] += 1
            if record.phase == "done":
                summary["done"] += 1
            elif record.phase == "cleaned":
                summary["cleaned"] += 1
            elif record.phase == "failed_retained":
                summary["retained"] += 1
            elif record.phase == "failed":
                summary["failed"] += 1
            else:
                summary["in_flight"] += 1
        return summary

    def release_retained(
        self, volume_ids: list[str] | None = None, *, reason: str = "manual"
    ) -> list[str]:
        """立即回收本作业失败保留的派生卷/快照，返回被回收的源卷 id。

        目标卷里已写入的字节保留（只卸载、不删除），因此释放后仍可重试，
        只是要重新打快照派生。
        """
        wanted = {str(item) for item in (volume_ids or []) if str(item)}
        records = [
            record
            for record in self.ledger.all()
            if record.job_id == self.job_id
            and record.phase == "failed_retained"
            and (not wanted or record.volume_id in wanted)
        ]
        if not records:
            return []
        released_keys = set(self.reaper.release(records, reason=reason))
        return [record.volume_id for record in records if record.key in released_keys]

    def sweep(self, *, now: float) -> list[str]:
        """周期巡检：标记心跳超时的中转机，并清理超时未完成的卷任务。"""
        unhealthy: list[str] = []
        for pool in (self.source_pool, self.target_pool):
            unhealthy.extend(
                pool.sweep(now=now, timeout=self.config.heartbeat_timeout)
            )
        cleaned = self.reaper.sweep(
            now=now,
            cloud_filter=(self.config.source_cloud, self.config.target_cloud),
        )
        if unhealthy:
            logging.warning("[MIGRATION] 中转机心跳超时: %s", unhealthy)
        return unhealthy + cleaned

    def rebuild_node(self, node_id: str) -> dict[str, Any] | None:
        """重建一台中转机；返回新节点信息，找不到时返回 None。"""
        for pool in (self.source_pool, self.target_pool):
            node = pool.rebuild(node_id)
            if node is not None:
                return asdict(node)
        return None


_RUNTIMES: dict[str, RelayRuntime] = {}


def register_runtime(job_id: str, runtime: RelayRuntime) -> None:
    _RUNTIMES[job_id] = runtime


def get_runtime(job_id: str) -> RelayRuntime | None:
    return _RUNTIMES.get(job_id)


def drop_runtime(job_id: str) -> None:
    _RUNTIMES.pop(job_id, None)


def sweep_all_runtimes(*, now: float | None = None) -> list[str]:
    """周期巡检入口：遍历所有活跃作业的运行时做健康检查与对账。"""
    current = time.time() if now is None else now
    results: list[str] = []
    for job_id, runtime in list(_RUNTIMES.items()):
        try:
            results.extend(runtime.sweep(now=current))
        except Exception:  # noqa: BLE001 - 单个作业巡检失败不影响其它作业
            logging.exception("[MIGRATION] 中转机巡检失败 job=%s", job_id)
    return results
