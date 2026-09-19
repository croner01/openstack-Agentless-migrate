import os
import socket
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest import mock

from relay_agent import AgentClient, execute_task
from relay_ledger import Ledger
from relay_orchestrator import RelayVolumeMover
from relay_pool import RelayNode
from relay_registry import RelayState
from relay_volumes import SourceCopy


class _StatePlatform:
    """把 RelayState 适配成 agent 期望的平台接口。"""

    def __init__(self, state):
        self.state = state

    def heartbeat(self, session_id):
        self.state.heartbeat(session_id, now=time.time())
        return {"cancel": False}

    def next_task(self, session_id):
        return self.state.dispatch(session_id)

    def report_progress(self, task_id, copied_bytes, skipped_bytes=0):
        return {"cancel": False}

    def report_ready(self, task_id):
        self.state.mark_task_ready(task_id)

    def report_result(
        self, task_id, status, copied_bytes, digest="", error="", skipped_bytes=0
    ):
        self.state.record_result(
            task_id, status, copied_bytes, digest=digest, error=error
        )
        for agent in self.state.agents():
            if agent.current_task_id == task_id:
                self.state.complete_task(agent.session_id)


class _Pool:
    def __init__(self, node):
        self.node = node
        self.released = []

    def acquire(self, task_id):
        node, self.node = self.node, None
        return node

    def release(self, node_id, *, lease_id=""):
        self.released.append(node_id)


class RelayMigrationIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.src = Path(self.tmp.name) / "src.bin"
        self.dst = Path(self.tmp.name) / "dst.bin"
        self.payload = os.urandom(128 * 1024)
        self.src.write_bytes(self.payload)
        self.dst.write_bytes(b"\x00" * len(self.payload))
        self.state = RelayState(secret=b"secret")
        self.src_agent = self.state.register(
            job_id="job-1", role="source", name="relay-source-0",
            version="1.0.0", address="10.0.0.7", now=1000.0,
            data_address="127.0.0.1",
        )
        self.dst_agent = self.state.register(
            job_id="job-1", role="target", name="relay-target-0",
            version="1.0.0", address="10.0.0.8", now=1000.0,
            data_address="127.0.0.1",
        )
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.src_node = RelayNode(
            node_id=self.src_agent.agent_id, name="relay-source-0", role="source",
            az="az1", server_id="srv-s", session_id=self.src_agent.session_id,
            data_address="127.0.0.1", data_port=self.port,
        )
        self.dst_node = RelayNode(
            node_id=self.dst_agent.agent_id, name="relay-target-0", role="target",
            az="az2", server_id="srv-t", session_id=self.dst_agent.session_id,
            data_address="127.0.0.1", data_port=self.port,
        )

    def tearDown(self):
        self.tmp.cleanup()

    def test_two_agents_copy_one_volume_end_to_end(self):
        lifecycle = mock.MagicMock()
        lifecycle.create_source_copy.return_value = SourceCopy(
            snapshot_id="snap-1", derived_volume_id="vol-d1"
        )
        lifecycle.create_target_volume.return_value = "vol-t1"
        lifecycle.source_os.wait_attachment_device.return_value = str(self.src)
        lifecycle.target_os.wait_attachment_device.return_value = str(self.dst)
        ledger = Ledger.load(Path(self.tmp.name) / "ledger.json")
        platform = _StatePlatform(self.state)
        mover = RelayVolumeMover(
            source_pool=_Pool(self.src_node),
            target_pool=_Pool(self.dst_node),
            lifecycle=lifecycle,
            state=self.state,
            ledger=ledger,
            job_id="job-1",
            poll_interval=0.01,
            sleeper=time.sleep,
        )
        stop = threading.Event()

        def loop(session_id):
            client = AgentClient(platform, session_id=session_id)
            while not stop.is_set():
                task = client.next_task()
                if task is None:
                    time.sleep(0.01)
                    continue
                execute_task(task, client)

        threads = [
            threading.Thread(target=loop, args=(self.src_agent.session_id,)),
            threading.Thread(target=loop, args=(self.dst_agent.session_id,)),
        ]
        for thread in threads:
            thread.start()
        try:
            result = mover.move(
                # size 是 Cinder 的 GiB；这里用 size_bytes 给出精确字节数
                volume=mock.Mock(
                    source_volume_id="vol-s1",
                    size=1,
                    size_bytes=len(self.payload),
                ),
                vm_name="vm-1",
                index=0,
            )
        finally:
            stop.set()
            for thread in threads:
                thread.join(timeout=5)

        self.assertEqual(self.dst.read_bytes(), self.payload)
        self.assertEqual(result["target_volume_id"], "vol-t1")
        self.assertEqual(ledger.get("job-1", "vol-s1").phase, "done")
        self.assertTrue(ledger.get("job-1", "vol-s1").copied_bytes)


class TargetPortResumeTest(unittest.TestCase):
    """续跑复用目标端口：重建端口会每跑一次多留一批孤儿端口占配额。"""

    def setUp(self):
        from migration_manager import MigrationManager
        from state_machine import MigrationMode, VmTask

        self.source_os = mock.MagicMock()
        self.target_os = mock.MagicMock()
        self.manager = MigrationManager(
            source_os=self.source_os,
            target_os=self.target_os,
            ceph_utils=mock.MagicMock(),
        )
        self.vm = VmTask(name="vm-1", target_az="az2", mode=MigrationMode.FULL)
        self.vm.source_server_id = "srv-src"
        self.manager._vm_network_overrides = {
            "srv-src": [
                {
                    "source_network": "net-a",
                    "target_network": "net-t",
                    "target_subnet": "sub-t",
                }
            ]
        }
        self.source_os.get_server_addresses.return_value = {
            "net-a": [{"addr": "10.0.0.5", "version": 4, "type": "fixed"}]
        }
        self.target_os.find_network.return_value = mock.Mock(id="net-t")
        self.target_os.find_subnet.return_value = mock.Mock(
            id="sub-t", cidr="10.9.0.0/24"
        )
        self.target_os.create_port_with_fixed_ip.return_value = mock.Mock(
            id="port-new"
        )

    def test_existing_ports_are_reused(self):
        self.vm.target_network_ports = ["port-1"]
        self.target_os.get_port.return_value = mock.Mock(id="port-1")

        ports = self.manager._create_target_ports(self.vm)

        self.assertEqual(ports, ["port-1"])
        self.target_os.create_port_with_fixed_ip.assert_not_called()

    def test_deleted_port_is_recreated(self):
        """上一轮的端口被删掉时必须重建，否则建机会以"端口不存在"失败。"""
        self.vm.target_network_ports = ["port-gone"]
        self.target_os.get_port.side_effect = RuntimeError("404 Not Found")

        ports = self.manager._create_target_ports(self.vm)

        self.assertEqual(ports, ["port-new"])
        self.target_os.create_port_with_fixed_ip.assert_called_once()
        self.assertEqual(self.vm.target_network_ports, ["port-gone", "port-new"])

    def test_fresh_vm_creates_ports_without_lookup(self):
        ports = self.manager._create_target_ports(self.vm)

        self.assertEqual(ports, ["port-new"])
        self.target_os.get_port.assert_not_called()


class RelayPathBranchTest(unittest.TestCase):
    def setUp(self):
        from migration_manager import MigrationManager
        from state_machine import MigrationMode, VmTask

        self.VmTask = VmTask
        self.manager = MigrationManager(
            source_os=mock.MagicMock(),
            target_os=mock.MagicMock(),
            ceph_utils=mock.MagicMock(),
        )
        self.vm = VmTask(name="vm-1", target_az="az2", mode=MigrationMode.FULL)
        # 真实实现会回填 vm.source_server_id，Mock 也要模拟，否则覆盖键会退化成 vm_name。
        def fake_resolve_source(target_vm):
            target_vm.source_server_id = "srv-src"
            return mock.Mock(id="srv-src")

        self.manager._resolve_source_server = mock.Mock(
            side_effect=fake_resolve_source
        )
        self.manager.source_os.get_server_flavor_spec.return_value = {
            "name": "m1.small", "vcpus": 1, "ram": 2048, "disk": 40,
        }
        self.manager._resolve_flavor_id = mock.Mock(return_value="flv-1")
        self.manager._create_target_ports = mock.Mock(return_value=["port-1"])
        self.manager.source_os.get_server_volumes_with_device.return_value = [
            {
                "volume_id": "vol-s1", "size": 40, "device": "/dev/vda",
                "is_bootable": True, "bootable": True,
            },
            {
                "volume_id": "vol-s2", "size": 20, "device": "/dev/vdb",
                "is_bootable": False, "bootable": False,
            },
        ]
        self.manager._stop_and_wait = mock.Mock()
        self.mover = mock.MagicMock()
        # 单卷流程已拆成「准备（打快照/派生）→ 传输」，管理器的编排按这两步断言。
        self.mover.prepare.side_effect = [
            mock.Mock(index=0, target_volume_id="vol-t0"),
            mock.Mock(index=1, target_volume_id="vol-t1"),
        ]
        self.mover.transfer.side_effect = [
            {"target_volume_id": "vol-t0", "size": 40, "source_volume_id": "vol-s1"},
            {"target_volume_id": "vol-t1", "size": 20, "source_volume_id": "vol-s2"},
        ]
        self.mover_factory = mock.Mock(return_value=self.mover)
        self.manager.target_os.create_server_from_volumes.return_value = mock.Mock(
            id="srv-tgt"
        )

    def test_relay_path_moves_every_volume_and_boots_target(self):
        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
                "admin_password": "pw",
            },
        )

        self.assertEqual(self.mover.prepare.call_count, 2)
        self.assertEqual(self.mover.transfer.call_count, 2)
        first_call = self.mover.prepare.call_args_list[0].kwargs
        self.assertEqual(first_call["index"], 0)
        self.assertEqual(first_call["volume"].source_volume_id, "vol-s1")
        second_call = self.mover.prepare.call_args_list[1].kwargs
        self.assertEqual(second_call["volume"].source_volume_id, "vol-s2")
        kwargs = self.manager.target_os.create_server_from_volumes.call_args.kwargs
        self.assertEqual(kwargs["boot_volume_id"], "vol-t0")
        self.assertEqual(kwargs["data_volume_ids"], ["vol-t1"])
        # 云侧 create 后会自动开机；平台只等状态，不再插队调用 os-start。
        self.manager.target_os.wait_server_booted.assert_called_once_with("srv-tgt")
        self.manager.target_os.start_server.assert_not_called()
        self.assertEqual(self.vm.target_server_id, "srv-tgt")

    def test_resume_reuses_completed_disk_and_pending_target_volume(self):
        """续跑：已成功的盘直接沿用，失败的盘带着目标卷重做（续传靠台账偏移）。"""
        self.vm.relay_disks = [
            {
                "volume_id": "vol-s1", "size": 40, "role": "boot",
                "status": "success", "target_volume_id": "vol-t0", "error": "",
            },
            {
                "volume_id": "vol-s2", "size": 20, "role": "data",
                "status": "failed", "target_volume_id": "vol-t1",
                "error": "挂载失败", "retained_until": 0.0, "retain_reason": "",
            },
        ]
        self.mover.target_volume_reusable.return_value = True
        self.mover.prepare.side_effect = None
        self.mover.prepare.return_value = mock.Mock(index=1, target_volume_id="vol-t1")
        self.mover.transfer.side_effect = None
        self.mover.transfer.return_value = {
            "target_volume_id": "vol-t1", "size": 20, "source_volume_id": "vol-s2",
        }

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
            },
        )

        # 已完成的系统盘不再重新打快照派生，只补做失败的那块。
        self.assertEqual(self.mover.prepare.call_count, 1)
        prepare_kwargs = self.mover.prepare.call_args.kwargs
        self.assertEqual(prepare_kwargs["index"], 1)
        self.assertEqual(prepare_kwargs["reuse_target_volume_id"], "vol-t1")
        self.assertEqual(self.mover.transfer.call_count, 1)
        kwargs = self.manager.target_os.create_server_from_volumes.call_args.kwargs
        self.assertEqual(kwargs["boot_volume_id"], "vol-t0")
        self.assertEqual(kwargs["data_volume_ids"], ["vol-t1"])
        self.assertEqual(
            [disk["status"] for disk in self.vm.relay_disks], ["success", "success"]
        )

    def test_resume_redoes_disk_when_carried_target_volume_is_gone(self):
        """沿用前必须校验目标卷还在：云上被删了就要重做，不能建出一台缺盘机器。"""
        self.vm.relay_disks = [
            {
                "volume_id": "vol-s1", "size": 40, "role": "boot",
                "status": "success", "target_volume_id": "vol-t0", "error": "",
            },
            {
                "volume_id": "vol-s2", "size": 20, "role": "data",
                "status": "success", "target_volume_id": "vol-t1", "error": "",
            },
        ]
        self.mover.target_volume_reusable.return_value = False

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
            },
        )

        self.assertEqual(self.mover.prepare.call_count, 2)
        self.assertEqual(
            [call.kwargs["reuse_target_volume_id"] for call in self.mover.prepare.call_args_list],
            ["vol-t0", "vol-t1"],
        )

    def test_fresh_run_does_not_reuse_anything(self):
        """全新作业（没有上次结果）不能凭空空复用目标卷。"""
        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
            },
        )

        self.assertEqual(
            [call.kwargs["reuse_target_volume_id"] for call in self.mover.prepare.call_args_list],
            ["", ""],
        )

    def test_relay_path_stops_source_before_copying(self):
        order = []
        self.manager._stop_and_wait = mock.Mock(
            side_effect=lambda *args, **kwargs: order.append("stop")
        )
        self.mover.prepare.side_effect = lambda **kwargs: (
            order.append("prepare"),
            mock.Mock(),
        )[1]
        self.mover.transfer.side_effect = lambda item: (
            order.append("transfer"),
            {"target_volume_id": "vol-t0", "size": 40},
        )[1]

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
            },
        )

        self.assertEqual(order[0], "stop")
        self.assertIn("prepare", order)
        self.assertIn("transfer", order)

    def test_relay_path_records_per_disk_results(self):
        """逐块盘的结果要落在 VM 上：运行时会回收，只剩台账就没法看了。"""
        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
            },
        )

        disks = self.vm.relay_disks
        self.assertEqual(len(disks), 2)
        self.assertEqual(
            [(d["volume_id"], d["role"], d["status"], d["size"]) for d in disks],
            [("vol-s1", "boot", "success", 40), ("vol-s2", "data", "success", 20)],
        )
        self.assertEqual([d["target_volume_id"] for d in disks], ["vol-t0", "vol-t1"])
        self.assertEqual([d["error"] for d in disks], ["", ""])

    def test_relay_path_marks_failed_and_pending_disks(self):
        """失败那块带错误，成功那块保持成功；没人点重试时按等待超时收尾。"""
        self.mover.transfer.side_effect = [
            {"target_volume_id": "vol-t0", "size": 40, "source_volume_id": "vol-s1"},
            RuntimeError("目标存储写超时"),
        ]

        with self.assertRaises(RuntimeError):
            self.manager._migrate_vm_inner(
                self.vm,
                {
                    "job_id": "job-1",
                    "data_channel": "relay",
                    "relay_mover_factory": self.mover_factory,
                    "relay_disk_retry_wait_seconds": 0.05,
                },
            )

        statuses = [disk["status"] for disk in self.vm.relay_disks]
        self.assertEqual(statuses, ["success", "failed"])
        self.assertIn("目标存储写超时", self.vm.relay_disks[1]["error"])
        self.assertEqual(self.vm.relay_disks[0]["error"], "")

    def test_relay_path_marks_every_disk_failed_when_prepare_fails(self):
        """准备阶段全挂（快照/派生失败）时，所有盘都要有结论。"""
        self.mover.prepare.side_effect = RuntimeError("快照创建超时")

        with self.assertRaises(RuntimeError):
            self.manager._migrate_vm_inner(
                self.vm,
                {
                    "job_id": "job-1",
                    "data_channel": "relay",
                    "relay_mover_factory": self.mover_factory,
                    "relay_disk_retry_wait_seconds": 0.05,
                },
            )

        self.assertEqual(
            [disk["status"] for disk in self.vm.relay_disks], ["failed", "failed"]
        )

    def test_relay_path_keeps_successful_disks_when_target_creation_fails(self):
        """盘都拷完了才失败，说明问题在建目标机，不能把已完成的盘算成失败。"""
        self.manager.target_os.create_server_from_volumes.side_effect = RuntimeError(
            "quota exceeded"
        )

        with self.assertRaises(RuntimeError):
            self.manager._migrate_vm_inner(
                self.vm,
                {
                    "job_id": "job-1",
                    "data_channel": "relay",
                    "relay_mover_factory": self.mover_factory,
                },
            )

        self.assertEqual(
            [disk["status"] for disk in self.vm.relay_disks], ["success", "success"]
        )

    def test_relay_path_finishes_every_prepare_before_transferring(self):
        """先把所有盘准备好再开始传数据：传输要占中转机槽位，早占只会白等。"""
        events = []
        self.mover.prepare.side_effect = lambda **kwargs: (
            events.append(("prepare", kwargs["index"])),
            mock.Mock(),
        )[1]
        self.mover.transfer.side_effect = lambda item: (
            events.append(("transfer",)),
            {"target_volume_id": "vol-t0", "size": 40},
        )[1]

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
                "volume_concurrency": 2,
            },
        )

        kinds = [event[0] for event in events]
        self.assertEqual(kinds, ["prepare", "prepare", "transfer", "transfer"])
        self.assertEqual(sorted(e[1] for e in events if e[0] == "prepare"), [0, 1])

    def test_relay_path_prepares_volumes_concurrently(self):
        """打快照/派生卷这一段按「单台卷拷贝并发」并行，等待时间不再线性叠加。"""
        lock = threading.Lock()
        inflight: list[int] = []
        peak = [0]

        def fake_prepare(**kwargs):
            with lock:
                inflight.append(kwargs["index"])
                peak[0] = max(peak[0], len(inflight))
            barrier.wait(timeout=5)     # 两块盘必须同时在准备，否则超时失败
            with lock:
                inflight.remove(kwargs["index"])
            return mock.Mock()

        barrier = threading.Barrier(2)
        self.mover.prepare.side_effect = fake_prepare

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
                "volume_concurrency": 2,
            },
        )

        self.assertEqual(peak[0], 2)
        self.assertEqual(self.mover.transfer.call_count, 2)

    def test_relay_path_prepare_stays_serial_by_default(self):
        lock = threading.Lock()
        inflight: list[int] = []
        peak = [0]

        def fake_prepare(**kwargs):
            with lock:
                inflight.append(kwargs["index"])
                peak[0] = max(peak[0], len(inflight))
            time.sleep(0.05)
            with lock:
                inflight.remove(kwargs["index"])
            return mock.Mock()

        self.mover.prepare.side_effect = fake_prepare

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
            },
        )

        self.assertEqual(peak[0], 1)

    def test_relay_path_keeps_healthy_disks_when_one_fails(self):
        """一块盘准备失败不再拖垮整台 VM：健康的盘照常传完，失败盘等人工重试。"""
        self.mover.prepare.side_effect = [
            mock.Mock(index=0, target_volume_id="vol-t0"),
            RuntimeError("快照超时"),
        ]

        with self.assertRaises(RuntimeError):
            self.manager._migrate_vm_inner(
                self.vm,
                {
                    "job_id": "job-1",
                    "data_channel": "relay",
                    "relay_mover_factory": self.mover_factory,
                    "volume_concurrency": 1,
                    # 不注入人工重试：给一个很短的上限，等待超时后按失败结束。
                    "relay_disk_retry_wait_seconds": 0.05,
                },
            )

        # 健康的盘先传完了；失败盘一直没等到重试指令。
        self.assertEqual(self.mover.transfer.call_count, 1)
        statuses = [disk["status"] for disk in self.vm.relay_disks]
        self.assertEqual(statuses, ["success", "failed"])
        # 目标机不能带着缺盘建起来。
        self.manager.target_os.create_server_from_volumes.assert_not_called()

    def test_relay_path_retries_failed_disk_and_finishes(self):
        """人工点重试后：失败盘沿用已有目标卷重建派生卷并续传，最后正常建机。"""
        self.mover.prepare.side_effect = [
            mock.Mock(index=0, target_volume_id="vol-t0"),
            mock.Mock(index=1, target_volume_id="vol-t1"),
            # 重试只会准备失败的那块盘，并沿用已建好的目标卷。
            mock.Mock(index=1, target_volume_id="vol-t1"),
        ]
        self.mover.transfer.side_effect = [
            {"target_volume_id": "vol-t0", "size": 40, "source_volume_id": "vol-s1"},
            # 数据盘挂载时目标卷被删（正是 205 上遇到过的 404）。
            RuntimeError("404 Volume vol-t1 could not be found"),
            {"target_volume_id": "vol-t1", "size": 20, "source_volume_id": "vol-s2"},
        ]
        # 空列表 = 用户点了"重试全部失败盘"。
        self.manager._disk_retry_take = lambda: []

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
                "volume_concurrency": 1,
            },
        )

        self.assertEqual(self.mover.prepare.call_count, 3)
        retry_call = self.mover.prepare.call_args_list[2].kwargs
        self.assertEqual(retry_call["index"], 1)
        self.assertEqual(retry_call["reuse_target_volume_id"], "vol-t1")
        self.assertEqual(self.mover.transfer.call_count, 3)
        # 第一次传输失败时盘要落"失败"，重试成功后回到"成功"。
        self.assertEqual(
            [disk["status"] for disk in self.vm.relay_disks], ["success", "success"]
        )
        self.assertEqual(self.vm.relay_disks[1]["error"], "")
        kwargs = self.manager.target_os.create_server_from_volumes.call_args.kwargs
        self.assertEqual(kwargs["boot_volume_id"], "vol-t0")
        self.assertEqual(kwargs["data_volume_ids"], ["vol-t1"])

    def test_relay_path_waits_instead_of_starting_immediately(self):
        """create 返回后实例可能还不可见，立刻 os-start 会拿到 404 并把建机判失败。"""
        self.manager.target_os.wait_server_booted = mock.Mock(
            return_value=mock.Mock(id="srv-tgt", status="ACTIVE")
        )

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
            },
        )

        self.manager.target_os.wait_server_booted.assert_called_once_with("srv-tgt")
        self.manager.target_os.start_server.assert_not_called()

    def test_relay_path_marks_boot_volume_bootable_before_booting(self):
        """空白启动盘在 Cinder 里 bootable=false，不置位会被 Nova 直接拒。"""
        order = []
        self.mover.lifecycle.mark_bootable.side_effect = (
            lambda **kwargs: order.append(("bootable", kwargs["volume_id"]))
        )
        self.manager.target_os.create_server_from_volumes.side_effect = (
            lambda **kwargs: (
                order.append(("create", kwargs["boot_volume_id"])),
                mock.Mock(id="srv-tgt"),
            )[1]
        )

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
            },
        )

        self.assertEqual(order, [("bootable", "vol-t0"), ("create", "vol-t0")])

    def test_relay_path_passes_per_volume_type_override(self):
        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
                "volume_overrides": {
                    "srv-src": {
                        "vol-s1": {"source": "src-ssd", "target": "boot-ssd"},
                        "vol-s2": {"target": "data-hdd"},
                    }
                },
            },
        )

        first = self.mover.prepare.call_args_list[0].kwargs
        second = self.mover.prepare.call_args_list[1].kwargs
        self.assertEqual(first["source_volume_type"], "src-ssd")
        self.assertEqual(first["target_volume_type"], "boot-ssd")
        self.assertIsNone(second["source_volume_type"])
        self.assertEqual(second["target_volume_type"], "data-hdd")

    def test_relay_path_accepts_legacy_string_override(self):
        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
                "volume_overrides": {"srv-src": {"vol-s1": "boot-ssd"}},
            },
        )

        first = self.mover.prepare.call_args_list[0].kwargs
        self.assertEqual(first["target_volume_type"], "boot-ssd")

    def test_relay_path_omits_override_when_not_configured(self):
        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
            },
        )

        first = self.mover.prepare.call_args_list[0].kwargs
        self.assertIsNone(first["target_volume_type"])

    def test_relay_path_requires_mover_factory(self):
        with self.assertRaises(RuntimeError):
            self.manager._migrate_vm_inner(
                self.vm, {"job_id": "job-1", "data_channel": "relay"}
            )

    def test_rbd_channel_does_not_enter_relay_branch(self):
        self.manager.source_os.get_server_volumes_with_device.side_effect = (
            RuntimeError("沿 RBD 路径继续执行")
        )
        relay_branch = mock.Mock()

        with mock.patch.object(
            self.manager, "_migrate_vm_via_relay", relay_branch
        ):
            with self.assertRaises(RuntimeError):
                self.manager._migrate_vm_inner(
                    self.vm, {"job_id": "job-1", "data_channel": "rbd"}
                )

        relay_branch.assert_not_called()

    def test_relay_path_loads_network_overrides_before_ports(self):
        """页面上的网络映射必须在建端口前装载，否则会被误判为未配置。"""
        from migration_manager import MigrationManager

        # setUp 把 _create_target_ports 换成了 Mock，这里恢复真实实现。
        self.manager._create_target_ports = types.MethodType(
            MigrationManager._create_target_ports, self.manager
        )
        # 真实实现会回填 vm.source_server_id，Mock 也要模拟这一步。
        def fake_resolve(target_vm):
            target_vm.source_server_id = "srv-src"
            return mock.Mock(id="srv-src")

        self.manager._resolve_source_server = mock.Mock(side_effect=fake_resolve)
        self.manager.source_os.get_server_addresses.return_value = {
            "share_net": [{"addr": "192.168.111.67", "version": 4, "type": "fixed"}]
        }
        self.manager.target_os.find_network.return_value = mock.Mock(id="net-t")
        self.manager.target_os.find_subnet.return_value = mock.Mock(
            id="sub-t", cidr="10.1.0.0/24"
        )
        self.manager.target_os.create_port_with_fixed_ip.return_value = mock.Mock(
            id="port-new"
        )
        self.manager.source_os.get_server_volumes_with_device.return_value = [
            {
                "volume_id": "vol-s1",
                "size": 40,
                "device": "/dev/vda",
                "is_bootable": True,
                "bootable": True,
            }
        ]

        self.manager._migrate_vm_inner(
            self.vm,
            {
                "job_id": "job-1",
                "data_channel": "relay",
                "relay_mover_factory": self.mover_factory,
                "vm_network_overrides": {
                    "srv-src": [
                        {
                            "source_network": "share_net",
                            "source_ip": "192.168.111.67",
                            "target_network": "net-t",
                            "target_subnet": "sub-t",
                        }
                    ]
                },
            },
        )

        self.manager.target_os.create_port_with_fixed_ip.assert_called_once()


class RelayTransferConcurrencyTest(unittest.TestCase):
    """传输段（挂载+拷贝）也要按卷并发，且单盘失败不拖垮其余盘。"""

    def setUp(self):
        from migration_manager import MigrationManager
        from state_machine import MigrationMode, VmTask

        self.manager = MigrationManager(
            source_os=mock.MagicMock(),
            target_os=mock.MagicMock(),
            ceph_utils=mock.MagicMock(),
        )
        self.vm = VmTask(name="vm-1", target_az="az2", mode=MigrationMode.FULL)
        self.manager._resolve_source_server = mock.Mock(
            side_effect=lambda target_vm: mock.Mock(id="srv-src")
        )
        self.manager.source_os.get_server_flavor_spec.return_value = {"name": "m1.small"}
        self.manager._resolve_flavor_id = mock.Mock(return_value="flv-1")
        self.manager._create_target_ports = mock.Mock(return_value=["port-1"])
        self.manager.source_os.get_server_volumes_with_device.return_value = [
            {
                "volume_id": f"vol-s{i}",
                "size": 10,
                "device": f"/dev/vd{chr(97 + i)}",
                "is_bootable": i == 0,
                "bootable": i == 0,
            }
            for i in range(4)
        ]
        self.manager._stop_and_wait = mock.Mock()
        self.mover = mock.MagicMock()
        self.mover.prepare.side_effect = lambda **kwargs: mock.Mock(
            index=kwargs["index"], target_volume_id=f"vol-t{kwargs['index']}"
        )
        self.mover_factory = mock.Mock(return_value=self.mover)

    def _run(self, **extra):
        options = {
            "job_id": "job-1",
            "data_channel": "relay",
            "relay_mover_factory": self.mover_factory,
        }
        options.update(extra)
        self.manager._migrate_vm_inner(self.vm, options)

    def test_transfer_runs_concurrently_when_configured(self):
        lock = threading.Lock()
        inflight: list[int] = []
        peak = [0]

        def fake_transfer(item):
            index = int(item.index)
            with lock:
                inflight.append(index)
                peak[0] = max(peak[0], len(inflight))
            time.sleep(0.05)
            with lock:
                inflight.remove(index)
            return {"target_volume_id": item.target_volume_id, "size": 10}

        self.mover.transfer.side_effect = fake_transfer

        self._run(relay_transfer_concurrency=3)

        self.assertEqual(peak[0], 3)
        self.assertEqual(self.mover.transfer.call_count, 4)

    def test_transfer_stays_serial_by_default(self):
        lock = threading.Lock()
        inflight: list[int] = []
        peak = [0]

        def fake_transfer(item):
            index = int(item.index)
            with lock:
                inflight.append(index)
                peak[0] = max(peak[0], len(inflight))
            time.sleep(0.05)
            with lock:
                inflight.remove(index)
            return {"target_volume_id": item.target_volume_id, "size": 10}

        self.mover.transfer.side_effect = fake_transfer

        self._run()

        self.assertEqual(peak[0], 1)

    def test_one_disk_failure_lets_others_finish(self):
        """一块盘挂载失败时，其余盘照常传完；重试一次后整机继续建目标机。"""
        fail_index = 2
        attempts: dict[int, int] = {}

        def fake_transfer(item):
            index = int(item.index)
            attempts[index] = attempts.get(index, 0) + 1
            if index == fail_index and attempts[index] == 1:
                raise RuntimeError("404 Volume vol-t2 could not be found")
            return {"target_volume_id": item.target_volume_id, "size": 10}

        self.mover.transfer.side_effect = fake_transfer
        # 只点一次「全部重试」：取过一次就没有新请求了。
        pending = [[]]

        def take():
            return pending.pop(0) if pending else None

        self.manager._disk_retry_take = take

        self._run(relay_transfer_concurrency=2)

        statuses = [disk["status"] for disk in self.vm.relay_disks]
        self.assertEqual(statuses, ["success", "success", "success", "success"])
        # 重试时沿用已有的目标卷，而不是再建一块。
        reuse = self.mover.prepare.call_args_list[-1].kwargs
        self.assertEqual(reuse["index"], fail_index)
        self.assertEqual(reuse["reuse_target_volume_id"], "vol-t2")

    def test_selective_retry_keeps_other_failed_disks_retryable(self):
        """只勾选部分失败盘重试时，没勾到的盘要继续可点、可重试。

        回归：原来每轮把等待集合换成"本轮准备结果"，所以只重试一块盘成功后，
        循环就以为没有失败盘了 → 直接走到"仍有云盘未完成"，整台 VM 判死，
        其余失败盘的重试按钮也一起消失。
        """
        failing = {2, 3}
        attempts: dict[int, int] = {}
        order: list[int] = []

        def fake_transfer(item):
            index = int(item.index)
            order.append(index)
            attempts[index] = attempts.get(index, 0) + 1
            if index in failing and attempts[index] == 1:
                raise RuntimeError(f"404 Volume vol-t{index} could not be found")
            return {"target_volume_id": item.target_volume_id, "size": 10}

        self.mover.transfer.side_effect = fake_transfer
        # 先只重试盘 3，再只重试盘 2：勾选顺序与失败顺序相反也必须各自生效。
        pending = [["vol-s3"], ["vol-s2"]]

        def take():
            return pending.pop(0) if pending else None

        self.manager._disk_retry_take = take

        self._run(relay_transfer_concurrency=2, relay_disk_retry_wait_seconds=30)

        statuses = [disk["status"] for disk in self.vm.relay_disks]
        self.assertEqual(statuses, ["success"] * 4)
        # 重试只重做被勾选的那块盘，且严格按 volume_id 对应。
        retry_indexes = [
            call.kwargs["index"] for call in self.mover.prepare.call_args_list[4:]
        ]
        self.assertEqual(retry_indexes, [3, 2])
        self.assertEqual(sorted(order), [0, 1, 2, 2, 3, 3])
        self.assertEqual(self.vm.relay_disks[2]["error"], "")
        self.assertEqual(self.vm.relay_disks[3]["error"], "")
        self.manager.target_os.create_server_from_volumes.assert_called_once()

    def test_retry_request_for_unknown_disk_does_not_retry_others(self):
        """请求里的 volume_id 对不上失败盘时，宁可继续等，也不能拿别的盘顶替。"""
        failing = {2, 3}
        attempts: dict[int, int] = {}

        def fake_transfer(item):
            index = int(item.index)
            attempts[index] = attempts.get(index, 0) + 1
            if index in failing and attempts[index] == 1:
                raise RuntimeError("挂载失败")
            return {"target_volume_id": item.target_volume_id, "size": 10}

        self.mover.transfer.side_effect = fake_transfer
        self.manager._disk_retry_take = lambda: ["vol-does-not-exist"]

        with self.assertRaises(RuntimeError):
            self._run(relay_disk_retry_wait_seconds=0.05)

        # 没有发生任何重试准备（只做了最初 4 块盘的准备）。
        self.assertEqual(self.mover.prepare.call_count, 4)
        self.assertEqual(
            [disk["status"] for disk in self.vm.relay_disks],
            ["success", "success", "failed", "failed"],
        )
        self.manager.target_os.create_server_from_volumes.assert_not_called()

    def test_retry_failure_returns_to_waiting_instead_of_failing_vm(self):
        """重试又失败时回到等待队列（还能再点），而不是立刻判死整台 VM。"""
        attempts: dict[int, int] = {}

        def fake_transfer(item):
            index = int(item.index)
            attempts[index] = attempts.get(index, 0) + 1
            if index == 3 and attempts[index] <= 2:
                raise RuntimeError("挂载超时")
            return {"target_volume_id": item.target_volume_id, "size": 10}

        self.mover.transfer.side_effect = fake_transfer
        pending = [["vol-s3"], ["vol-s3"]]

        def take():
            return pending.pop(0) if pending else None

        self.manager._disk_retry_take = take

        self._run(relay_disk_retry_wait_seconds=30)

        self.assertEqual(
            [disk["status"] for disk in self.vm.relay_disks], ["success"] * 4
        )
        # 同一块盘被点了两次，就重试两次；每次都要重新准备并回到等待态。
        retry_indexes = [
            call.kwargs["index"] for call in self.mover.prepare.call_args_list[4:]
        ]
        self.assertEqual(retry_indexes, [3, 3])
        self.assertEqual(self.mover.transfer.call_count, 6)
        self.manager.target_os.create_server_from_volumes.assert_called_once()

    def test_transfer_workers_falls_back_to_volume_concurrency(self):
        self.assertEqual(
            self.manager._relay_transfer_workers({"volume_concurrency": 4}), 4
        )
        self.assertEqual(
            self.manager._relay_transfer_workers(
                {"volume_concurrency": 4, "relay_transfer_concurrency": 2}
            ),
            2,
        )
        self.assertEqual(self.manager._relay_transfer_workers({}), 1)
        self.assertEqual(
            self.manager._relay_transfer_workers({"relay_transfer_concurrency": 99}), 8
        )

    def test_transfer_workers_clamped_to_explicit_relay_ports(self):
        """显式端口列表比并发少时收敛并发，避免多出来的盘拿不到网络。"""
        self.assertEqual(
            self.manager._relay_transfer_workers(
                {
                    "relay_transfer_concurrency": 6,
                    "relay_source_ports": ["p1", "p2"],
                    "relay_target_ports": ["q1", "q2"],
                }
            ),
            2,
        )
        # 端口足够时不收敛。
        self.assertEqual(
            self.manager._relay_transfer_workers(
                {
                    "relay_transfer_concurrency": 2,
                    "relay_source_ports": "p1,p2,p3",
                    "relay_target_ports": "q1,q2,q3",
                }
            ),
            2,
        )
