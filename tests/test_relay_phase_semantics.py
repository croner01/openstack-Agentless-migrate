"""中转机通道的 VM 级阶段语义：准备中转卷与全量传输必须分开报。

拆阶段前整段（打快照 → 派生 → 建目标空白卷 → 挂载 → 传输）都叫
「中转机·拷贝」：大盘在存储侧建盘可以几小时、数据面恒为 0 MiB/s，页面既
看不出卡在哪一步，也分不清该调哪个超时。这里锁住"准备批/传输批"两段
串行批的阶段名与顺序，避免以后又合并回去。
"""
import unittest
from unittest import mock

from migration_manager import MigrationManager
from state_machine import MigrationMode, VmStatus, VmTask


class RelayVmPhaseSemanticsTest(unittest.TestCase):
    def setUp(self):
        self.manager = MigrationManager(
            source_os=mock.MagicMock(),
            target_os=mock.MagicMock(),
            ceph_utils=mock.MagicMock(),
        )
        self.vm = VmTask(name="vm-1", target_az="az2", mode=MigrationMode.FULL)

        def fake_resolve_source(target_vm):
            target_vm.source_server_id = "srv-src"
            return mock.Mock(id="srv-src")

        self.manager._resolve_source_server = mock.Mock(
            side_effect=fake_resolve_source
        )
        self.manager.source_os.get_server_flavor_spec.return_value = {
            "name": "m1.small",
            "vcpus": 1,
            "ram": 2048,
            "disk": 40,
        }
        self.manager._resolve_flavor_id = mock.Mock(return_value="flv-1")
        self.manager._create_target_ports = mock.Mock(return_value=["port-1"])
        self.manager.source_os.get_server_volumes_with_device.return_value = [
            {
                "volume_id": "vol-s1",
                "size": 40,
                "device": "/dev/vda",
                "is_bootable": True,
                "bootable": True,
            },
        ]
        self.manager._stop_and_wait = mock.Mock()

        # 记录每一次阶段切换，验证顺序而不只是终值。
        self.phases: list[str] = []
        original_set_phase = self.manager._set_phase

        def record_set_phase(vm, status, phase):
            self.phases.append(phase)
            return original_set_phase(vm, status, phase)

        self.manager._set_phase = record_set_phase

        self.mover = mock.MagicMock()
        self.mover.prepare.return_value = mock.Mock(
            index=0,
            target_volume_id="vol-t0",
            source_volume_id="vol-s1",
            size=40,
        )
        self.mover.transfer.return_value = {
            "target_volume_id": "vol-t0",
            "source_volume_id": "vol-s1",
            "size": 40,
        }
        self.manager.target_os.create_server_from_volumes.return_value = mock.Mock(
            id="srv-tgt"
        )
        self.manager.target_os.get_volume.return_value = mock.Mock(
            status="available", bootable=True
        )
        self.manager.target_os.volume_attachments.return_value = []
        self.manager.target_os.get_port.return_value = mock.Mock(
            device_id="", binding_host_id="", network_id="net-t"
        )

    def _options(self):
        return {
            "job_id": "job-1",
            "data_channel": "relay",
            "relay_mover_factory": mock.Mock(return_value=self.mover),
            "admin_password": "pw",
        }

    def _run(self):
        self.manager._migrate_vm_inner(self.vm, self._options())

    def test_prepare_and_transfer_reported_as_separate_phases(self):
        self._run()

        self.assertIn("relay_preparing", self.phases)
        self.assertIn("relay_transferring", self.phases)
        # 先打快照/派生/建目标卷，再挂载搬数据：顺序不能反。
        self.assertLess(
            self.phases.index("relay_preparing"),
            self.phases.index("relay_transferring"),
        )
        # 合并前的笼统阶段名不再出现（除历史作业的落盘值外没人再用它）。
        self.assertNotIn("relay_copying", self.phases)

    def test_transfer_phase_starts_after_every_disk_is_prepared(self):
        """准备是"整批"的：传输阶段开始时不应该还有盘没派生完。"""
        prepared_ids: list[str] = []

        def prepare(**kwargs):
            prepared_ids.append(kwargs["volume"].source_volume_id)
            return mock.Mock(
                index=kwargs["index"],
                target_volume_id="vol-t0",
                source_volume_id=kwargs["volume"].source_volume_id,
                size=40,
            )

        def transfer(item):
            # 传输被调用时，准备批必须已经全部结束。
            self.assertEqual(prepared_ids, ["vol-s1"])
            return {
                "target_volume_id": item.target_volume_id,
                "source_volume_id": item.source_volume_id,
                "size": 40,
            }

        self.mover.prepare.side_effect = prepare
        self.mover.transfer.side_effect = transfer

        self._run()

        # 中转机路径跑完停在"校验"（建机后由调用方/上层落 SUCCESS）。
        self.assertEqual(self.vm.status, VmStatus.VERIFYING)

    def test_phase_split_does_not_change_vm_status(self):
        """细分只动 phase 文案：VmStatus 仍是 copying_volumes（不碰持久化枚举）。"""
        seen: list[tuple[str, str]] = []
        original_set_phase = self.manager._set_phase

        def record_set_phase(vm, status, phase):
            if phase in ("relay_preparing", "relay_transferring"):
                seen.append((status.value, phase))
            return original_set_phase(vm, status, phase)

        self.manager._set_phase = record_set_phase

        self._run()

        self.assertTrue(seen)
        self.assertEqual({status for status, _ in seen}, {VmStatus.COPYING_VOLUMES.value})


if __name__ == "__main__":
    unittest.main()
