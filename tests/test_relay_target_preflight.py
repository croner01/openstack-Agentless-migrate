"""中转机建目标机前的 preflight：残留挂载自动清理、端口占用提前报错。

这两类问题都在"盘都拷完"之后才暴露，Nova 只会把实例打成 ERROR（
``状态异常: ERROR``），排查成本极高；preflight 把它们变成自动恢复或
可操作报错。
"""
import unittest
from unittest import mock

from migration_manager import MigrationManager
from state_machine import MigrationMode, VmTask


def _volume(status: str = "available", bootable: bool = True):
    return mock.Mock(status=status, bootable=bootable, size=40)


class RelayTargetPreflightTest(unittest.TestCase):
    def setUp(self):
        self.target_os = mock.MagicMock()
        self.manager = MigrationManager(
            source_os=mock.MagicMock(),
            target_os=self.target_os,
            ceph_utils=mock.MagicMock(),
        )
        self.vm = VmTask(name="vm-1", target_az="az2", mode=MigrationMode.FULL)
        self.vm.target_network_ports = ["port-1"]
        self.vm.created_resources = ["port:port-1"]
        self.target_os.get_volume.return_value = _volume()
        self.target_os.volume_attachments.return_value = []
        self.target_os.get_port.return_value = mock.Mock(
            device_id="",
            binding_host_id="",
            network_id="net-t",
            fixed_ips=[],
        )

    def test_clean_volume_and_port_pass_untouched(self):
        self.manager._prepare_target_resources(
            self.vm, ["vol-t0", "vol-t1"], ["port-1"]
        )

        self.target_os.detach_volume.assert_not_called()
        self.target_os.delete_port.assert_not_called()
        self.target_os.wait_volume_status.assert_not_called()

    def test_volume_still_attached_to_live_relay_is_detached_then_awaited(self):
        self.target_os.volume_attachments.return_value = [
            {"server_id": "srv-relay", "attachment_id": "att-1", "device": "/dev/vdb"}
        ]
        self.target_os.server_exists.return_value = True
        self.target_os.get_volume.side_effect = [_volume("in-use"), _volume()]

        self.manager._prepare_target_resources(self.vm, ["vol-t1"], ["port-1"])

        self.target_os.detach_volume.assert_called_once_with(
            server_id="srv-relay", volume_id="vol-t1"
        )
        self.target_os.wait_volume_status.assert_called_once()
        self.assertEqual(self.target_os.wait_volume_status.call_args.args, ("vol-t1",))
        self.assertEqual(
            self.target_os.wait_volume_status.call_args.kwargs["target"], "available"
        )

    def test_attachment_of_deleted_instance_is_cleaned_via_cinder(self):
        """持有实例已经没了：Nova 侧没有卸载入口，只能清 Cinder attachment。"""
        self.target_os.volume_attachments.return_value = [
            {"server_id": "srv-gone", "attachment_id": "att-9", "device": "/dev/vdb"}
        ]
        self.target_os.server_exists.return_value = False
        self.target_os.get_volume.side_effect = [_volume("in-use"), _volume()]

        self.manager._prepare_target_resources(self.vm, ["vol-t1"], ["port-1"])

        self.target_os.delete_volume_attachment_record.assert_called_once_with("att-9")
        self.target_os.detach_volume.assert_not_called()

    def test_volume_stuck_in_use_raises_actionable_error(self):
        self.target_os.volume_attachments.return_value = [
            {"server_id": "srv-relay", "attachment_id": "att-1", "device": ""}
        ]
        self.target_os.server_exists.return_value = True
        self.target_os.get_volume.return_value = _volume("in-use")

        with self.assertRaises(RuntimeError) as ctx:
            self.manager._prepare_target_resources(self.vm, ["vol-t1"], ["port-1"])

        message = str(ctx.exception)
        self.assertIn("vol-t1", message)
        self.assertIn("in-use", message)
        self.assertIn("无法建机", message)
        self.assertIn("不需要重新拷贝", message)

    def test_volume_in_error_state_is_reported(self):
        self.target_os.get_volume.return_value = _volume("error")

        with self.assertRaises(RuntimeError) as ctx:
            self.manager._prepare_target_resources(self.vm, ["vol-t1"], ["port-1"])

        self.assertIn("error", str(ctx.exception))

    def test_missing_volume_points_at_recreating_it(self):
        self.target_os.get_volume.side_effect = RuntimeError("404 Volume not found")

        with self.assertRaises(RuntimeError) as ctx:
            self.manager._prepare_target_resources(self.vm, ["vol-t1"], ["port-1"])

        self.assertIn("查询失败", str(ctx.exception))
        self.assertIn("重新创建目标卷", str(ctx.exception))

    def test_boot_volume_bootable_is_restored_before_create(self):
        self.target_os.get_volume.return_value = _volume(bootable=False)

        self.manager._prepare_target_resources(self.vm, ["vol-t0", "vol-t1"], [])

        self.target_os.set_volume_bootable.assert_called_once_with("vol-t0", True)

    def test_data_volume_bootable_is_left_alone(self):
        volumes = {"vol-t0": _volume(), "vol-t1": _volume(bootable=False)}
        self.target_os.get_volume.side_effect = lambda volume_id: volumes[volume_id]

        self.manager._prepare_target_resources(self.vm, ["vol-t0", "vol-t1"], [])

        self.target_os.set_volume_bootable.assert_not_called()

    def test_port_bound_to_live_instance_raises_actionable_error(self):
        self.target_os.get_port.return_value = mock.Mock(
            device_id="srv-old", binding_host_id="node-1", network_id="net-t"
        )
        self.target_os.server_exists.return_value = True

        with self.assertRaises(RuntimeError) as ctx:
            self.manager._prepare_target_resources(self.vm, ["vol-t1"], ["port-1"])

        message = str(ctx.exception)
        self.assertIn("port-1", message)
        self.assertIn("srv-old", message)
        self.assertIn("openstack server delete srv-old", message)

    def test_port_bound_to_deleted_instance_is_recreated_with_same_ip(self):
        self.target_os.get_port.return_value = mock.Mock(
            device_id="srv-gone",
            binding_host_id="node-1",
            network_id="net-t",
            fixed_ips=[{"ip_address": "10.9.0.7", "subnet_id": "sub-t"}],
        )
        self.target_os.server_exists.return_value = False
        self.target_os.create_port_with_fixed_ip.return_value = mock.Mock(id="port-new")

        self.manager._prepare_target_resources(self.vm, ["vol-t1"], ["port-1"])

        self.target_os.delete_port.assert_called_once_with("port-1")
        self.target_os.create_port_with_fixed_ip.assert_called_once_with(
            network_id="net-t", subnet_id="sub-t", fixed_ip="10.9.0.7"
        )
        self.assertEqual(self.vm.target_network_ports, ["port-new"])
        self.assertEqual(self.vm.created_resources, ["port:port-new"])

    def test_stale_port_without_network_info_raises(self):
        self.target_os.get_port.return_value = mock.Mock(
            device_id="srv-gone", binding_host_id="", network_id=""
        )
        self.target_os.server_exists.return_value = False

        with self.assertRaises(RuntimeError) as ctx:
            self.manager._prepare_target_resources(self.vm, ["vol-t1"], ["port-1"])

        self.assertIn("无法自动重建", str(ctx.exception))

    def test_missing_port_is_reported(self):
        self.target_os.get_port.side_effect = RuntimeError("404 Port not found")

        with self.assertRaises(RuntimeError) as ctx:
            self.manager._prepare_target_resources(self.vm, ["vol-t1"], ["port-1"])

        self.assertIn("查询失败", str(ctx.exception))


class RelayTargetPreflightWiringTest(unittest.TestCase):
    """preflight 必须真的插在"拷贝完 → 建机"之间。"""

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
            "name": "m1.small", "vcpus": 1, "ram": 2048, "disk": 40,
        }
        self.manager._resolve_flavor_id = mock.Mock(return_value="flv-1")
        self.manager._create_target_ports = mock.Mock(return_value=["port-1"])
        self.manager.source_os.get_server_volumes_with_device.return_value = [
            {
                "volume_id": "vol-s1", "size": 40, "device": "/dev/vda",
                "is_bootable": True, "bootable": True,
            },
        ]
        self.manager._stop_and_wait = mock.Mock()
        self.mover = mock.MagicMock()
        self.mover.prepare.return_value = mock.Mock(index=0, target_volume_id="vol-t0")
        self.mover.transfer.return_value = {
            "target_volume_id": "vol-t0", "size": 40, "source_volume_id": "vol-s1",
        }
        self.mover_factory = mock.Mock(return_value=self.mover)
        self.manager.target_os.create_server_from_volumes.return_value = mock.Mock(
            id="srv-tgt"
        )
        self.manager.target_os.get_volume.return_value = _volume()
        self.manager.target_os.volume_attachments.return_value = []

    def _options(self):
        return {
            "job_id": "job-1",
            "data_channel": "relay",
            "relay_mover_factory": self.mover_factory,
            "admin_password": "pw",
        }

    def test_bound_port_stops_before_target_vm_creation(self):
        self.manager.target_os.get_port.return_value = mock.Mock(
            device_id="srv-old", binding_host_id="node-1", network_id="net-t"
        )
        self.manager.target_os.server_exists.return_value = True

        with self.assertRaises(RuntimeError):
            self.manager._migrate_vm_inner(self.vm, self._options())

        # 盘确实拷完了（说明 preflight 是在拷贝之后、建机之前跑的）
        self.mover.transfer.assert_called_once()
        self.manager.target_os.create_server_from_volumes.assert_not_called()

    def test_stale_attachment_is_cleared_before_target_vm_creation(self):
        self.manager.target_os.get_port.return_value = mock.Mock(
            device_id="", binding_host_id="", network_id="net-t"
        )
        self.manager.target_os.volume_attachments.return_value = [
            {"server_id": "srv-relay", "attachment_id": "att-1", "device": ""}
        ]
        self.manager.target_os.server_exists.return_value = True
        self.manager.target_os.get_volume.side_effect = [
            _volume(),          # _prepare_target_volume 首读
            _volume(),          # 等待后的复查
        ]

        self.manager._migrate_vm_inner(self.vm, self._options())

        self.manager.target_os.detach_volume.assert_called_once_with(
            server_id="srv-relay", volume_id="vol-t0"
        )
        self.manager.target_os.create_server_from_volumes.assert_called_once()
        self.manager.target_os.wait_server_booted.assert_called_once_with("srv-tgt")


if __name__ == "__main__":
    unittest.main()
