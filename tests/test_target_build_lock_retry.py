"""目标端建机撞上"平台残留锁"时的自动恢复：换计算节点重试一次。

现场：宿主机 etcdlock 残留锁让 libvirt ``virDomainResume`` 失败，Nova 把实例
打成 ERROR。这类失败与建机请求无关，换节点即可恢复；只识别这一种特征做重试，
其他建机失败照旧直接上抛，避免掩盖真正的问题。
"""
import unittest
from unittest import mock

import migration_manager
from migration_manager import MigrationManager
from state_machine import MigrationMode, VmTask


def _lock_error(server_id: str = "srv-bad") -> RuntimeError:
    return RuntimeError(
        f"VM {server_id} 状态异常: ERROR（期望 ACTIVE）："
        "libvirt.libvirtError: operation failed: resume operation failed"
    )


class TargetBuildLockRetryTest(unittest.TestCase):
    def setUp(self):
        self.target_os = mock.MagicMock()
        self.manager = MigrationManager(
            source_os=mock.MagicMock(),
            target_os=self.target_os,
            ceph_utils=mock.MagicMock(),
        )
        self.manager._set_phase = mock.Mock()
        self.manager._prepare_target_resources = mock.Mock()
        self.vm = VmTask(name="vm-1", target_az="az2", mode=MigrationMode.FULL)
        self.vm.target_network_ports = ["port-1"]
        self.target_os.get_server_fault.return_value = {
            "text": "operation failed: resume operation failed"
        }
        self.target_os.server_host.return_value = "node-2.domain.tld"
        self.target_os.list_compute_hosts.return_value = [
            "node-2.domain.tld",
            "node-3.domain.tld",
        ]

    def _create(self):
        self.manager._create_relay_target_server(
            self.vm,
            options={"admin_password": "pw"},
            target_flavor_id="flv-1",
            target_volume_ids=["vol-t0", "vol-t1"],
            port_ids=["port-1"],
        )

    def test_success_builds_once_without_retry_or_sleep(self):
        self.target_os.create_server_from_volumes.return_value = mock.Mock(
            id="srv-good"
        )

        with mock.patch.object(migration_manager.time, "sleep") as sleeper:
            self._create()

        self.assertEqual(self.target_os.create_server_from_volumes.call_count, 1)
        self.assertEqual(
            self.target_os.create_server_from_volumes.call_args.kwargs[
                "availability_zone"
            ],
            "az2",
        )
        self.target_os.wait_server_booted.assert_called_once_with("srv-good")
        self.assertEqual(self.vm.target_server_id, "srv-good")
        self.assertEqual(
            self.vm.created_resources, [{"type": "server", "id": "srv-good"}]
        )
        # 首次建机不 sleep：残留锁是宿主机本地的，随机 sleep 只会拖慢正常迁移。
        sleeper.assert_not_called()
        self.target_os.delete_server.assert_not_called()

    def test_lock_failure_retries_on_a_different_compute_host(self):
        self.target_os.create_server_from_volumes.side_effect = [
            mock.Mock(id="srv-bad"),
            mock.Mock(id="srv-good"),
        ]
        self.target_os.wait_server_booted.side_effect = [
            _lock_error("srv-bad"),
            mock.Mock(id="srv-good", status="ACTIVE"),
        ]

        with mock.patch.object(
            migration_manager, "target_build_retry_jitter_default", return_value=0.0
        ):
            self._create()

        self.assertEqual(self.target_os.create_server_from_volumes.call_count, 2)
        first_az = self.target_os.create_server_from_volumes.call_args_list[0].kwargs[
            "availability_zone"
        ]
        second_az = self.target_os.create_server_from_volumes.call_args_list[1].kwargs[
            "availability_zone"
        ]
        self.assertEqual(first_az, "az2")
        self.assertEqual(second_az, "az2:node-3.domain.tld")
        # 失败实例先硬删再重试，且要从台账里摘掉，避免续跑引用不存在的实例。
        self.target_os.delete_server.assert_called_once_with("srv-bad", force=True)
        self.manager._prepare_target_resources.assert_called_once_with(
            self.vm, ["vol-t0", "vol-t1"], ["port-1"]
        )
        self.assertEqual(self.vm.target_server_id, "srv-good")
        self.assertEqual(
            self.vm.created_resources, [{"type": "server", "id": "srv-good"}]
        )

    def test_retry_jitter_runs_only_between_attempts(self):
        self.target_os.create_server_from_volumes.side_effect = [
            mock.Mock(id="srv-bad"),
            mock.Mock(id="srv-good"),
        ]
        self.target_os.wait_server_booted.side_effect = [
            _lock_error("srv-bad"),
            mock.Mock(id="srv-good", status="ACTIVE"),
        ]

        with mock.patch.object(
            migration_manager, "target_build_retry_jitter_default", return_value=60.0
        ), mock.patch.object(
            migration_manager.random, "uniform", return_value=12.5
        ) as uniform, mock.patch.object(
            migration_manager.time, "sleep"
        ) as sleeper:
            self._create()

        uniform.assert_called_once_with(0.0, 60.0)
        sleeper.assert_called_once_with(12.5)

    def test_non_lock_failure_is_raised_without_retry(self):
        self.target_os.create_server_from_volumes.return_value = mock.Mock(id="srv-bad")
        self.target_os.wait_server_booted.side_effect = RuntimeError(
            "VM srv-bad 状态异常: ERROR（期望 ACTIVE）：Volume vol-t0 is in use"
        )
        self.target_os.get_server_fault.return_value = {
            "text": "Volume vol-t0 is in use"
        }

        with self.assertRaises(RuntimeError):
            self._create()

        self.assertEqual(self.target_os.create_server_from_volumes.call_count, 1)
        self.target_os.delete_server.assert_not_called()

    def test_lock_failure_exhausts_retry_and_raises(self):
        self.target_os.create_server_from_volumes.side_effect = [
            mock.Mock(id="srv-1"),
            mock.Mock(id="srv-2"),
        ]
        self.target_os.wait_server_booted.side_effect = [
            _lock_error("srv-1"),
            _lock_error("srv-2"),
        ]

        with mock.patch.object(
            migration_manager, "target_build_retry_jitter_default", return_value=0.0
        ):
            with self.assertRaises(RuntimeError):
                self._create()

        self.assertEqual(self.target_os.create_server_from_volumes.call_count, 2)
        # 只有第一次失败会清理；第二次失败直接上抛，交给上层与人工处理。
        self.target_os.delete_server.assert_called_once_with("srv-1", force=True)

    def test_lock_failure_without_known_host_falls_back_to_original_az(self):
        self.target_os.list_compute_hosts.return_value = []
        self.target_os.create_server_from_volumes.side_effect = [
            mock.Mock(id="srv-bad"),
            mock.Mock(id="srv-good"),
        ]
        self.target_os.wait_server_booted.side_effect = [
            _lock_error("srv-bad"),
            mock.Mock(id="srv-good", status="ACTIVE"),
        ]

        with mock.patch.object(
            migration_manager, "target_build_retry_jitter_default", return_value=0.0
        ):
            self._create()

        second_az = self.target_os.create_server_from_volumes.call_args_list[1].kwargs[
            "availability_zone"
        ]
        self.assertEqual(second_az, "az2")

    def test_lock_detected_from_exception_even_without_fault(self):
        self.target_os.get_server_fault.return_value = {}
        self.assertTrue(
            self.manager._is_platform_lock_failure(
                self.vm, "srv-bad", _lock_error("srv-bad")
            )
        )

    def test_discard_failed_server_drops_legacy_string_entry(self):
        self.vm.created_resources = ["port:port-1", "server:srv-bad"]
        self.vm.target_server_id = "srv-bad"

        self.manager._discard_failed_target_server(self.vm, "srv-bad")

        self.assertEqual(self.vm.created_resources, ["port:port-1"])
        self.assertEqual(self.vm.target_server_id, "")


if __name__ == "__main__":
    unittest.main()
