"""失败 VM 目标资源释放：台账归类 + OpenStack 拆除顺序 + HTTP 入口。"""
import unittest
from unittest import mock

import app as app_module
from openstack_utils import OpenStackUtils
from state_machine import (
    JobStatus,
    MigrationMode,
    VmStatus,
    VmTask,
    VolumeStatus,
    VolumeTask,
)


class TargetResourceIdsTest(unittest.TestCase):
    """目标资源要同时覆盖 RBD 与中转机两条通道的三种资源来源。"""

    def test_collects_created_resources_volumes_and_relay_disks(self):
        vm = VmTask(name="vm-1", target_az="az-1", mode=MigrationMode.FULL)
        vm.created_resources = [
            "volume:vol-data",
            "port:port-1",
            {"type": "server", "id": "srv-1"},
            "unknown:ignore-me",
        ]
        vm.target_server_id = "srv-1"
        vm.volumes.append(
            VolumeTask(
                source_volume_id="src-boot",
                source_rbd_name="volume-src-boot",
                target_volume_id="vol-boot",
            )
        )
        vm.relay_disks.append({"volume_id": "src-2", "target_volume_id": "vol-relay"})

        groups = vm.target_resource_ids()

        self.assertEqual(groups["server"], ["srv-1"])
        self.assertEqual(groups["port"], ["port-1"])
        self.assertEqual(
            groups["volume"], ["vol-data", "vol-boot", "vol-relay"]
        )

    def test_target_network_ports_never_used_as_release_source(self):
        """用户指定的既有端口不能当释放依据，否则会误删别人的端口。"""
        vm = VmTask(name="vm-1", target_az="az-1")
        vm.target_network_ports = ["user-port"]

        self.assertEqual(vm.target_resource_ids()["port"], [])

    def test_empty_vm_has_no_releasable_target(self):
        self.assertEqual(
            VmTask(name="vm-1", target_az="az-1").target_resource_ids(),
            {"server": [], "volume": [], "port": []},
        )


class _FakeTargetOs(OpenStackUtils):
    """只覆写云调用，保留真实的释放编排逻辑（顺序/容错）。"""

    def __init__(self):
        self.calls = []
        self.servers = set()
        self.stuck_servers = set()
        self.volumes = {}
        self.attachments = {}
        self.ports = set()
        self.fail_volume = set()
        self.fail_port = set()
        self.clock = 0.0

    # --- 云侧桩 ---
    def delete_server(self, server_id, *, force=True):
        self.calls.append(("delete_server", server_id, force))
        if server_id in self.stuck_servers:
            return
        self.servers.discard(server_id)

    def server_exists(self, server_id):
        return server_id in self.servers

    def get_volume(self, volume_id):
        if volume_id not in self.volumes:
            raise _not_found()
        return self.volumes[volume_id]

    def volume_attachments(self, volume_id):
        return list(self.attachments.get(volume_id) or [])

    def delete_volume_attachment_record(self, attachment_id):
        self.calls.append(("delete_attachment_record", attachment_id))
        return True

    def detach_volume(self, server_id, volume_id):
        self.calls.append(("detach_volume", server_id, volume_id))

    def delete_volume_wait(self, volume_id, *, timeout=120.0, poll_interval=5.0,
                           sleeper=None, monotonic=None):
        self.calls.append(("delete_volume", volume_id))
        if volume_id in self.fail_volume:
            raise RuntimeError("still in use")
        self.volumes.pop(volume_id, None)
        return True

    def delete_port(self, port_id):
        self.calls.append(("delete_port", port_id))
        if port_id in self.fail_port:
            raise RuntimeError("port in use")
        self.ports.discard(port_id)

    def _monotonic(self):
        return self.clock

    def _sleeper(self, seconds):
        self.clock += seconds


def _not_found():
    exc = RuntimeError("404 not found")
    exc.status_code = 404
    return exc


class ReleaseTargetResourcesTest(unittest.TestCase):
    def setUp(self):
        self.os = _FakeTargetOs()

    def _release(self, **kwargs):
        # 默认用会推进时钟的 sleeper：卡住的实例必须能走到超时分支，否则
        # 无限轮询会把测试挂死。
        kwargs.setdefault("sleeper", self.os._sleeper)
        kwargs.setdefault("monotonic", self.os._monotonic)
        return self.os.release_target_resources(**kwargs)

    def test_deletes_servers_then_volumes_then_ports(self):
        self.os.servers.add("srv-1")
        self.os.volumes["vol-1"] = object()
        self.os.ports.add("port-1")

        result = self._release(
            server_ids=["srv-1"], volume_ids=["vol-1"], port_ids=["port-1"]
        )

        kinds = [call[0] for call in self.os.calls]
        self.assertEqual(kinds, ["delete_server", "delete_volume", "delete_port"])
        self.assertEqual(len(result["released"]), 3)
        self.assertEqual(result["failed"], [])

    def test_residual_attachment_from_deleted_server_is_cleaned(self):
        """实例删了但 Cinder 侧 attachment 还留着：清记录后再删卷。"""
        self.os.volumes["vol-1"] = object()
        self.os.attachments["vol-1"] = [
            {"server_id": "srv-gone", "attachment_id": "att-1", "device": "/dev/vdb"}
        ]

        result = self._release(volume_ids=["vol-1"])

        self.assertIn(("delete_attachment_record", "att-1"), self.os.calls)
        self.assertEqual(len(result["released"]), 1)

    def test_stuck_server_attachment_is_detached_before_volume_delete(self):
        """实例卡着删不掉（超时）时，先给它下发卸载再删卷。"""
        self.os.servers.add("srv-stuck")
        self.os.stuck_servers.add("srv-stuck")
        self.os.volumes["vol-1"] = object()
        self.os.attachments["vol-1"] = [
            {"server_id": "srv-stuck", "attachment_id": "att-1", "device": "/dev/vdb"}
        ]

        result = self._release(server_ids=["srv-stuck"], volume_ids=["vol-1"])

        self.assertIn(("detach_volume", "srv-stuck", "vol-1"), self.os.calls)
        # 实例删不掉要如实回报，卷已经释放。
        self.assertEqual([item["type"] for item in result["failed"]], ["server"])
        self.assertEqual([item["id"] for item in result["released"]], ["vol-1"])

    def test_missing_resources_count_as_released(self):
        """卷/端口已经被删（比如用户手工清过）不该报失败。"""
        result = self._release(volume_ids=["gone-1"], port_ids=["gone-2"])

        self.assertEqual(len(result["released"]), 2)
        self.assertEqual(result["failed"], [])

    def test_volume_attached_to_foreign_server_is_not_force_detached(self):
        self.os.volumes["vol-1"] = object()
        self.os.servers.add("srv-foreign")
        self.os.attachments["vol-1"] = [
            {"server_id": "srv-foreign", "attachment_id": "att-9", "device": ""}
        ]

        result = self._release(volume_ids=["vol-1"])

        self.assertEqual([item["type"] for item in result["failed"]], ["volume"])
        self.assertIn("srv-foreign", result["failed"][0]["error"])
        self.assertNotIn(("detach_volume", "srv-foreign", "vol-1"), self.os.calls)

    def test_one_failure_does_not_block_the_rest(self):
        self.os.volumes["vol-bad"] = object()
        self.os.fail_volume.add("vol-bad")
        self.os.volumes["vol-good"] = object()
        self.os.ports.add("port-1")

        result = self._release(
            volume_ids=["vol-bad", "vol-good"], port_ids=["port-1"]
        )

        self.assertEqual([item["id"] for item in result["released"]], ["vol-good", "port-1"])
        self.assertEqual([item["id"] for item in result["failed"]], ["vol-bad"])

    def test_server_that_never_disappears_is_reported(self):
        self.os.servers.add("srv-stuck")
        self.os.stuck_servers.add("srv-stuck")
        # server_exists 恒为真 → 一直等到超时。
        result = self._release(server_ids=["srv-stuck"], server_timeout=10.0)

        self.assertEqual([item["type"] for item in result["failed"]], ["server"])
        self.assertEqual(result["released"], [])


class TargetResourcesReleaseApiTest(unittest.TestCase):
    def setUp(self):
        self.job_id = "release-target-job"
        self.job = app_module.job_manager.create_job([], job_id=self.job_id)
        self.vm = VmTask(name="vm-1", target_az="az-1", mode=MigrationMode.FULL)
        self.vm.status = VmStatus.FAILED
        self.vm.set_phase("failed")
        self.vm.target_server_id = "srv-1"
        self.vm.created_resources = [
            "volume:vol-data",
            "port:port-1",
            {"type": "server", "id": "srv-1"},
        ]
        self.vm.volumes.append(
            VolumeTask(
                source_volume_id="src-boot",
                source_rbd_name="volume-src-boot",
                target_volume_id="vol-boot",
                status=VolumeStatus.SUCCESS,
            )
        )
        self.job.vms.append(self.vm)
        self.job.status = JobStatus.FAILED
        app_module.job_manager.save_now()
        self.client = app_module.app.test_client()

    def tearDown(self):
        job = app_module.job_manager.get(self.job_id)
        if job is not None:
            job.status = JobStatus.FAILED
        app_module.job_manager.delete(self.job_id)

    def _auth(self):
        return {
            "auth_url": "http://target.example.com",
            "username": "admin",
            "password": "pw",
            "project_name": "demo",
            "side": "target",
        }

    def test_release_purges_target_resources_and_clears_bookkeeping(self):
        os_utils = mock.MagicMock()
        os_utils.release_target_resources.return_value = {
            "released": [
                {"type": "server", "id": "srv-1", "error": ""},
                {"type": "volume", "id": "vol-data", "error": ""},
                {"type": "volume", "id": "vol-boot", "error": ""},
                {"type": "port", "id": "port-1", "error": ""},
            ],
            "failed": [],
        }
        with mock.patch.object(app_module, "OpenStackUtils", return_value=os_utils):
            resp = self.client.post(
                f"/api/jobs/{self.job_id}/vms/vm-1/resources/release",
                json=self._auth(),
            )

        self.assertEqual(resp.status_code, 200)
        body = resp.get_json()
        self.assertTrue(body["ok"])
        os_utils.release_target_resources.assert_called_once_with(
            server_ids=["srv-1"],
            volume_ids=["vol-data", "vol-boot"],
            port_ids=["port-1"],
        )
        # 台账必须摘掉已删资源，否则下轮续跑会指向不存在的卷/机。
        self.assertEqual(self.vm.created_resources, [])
        self.assertEqual(self.vm.target_server_id, "")
        self.assertEqual(self.vm.target_network_ports, [])
        boot = self.vm.volumes[0]
        self.assertIsNone(boot.target_volume_id)
        self.assertEqual(boot.status, VolumeStatus.FAILED)
        self.assertIn("人工释放", boot.error)

    def test_release_reports_partial_failures_without_dropping_ledger(self):
        os_utils = mock.MagicMock()
        os_utils.release_target_resources.return_value = {
            "released": [{"type": "server", "id": "srv-1", "error": ""}],
            "failed": [
                {"type": "volume", "id": "vol-data", "error": "still in use"}
            ],
        }
        with mock.patch.object(app_module, "OpenStackUtils", return_value=os_utils):
            resp = self.client.post(
                f"/api/jobs/{self.job_id}/vms/vm-1/resources/release",
                json=self._auth(),
            )

        body = resp.get_json()
        self.assertEqual(len(body["failed"]), 1)
        # 没删掉的卷还要留在台账里，页面才能继续展示、用户才能重试释放。
        self.assertIn("volume:vol-data", self.vm.created_resources)
        self.assertNotIn("server:srv-1", self.vm.created_resources)
        self.assertEqual(self.vm.target_server_id, "")

    def test_release_rejected_while_job_running(self):
        self.job.status = JobStatus.RUNNING
        resp = self.client.post(
            f"/api/jobs/{self.job_id}/vms/vm-1/resources/release", json=self._auth()
        )

        self.assertEqual(resp.status_code, 409)
        self.assertIn("仍在运行", resp.get_json()["error"])

    def test_release_rejected_for_successful_vm(self):
        self.vm.status = VmStatus.SUCCESS
        resp = self.client.post(
            f"/api/jobs/{self.job_id}/vms/vm-1/resources/release", json=self._auth()
        )

        self.assertEqual(resp.status_code, 409)
        self.assertIn("已迁移成功", resp.get_json()["error"])

    def test_release_requires_target_credentials(self):
        resp = self.client.post(
            f"/api/jobs/{self.job_id}/vms/vm-1/resources/release", json={}
        )

        self.assertEqual(resp.status_code, 400)
        self.assertIn("缺少目标端凭据", resp.get_json()["error"])

    def test_release_resolves_credentials_from_profile(self):
        resp = self.client.post(
            f"/api/jobs/{self.job_id}/vms/vm-1/resources/release",
            json={"side": "target", "profile_id": "missing-profile"},
        )

        self.assertEqual(resp.status_code, 400)
        self.assertIn("环境档案不存在", resp.get_json()["error"])

    def test_release_ignores_client_side_hint(self):
        """本接口只操作目标云：请求体写 side=source 也不能去取源端档案。"""
        resp = self.client.post(
            f"/api/jobs/{self.job_id}/vms/vm-1/resources/release",
            json={"side": "source", "profile_id": "missing-profile"},
        )

        self.assertEqual(resp.status_code, 400)
        self.assertIn("环境档案不存在", resp.get_json()["error"])

    def test_release_without_resources_is_a_noop(self):
        self.vm.created_resources = []
        self.vm.target_server_id = ""
        self.vm.volumes = []
        with mock.patch.object(app_module, "OpenStackUtils") as factory:
            resp = self.client.post(
                f"/api/jobs/{self.job_id}/vms/vm-1/resources/release",
                json=self._auth(),
            )

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.get_json()["message"], "该 VM 没有登记可释放的目标端资源")
        factory.assert_not_called()


class ReleaseTargetResourcesRenderTest(unittest.TestCase):
    def _template(self) -> str:
        with open("templates/index.html", encoding="utf-8") as handle:
            return handle.read()

    def test_failed_vm_renders_release_button(self):
        html = self._template()
        self.assertIn("openReleaseTargetResourcesConfirm(vm.name)", html)
        self.assertIn("hasReleasableTargetResources(vm)", html)
        self.assertIn("释放目标资源", html)

    def test_release_dialog_posts_to_resources_release(self):
        html = self._template()
        self.assertIn("/resources/release", html)

    def test_release_dialog_prefers_profile_over_stale_form_creds(self):
        # 向导表单里可能留着别的云的认证信息，选了档案就必须只用档案凭据。
        html = self._template()
        self.assertIn("选了档案就只用档案凭据", html)

    def test_success_status_excluded_from_release_button(self):
        html = self._template()
        start = html.index("失败 VM 的目标资源是故意保留的")
        snippet = html[start : start + 700]
        self.assertIn("'failed', 'cancelled', 'preflight_failed', 'awaiting_disk_retry'", snippet)
