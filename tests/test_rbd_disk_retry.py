"""RBD 直连通道的失败盘重试：不连坐整台 VM、只重做失败的盘、时段限速。"""
import io
import unittest
from unittest import mock

import ceph_utils
from migration_manager import MigrationManager
from state_machine import MigrationMode, VolumeStatus, VolumeTask, VmStatus, VmTask
from relay_transfer import rate_schedule, schedule_rate_provider


def _volume(volume_id: str, status: VolumeStatus = VolumeStatus.PENDING):
    return VolumeTask(
        source_volume_id=volume_id,
        source_rbd_name=f"volume-{volume_id}",
        target_volume_id=f"t-{volume_id}",
        target_rbd_name=f"volume-t-{volume_id}",
        size=10,
        status=status,
    )


class CopyVolumesFailureSetTest(unittest.TestCase):
    """``_copy_volumes`` 返回失败集合，不把整台 VM 判死。"""

    def _manager(self, **kwargs):
        return MigrationManager(
            source_os=mock.MagicMock(),
            target_os=mock.MagicMock(),
            ceph_utils=mock.MagicMock(),
            **kwargs,
        )

    def test_returns_failed_volumes_and_keeps_healthy_ones(self):
        manager = self._manager()
        vm = VmTask(name="vm1", target_az="az1")
        ok, bad = _volume("s1"), _volume("s2")
        vm.volumes = [ok, bad]
        mover = mock.MagicMock()

        def finish(volume, on_progress, rate):
            return volume.source_volume_id == "s1"

        mover.finish.side_effect = finish

        failed = manager._copy_volumes(vm, max_workers=1, mover=mover)

        self.assertEqual([volume.source_volume_id for volume in failed], ["s2"])
        self.assertEqual(ok.status, VolumeStatus.SUCCESS)
        self.assertEqual(bad.status, VolumeStatus.FAILED)
        self.assertFalse(bad.error is None)
        # 失败盘的半成品必须清掉（清理由 mover.on_failure 负责）。
        mover.on_failure.assert_called_once_with(bad)

    def test_subset_retry_does_not_touch_successful_volumes(self):
        manager = self._manager()
        vm = VmTask(name="vm1", target_az="az1")
        ok, bad = _volume("s1", VolumeStatus.SUCCESS), _volume("s2")
        vm.volumes = [ok, bad]
        mover = mock.MagicMock()
        mover.finish.return_value = True

        failed = manager._copy_volumes(
            vm, max_workers=1, mover=mover, volumes=[bad]
        )

        self.assertEqual(failed, [])
        self.assertEqual(ok.status, VolumeStatus.SUCCESS)
        self.assertEqual(mover.finish.call_count, 1)


class RbdDiskRetryLoopTest(unittest.TestCase):
    """失败盘等待人工重试：只重做被点选的盘。"""

    def _manager(self, copy_impl, retry_take, **kwargs):
        manager = MigrationManager(
            source_os=mock.MagicMock(),
            target_os=mock.MagicMock(),
            ceph_utils=mock.MagicMock(),
            disk_retry_take=retry_take,
            **kwargs,
        )
        manager._copy_volumes = mock.Mock(side_effect=copy_impl)
        return manager

    def test_retry_only_selected_failed_disk(self):
        vm = VmTask(name="vm1", target_az="az1")
        ok, bad = _volume("s1"), _volume("s2")
        vm.volumes = [ok, bad]
        calls: list[list[VolumeTask] | None] = []

        def copy(inner_vm, volumes=None, **kwargs):
            calls.append(volumes)
            if volumes is None:
                bad.status = VolumeStatus.FAILED
                bad.error = "rbd import rc=1"
                return [bad]
            bad.status = VolumeStatus.SUCCESS
            bad.error = None
            return []

        manager = self._manager(copy, retry_take=lambda: ["s2"])

        manager._copy_volumes_with_retry(
            vm, {"relay_disk_retry_wait_seconds": 30}, mock.MagicMock()
        )

        self.assertEqual(calls, [None, [bad]])
        self.assertEqual(vm.status, VmStatus.AWAITING_DISK_RETRY)
        self.assertTrue(bad.error is None)

    def test_wait_bounded_by_form_timeout(self):
        vm = VmTask(name="vm1", target_az="az1")
        bad = _volume("s2")
        vm.volumes = [bad]

        def copy(inner_vm, volumes=None, **kwargs):
            bad.status = VolumeStatus.FAILED
            bad.error = "boom"
            return [bad]

        manager = self._manager(copy, retry_take=lambda: None)
        manager._sleep_with_stop = mock.Mock()

        with self.assertRaises(RuntimeError) as ctx:
            manager._copy_volumes_with_retry(
                vm, {"relay_disk_retry_wait_seconds": 0.01}, mock.MagicMock()
            )

        self.assertIn("失败盘等待人工重试超过", str(ctx.exception))

    def test_stop_signal_interrupts_wait(self):
        vm = VmTask(name="vm1", target_az="az1")
        bad = _volume("s2")
        vm.volumes = [bad]
        proceed = mock.Mock(return_value=True)

        def copy(inner_vm, volumes=None, **kwargs):
            bad.status = VolumeStatus.FAILED
            bad.error = "boom"
            # 拷贝失败后立刻收到停机信号：等待循环必须在第一轮就退出。
            proceed.return_value = False
            return [bad]

        manager = self._manager(
            copy,
            retry_take=lambda: None,
            can_proceed=proceed,
            cancelled=lambda: True,
        )
        manager._sleep_with_stop = mock.Mock()

        with self.assertRaises(RuntimeError):
            manager._copy_volumes_with_retry(
                vm, {"relay_disk_retry_wait_seconds": 0}, mock.MagicMock()
            )


class OffpeakRateProviderTest(unittest.TestCase):
    """时段限速：拷贝跨时段时按表换速。"""

    def test_no_window_falls_back_to_fixed_rate(self):
        self.assertIsNone(
            MigrationManager._copy_rate_provider(
                {"rate_limit_mb_s": 10, "offpeak_window": ""}
            )
        )
        self.assertIsNone(
            MigrationManager._copy_rate_provider({"rate_limit_mb_s": 0})
        )

    def test_window_builds_provider_with_current_rate(self):
        provider = MigrationManager._copy_rate_provider(
            {
                "rate_limit_mb_s": 50,
                "offpeak_window": "00:00-23:59",
                "offpeak_rate_limit_mb_s": 5,
            }
        )

        self.assertIsNotNone(provider)
        # 全天都在低谷窗口内：当前速率必须是低谷速率。
        self.assertEqual(provider(), 5 * 1024 * 1024)

    def test_provider_and_schedule_share_one_clock(self):
        schedule = rate_schedule(50 * 1024 * 1024, 5 * 1024 * 1024, "22:00-06:00")
        provider = schedule_rate_provider(schedule, clock=lambda: schedule[1]["at"] + 1)

        self.assertEqual(provider(), schedule[1]["rate"])


class PumpStreamRateProviderTest(unittest.TestCase):
    """``pump_stream`` 支持"当前速率"回读函数（固定值行为不变）。"""

    def _pump(self, provider, chunks=4, chunk_size=8):
        reader = io.BytesIO(b"x" * chunks * chunk_size)
        writer = io.BytesIO()
        with mock.patch.object(ceph_utils.time, "sleep") as sleeper:
            copied = ceph_utils.pump_stream(
                reader,
                writer,
                rate_limit_bytes_per_sec=provider,
                chunk_size=chunk_size,
                rate_recheck_seconds=0,
            )
        return copied, sleeper

    def test_callable_rate_is_rechecked_and_applied(self):
        rates = iter([0.0, 8.0, 8.0, 8.0, 8.0])

        copied, sleeper = self._pump(lambda: next(rates))

        self.assertEqual(copied, 32)
        # 第一个 chunk 读到的速率是 0（不限速），之后每块都按 8B/s 睡 1 秒。
        self.assertEqual(sleeper.call_count, 3)

    def test_none_rate_means_unlimited(self):
        copied, sleeper = self._pump(lambda: None)

        self.assertEqual(copied, 32)
        sleeper.assert_not_called()

    def test_fixed_rate_still_throttles(self):
        copied, sleeper = self._pump(8.0)

        # 固定速率与改动前一致：每块都在预算后面补一次 sleep。
        self.assertEqual(copied, 32)
        self.assertEqual(sleeper.call_count, 4)


class RbdDiskRetryApiTest(unittest.TestCase):
    """RBD 失败盘也要能被 HTTP 入口识别（以前只认 relay_disks）。"""

    def setUp(self):
        import app as app_module

        self.app_module = app_module
        self.job_id = "rbd-disk-retry-job"
        self.job = app_module.job_manager.create_job([], job_id=self.job_id)
        vm = VmTask(name="vm-1", target_az="az-1", mode=MigrationMode.FULL)
        vm.status = VmStatus.AWAITING_DISK_RETRY
        vm.set_phase("awaiting_disk_retry")
        vm.volumes = [
            _volume("s1", VolumeStatus.SUCCESS),
            _volume("s2", VolumeStatus.FAILED),
        ]
        vm.volumes[1].error = "rbd import rc=1"
        self.job.vms.append(vm)
        app_module.job_manager.save_now()
        self.client = app_module.app.test_client()

    def tearDown(self):
        from state_machine import JobStatus

        job = self.app_module.job_manager.get(self.job_id)
        if job is not None:
            job.status = JobStatus.FAILED
        self.app_module.job_manager.delete(self.job_id)

    def test_retry_one_rbd_disk(self):
        resp = self.client.post(
            f"/api/jobs/{self.job_id}/vms/vm-1/disks/retry",
            json={"volume_ids": ["s2"]},
        )

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(
            ["s2"],
            self.app_module.job_manager.take_disk_retry_request(
                self.job_id, "vm-1"
            ),
        )

    def test_retry_rejects_healthy_rbd_disk(self):
        resp = self.client.post(
            f"/api/jobs/{self.job_id}/vms/vm-1/disks/retry",
            json={"volume_ids": ["s1"]},
        )

        self.assertEqual(resp.status_code, 400)

    def test_retry_all_accepts_rbd_disks(self):
        resp = self.client.post(f"/api/jobs/{self.job_id}/disks/retry-all")

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(
            [{"vm": "vm-1", "volume_ids": ["s2"]}], resp.get_json()["requested"]
        )


if __name__ == "__main__":
    unittest.main()
