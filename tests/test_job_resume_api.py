import json
import os
import shutil
import tempfile
import unittest
from unittest import mock

import app as app_module
from state_machine import JobStatus, MigrationJob, VmStatus, VmTask


def _relay_form(**overrides):
    """一份能通过 parse_relay_options 的表单（与向导提交的字段同名）。"""
    form = {
        "data_channel": "relay",
        "relay_platform_url": "https://platform.example.com",
        "relay_source_image": "img-src",
        "relay_source_flavor": "flv-src",
        "relay_source_az": "az1",
        "relay_source_network": "net-src",
        "relay_source_system_volume_type": "vt-src",
        "relay_source_size": "2",
        "relay_target_image": "img-tgt",
        "relay_target_flavor": "flv-tgt",
        "relay_target_az": "az2",
        "relay_target_network": "net-tgt",
        "relay_target_system_volume_type": "vt-tgt",
        "relay_target_size": "2",
        "source_auth_url": "http://src.example.com",
        "source_username": "admin",
        "source_password": "pw",
        "source_project_name": "demo",
        "target_auth_url": "http://tgt.example.com",
        "target_username": "admin",
        "target_password": "pw",
        "target_project_name": "demo",
    }
    form.update(overrides)
    return form


class JobResumeApiTest(unittest.TestCase):
    """续跑接口：沿用原作业（台账偏移/派生卷/目标卷），只补传没传完的字节。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self._orig_upload = app_module.app.config["UPLOAD_FOLDER"]
        app_module.app.config["UPLOAD_FOLDER"] = self.tmp.name
        self.client = app_module.app.test_client()
        self.job = MigrationJob(
            id="job-1",
            vms=[
                VmTask(name="vm-1", target_az="az1"),
                VmTask(name="vm-2", target_az="az1"),
            ],
        )
        self.job.status = JobStatus.FAILED
        self.job.interrupted = True
        self.job.interrupted_at = "2026-09-19T00:00:00+00:00"
        self.job.vms[0].mark_failed("进程中断")
        self.job.vms[1].mark_failed("进程中断")
        os.makedirs(os.path.join(self.tmp.name, "job-1"), exist_ok=True)

    def tearDown(self):
        app_module.app.config["UPLOAD_FOLDER"] = self._orig_upload
        self.tmp.cleanup()

    def _manager(self, *, worker_alive=False):
        manager = mock.MagicMock()
        manager.get.return_value = self.job
        manager.is_worker_alive.return_value = worker_alive
        return manager

    def test_unknown_job_returns_404(self):
        manager = mock.MagicMock()
        manager.get.return_value = None
        with mock.patch.object(app_module, "job_manager", manager):
            response = self.client.post("/api/jobs/missing/resume", data=_relay_form())

        self.assertEqual(response.status_code, 404)

    def test_running_job_returns_409(self):
        with mock.patch.object(
            app_module, "job_manager", self._manager(worker_alive=True)
        ):
            response = self.client.post("/api/jobs/job-1/resume", data=_relay_form())

        self.assertEqual(response.status_code, 409)

    def test_rbd_job_is_refused(self):
        """RBD 直连重跑会重复建目标机：明确拒绝并让用户改走重新提交。"""
        manager = self._manager()
        with mock.patch.object(app_module, "job_manager", manager), mock.patch.object(
            app_module, "_launch_job_worker"
        ) as launch:
            response = self.client.post(
                "/api/jobs/job-1/resume", data=_relay_form(data_channel="rbd")
            )

        self.assertEqual(response.status_code, 400)
        self.assertIn("中转机通道", response.get_json()["error"])
        manager.resume.assert_not_called()
        launch.assert_not_called()

    def test_resume_requeues_relay_vms_and_reuses_job_id(self):
        manager = self._manager()
        with mock.patch.object(app_module, "job_manager", manager), mock.patch.object(
            app_module, "_launch_job_worker"
        ) as launch:
            response = self.client.post("/api/jobs/job-1/resume", data=_relay_form())

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.get_json()["resumed"])
        self.assertEqual(response.get_json()["job_id"], "job-1")
        manager.resume.assert_called_once_with("job-1", ["vm-1", "vm-2"])
        launch_kwargs = launch.call_args.kwargs
        self.assertIs(launch_kwargs["job"], self.job)
        self.assertEqual(launch_kwargs["job_id"], "job-1")
        self.assertEqual(launch_kwargs["options"]["data_channel"], "relay")
        self.assertIsNotNone(launch_kwargs["relay_config"])

    def test_missing_channel_falls_back_to_submit_snapshot(self):
        """表单没带 data_channel 时按提交快照兜底，不能静默按 RBD 直连跑。"""
        app_module._save_submit_params(
            "job-1", json.dumps({"form": {"data_channel": "relay"}})
        )
        manager = self._manager()
        form = _relay_form()
        form.pop("data_channel")
        with mock.patch.object(app_module, "job_manager", manager), mock.patch.object(
            app_module, "_launch_job_worker"
        ):
            response = self.client.post("/api/jobs/job-1/resume", data=form)

        self.assertEqual(response.status_code, 200)
        manager.resume.assert_called_once()

    def test_missing_relay_params_return_readable_error(self):
        app_module._save_submit_params(
            "job-1", json.dumps({"form": {"data_channel": "relay"}})
        )
        manager = self._manager()
        form = _relay_form(relay_source_image="")
        with mock.patch.object(app_module, "job_manager", manager), mock.patch.object(
            app_module, "_launch_job_worker"
        ):
            response = self.client.post("/api/jobs/job-1/resume", data=form)

        self.assertEqual(response.status_code, 400)
        self.assertIn("镜像", response.get_json()["error"])
        manager.resume.assert_not_called()

    def test_resume_rejects_job_that_is_not_interrupted(self):
        self.job.interrupted = False
        manager = mock.MagicMock()
        manager.get.return_value = self.job
        manager.is_worker_alive.return_value = False

        def fake_resume(job_id, vm_names=None):
            raise ValueError("该作业不是被进程中断打断的")

        manager.resume.side_effect = fake_resume
        with mock.patch.object(app_module, "job_manager", manager), mock.patch.object(
            app_module, "_launch_job_worker"
        ):
            response = self.client.post("/api/jobs/job-1/resume", data=_relay_form())

        self.assertEqual(response.status_code, 409)
        self.assertIn("中断", response.get_json()["error"])

    def test_job_payload_exposes_interrupted_flag(self):
        job = self.job.to_dict()
        self.assertTrue(job["interrupted"])
        self.assertEqual(job["resume_count"], 0)
        serialized = app_module._serialize_job(self.job)
        self.assertTrue(serialized["interrupted"])


if __name__ == "__main__":
    unittest.main()
