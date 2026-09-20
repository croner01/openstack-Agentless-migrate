"""作业列表接口与占用判定：默认全量，不能被历史 20 条上限截断。

历史缺陷：``JobManager.list_jobs`` 默认 ``limit=20``，``/api/jobs`` 又没传
limit，作业总览的"共 N 个作业"永远卡在 20，更早的作业连同失败台数一起从页面
消失；``busy_source_vm_names`` 也被 ``limit=100`` 截断，超出窗口的作业占用的
源 VM 会被当成空闲，允许二次提交。
"""
import json
import tempfile
import unittest
from unittest import mock

import app as app_module
from excel_parser import MigrationRow
from job_manager import JobManager


def _manager_with_jobs(path: str, count: int) -> JobManager:
    manager = JobManager(path)
    for index in range(count):
        manager.create_job(
            [MigrationRow(vm_name=f"vm-{index:03d}", target_az="az1")]
        )
    return manager


class JobManagerListJobsTest(unittest.TestCase):
    def test_list_jobs_returns_all_by_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = _manager_with_jobs(f"{tmp}/state.json", 25)

            self.assertEqual(len(manager.list_jobs()), 25)

    def test_list_jobs_still_honours_explicit_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = _manager_with_jobs(f"{tmp}/state.json", 25)

            self.assertEqual(len(manager.list_jobs(limit=5)), 5)
            self.assertEqual(len(manager.list_jobs(limit=0)), 25)


class JobsApiListingTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.manager = _manager_with_jobs(f"{self.tmp.name}/state.json", 25)
        self._patch = mock.patch.object(app_module, "job_manager", self.manager)
        self._patch.start()
        self.client = app_module.app.test_client()

    def tearDown(self):
        self._patch.stop()
        self.tmp.cleanup()

    def test_api_returns_every_job(self):
        payload = self.client.get("/api/jobs").get_json()

        self.assertTrue(payload["ok"])
        self.assertEqual(len(payload["jobs"]), 25)

    def test_api_limit_param_keeps_the_newest(self):
        payload = self.client.get("/api/jobs?limit=3").get_json()

        self.assertEqual(len(payload["jobs"]), 3)
        newest = [job.id for job in self.manager.list_jobs()][-3:]
        self.assertEqual([job["id"] for job in payload["jobs"]], newest)

    def test_api_ignores_bogus_limit(self):
        payload = self.client.get("/api/jobs?limit=abc").get_json()

        self.assertEqual(len(payload["jobs"]), 25)

    def test_busy_names_cover_jobs_beyond_any_window(self):
        """最早那个作业占用的源 VM 也必须算"已在迁移中"。"""
        oldest_vm = self.manager.list_jobs()[0].vms[0].name

        self.assertIn(oldest_vm, app_module.busy_source_vm_names())


class LegacyCompletionSettlementTest(unittest.TestCase):
    """老状态文件里"有 VM 失败却写着 completed"的作业，加载时按新口径重算。"""

    def _state_file(self, tmp: str, job_payload: dict) -> str:
        path = f"{tmp}/state.json"
        with open(path, "w", encoding="utf-8") as handle:
            json.dump({"saved_at": 0, "jobs": [job_payload]}, handle)
        return path

    @staticmethod
    def _payload(status: str, vm_statuses: list[str]) -> dict:
        return {
            "id": "legacy-job",
            "status": status,
            "error": None,
            "cancelled": False,
            "interrupted": False,
            "interrupted_at": None,
            "resume_count": 0,
            "created_at": "2026-09-01T00:00:00+00:00",
            "vms": [
                {
                    "name": f"vm-{index}",
                    "target_az": "az1",
                    "status": vm_status,
                    "phase": vm_status,
                    "volumes": [],
                }
                for index, vm_status in enumerate(vm_statuses)
            ],
        }

    def test_completed_with_failed_vm_becomes_failed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._state_file(tmp, self._payload("completed", ["success", "failed"]))

            job = JobManager(path).get("legacy-job")

            self.assertEqual(job.status.value, "failed")
            self.assertIn("1 台 VM 迁移失败", job.error or "")

    def test_all_success_stays_completed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._state_file(tmp, self._payload("completed", ["success", "success"]))

            job = JobManager(path).get("legacy-job")

            self.assertEqual(job.status.value, "completed")
            self.assertIsNone(job.error)

    def test_running_job_is_left_to_interrupt_settlement(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._state_file(tmp, self._payload("running", ["failed", "success"]))

            job = JobManager(path).get("legacy-job")

            # 全是终态的 running 作业由 _mark_interrupted 收敛：结果一样是 failed，
            # 但没有"未完成的盘"，所以不打中断标记（续跑入口由 VM 状态决定）。
            self.assertEqual(job.status.value, "failed")
            self.assertFalse(job.interrupted)


if __name__ == "__main__":
    unittest.main()
