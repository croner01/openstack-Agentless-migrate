"""「继续未完成的盘 / 重跑未完成的 VM」：沿用原作业的入口只在作业已停下时出现。"""
import unittest

import app as app_module


class JobResumeRenderTest(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()

    def _html(self) -> str:
        return self.client.get("/").get_data(as_text=True)

    def test_resume_button_shows_only_when_job_can_be_resumed(self):
        html = self._html()

        self.assertIn('id="job-resume-btn"', html)
        self.assertIn("const canResume = canResumeJob(job);", html)
        self.assertIn("resumeBtn.style.display = canResume ? '' : 'none';", html)

    def test_resume_entry_covers_failed_vms_but_not_running_jobs(self):
        html = self._html()

        self.assertIn("function canResumeJob(job) {", html)
        self.assertIn("if (job.interrupted) return true;", html)
        self.assertIn("if (job.status === 'running') return false;", html)
        self.assertIn(
            "resumeBtn.textContent = job.interrupted ? '继续未完成的盘' : '重跑未完成的 VM';",
            html,
        )

    def test_resume_submit_targets_the_same_job(self):
        """续跑必须落回原 job_id：换新作业就复用不上台账偏移与目标卷。"""
        html = self._html()

        self.assertIn("state.resumeJobId", html)
        self.assertIn("encodeURIComponent(resumeId) + '/resume'", html)
        self.assertIn(": '/api/migrate';", html)
        self.assertIn("state.resumeJobId = job.id;", html)

    def test_confirm_dialog_explains_resume_reuse(self):
        html = self._html()

        self.assertIn("本次是<b>续跑原作业</b>", html)
        self.assertIn("沿用同一份台账，已完成的盘", html)
        self.assertIn("已成功的 VM 不会重跑", html)
        self.assertIn("不会重新传输", html)


if __name__ == "__main__":
    unittest.main()
