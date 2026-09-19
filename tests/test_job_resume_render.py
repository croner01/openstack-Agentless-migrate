"""「继续未完成的盘」：续跑入口只在作业被进程中断时出现，且提交走 /resume。"""
import unittest

import app as app_module


class JobResumeRenderTest(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()

    def _html(self) -> str:
        return self.client.get("/").get_data(as_text=True)

    def test_resume_button_only_shows_for_interrupted_jobs(self):
        html = self._html()

        self.assertIn('id="job-resume-btn"', html)
        self.assertIn("resumeBtn.style.display = job.interrupted ? '' : 'none';", html)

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


if __name__ == "__main__":
    unittest.main()
