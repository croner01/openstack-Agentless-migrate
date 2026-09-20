"""作业总览页：统计卡片与列表的"待人工处理"口径必须一致。"""
import unittest

import app as app_module


class JobsOverviewStatsRenderTest(unittest.TestCase):
    """卡片是作业条数，且计数、点击筛选、告警条共用同一个判定。"""

    def setUp(self):
        self.client = app_module.app.test_client()

    def _html(self) -> str:
        return self.client.get("/").get_data(as_text=True)

    def test_card_label_and_breakdown_note(self):
        html = self._html()

        self.assertIn('id="stat-warn-note"', html)
        self.assertIn('>待人工处理</div>', html)
        # 卡片提示要说清"处理啥"，不再用含糊的"待处理（含待切换）"。
        self.assertNotIn("待处理（含待切换）", html)

    def test_single_definition_shared_by_count_and_filter(self):
        html = self._html()

        self.assertIn("function jobNeedsAttention(job)", html)
        self.assertIn("if (!jobNeedsAttention(job)) return;", html)
        self.assertIn("if (filter === 'warn') return jobNeedsAttention(job);", html)
        # 判定必须要求作业仍在运行：历史作业的失败由「失败 / 已取消」卡片承担。
        self.assertIn("if (job.status !== 'running') return false;", html)

    def test_waiting_disk_retry_counts_as_pending_work(self):
        html = self._html()

        self.assertIn("retry: counts.awaiting_disk_retry || 0", html)
        self.assertIn("return c.cutover > 0 || c.failed > 0 || c.retry > 0;", html)
        self.assertIn("parts.push(c.retry + ' 台待重试失败盘');", html)
        # 作业详情的 VM 列表也能直接筛出"等人工重试"的 VM。
        self.assertIn('<option value="awaiting_disk_retry">待重试</option>', html)

    def test_job_row_shows_what_is_waiting(self):
        html = self._html()

        self.assertIn("<th>VM 台数（成/败/总）</th><th>待人工处理</th>", html)
        # 行内计数统一成任务维度：只标"这个任务在等什么"，台数进 title。
        self.assertIn("if (cutover) waiting.push('待切换');", html)
        self.assertIn("if (counts.retry) waiting.push('待重试失败盘');", html)
        self.assertIn("detail.push(cutover + ' 台待切换');", html)

    def test_all_aggregate_counts_use_task_units(self):
        """概览页所有聚合数字都是任务数，避免"卡片 24 / 列表 20"这类量纲混淆。"""
        html = self._html()

        # 卡片副标题按任务累加，不再累加 VM 台数。
        self.assertIn("function attentionTaskParts(counts)", html)
        self.assertIn("parts.push(counts.cutover + ' 个任务待切换');", html)
        self.assertNotIn("const totalFailed = jobListCache.reduce(", html)
        self.assertIn("counts.warn++;", html)
        self.assertIn("if (c.cutover) attention.cutover++;", html)

    def test_sidebar_failure_badge_is_gone(self):
        """侧边栏那个没有标签的数字语义不清（同一徽标在概览页是任务数、在详情页
        却是台数），且卡片已经给出全部数据，直接去掉。"""
        html = self._html()

        self.assertNotIn("nav-fail-badge", html)
        self.assertNotIn("nav-badge", html)
        # 数据仍在：卡片 + 顶部告警条 + 列表。
        self.assertIn('id="stat-failed"', html)
        self.assertIn('id="alert-strip"', html)

    def test_alert_strip_uses_the_same_breakdown(self):
        html = self._html()

        self.assertIn("attentionParts(c).join(' · ')", html)
        self.assertIn("const attention = { cutover: 0, retry: 0, failed: 0 };", html)
