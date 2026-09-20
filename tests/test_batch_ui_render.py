"""批量迁移 UI：清单筛选、计划预览、排队与报表入口。"""
import unittest

import app as app_module


class SourceVmFilterRenderTest(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()

    def _html(self) -> str:
        return self.client.get("/").get_data(as_text=True)

    def test_toolbar_exposes_full_fetch_and_filters(self):
        html = self._html()

        self.assertIn('id="load-all-source-vms"', html)
        for selector in ('vm-filter-az', 'vm-filter-status', 'vm-filter-flavor',
                         'vm-filter-image', 'vm-filter-disks', 'vm-filter-wildcard',
                         'vm-filter-hide-busy'):
            self.assertIn(f'id="{selector}"', html)
        self.assertIn('id="vm-sel-visible"', html)
        self.assertIn('id="vm-sel-clear"', html)

    def test_filters_are_applied_and_wildcards_are_literal_safe(self):
        html = self._html()

        self.assertIn("function wildcardMatch(text, pattern)", html)
        self.assertIn("function refreshVmFilterOptions()", html)
        self.assertIn("function readVmFilters()", html)
        self.assertIn("state.vmFilters", html)
        # 正则元字符要先转义，否则用户在名称里输入 "." 会被当通配处理。
        self.assertIn(".replace(/[.+^${}()|[\\]\\\\]/g, '\\\\$&')", html)

    def test_rows_render_progressively_with_disk_facts(self):
        html = self._html()

        self.assertIn("state.vmRowLimit", html)
        self.assertIn("const visible = shown.slice(0, Math.max(1, state.vmRowLimit));", html)
        self.assertIn("server.volume_count + ' 块/' + server.volume_gb + 'GiB'", html)
        self.assertIn("迁移中", html)
        # 表头多了一列「盘」，空态 colspan 必须跟着改，否则表格错位。
        self.assertIn("<th>盘</th>", html)
        self.assertIn('<tr><td colspan="8" class="empty-box">先在上方加载源 VM', html)

    def test_bulk_select_does_not_await_per_vm(self):
        html = self._html()

        self.assertIn("function addSelectedSourceServerSync(server)", html)
        self.assertIn("targets.forEach(server => {", html)
        self.assertNotIn("for (const server of targets) {\n        await setServerSelected", html)
        self.assertIn("function clearSourceSelection()", html)

    def test_excel_errors_and_template_download_hooks(self):
        html = self._html()

        self.assertIn('id="excel-template-download"', html)
        self.assertIn('id="excel-errors"', html)
        self.assertIn("function reportExcelErrors(errors)", html)


class BulkSelectScopeRenderTest(unittest.TestCase):
    """「全选」必须覆盖整个源项目、范围显式，且勾选不能被轮询重绘清空。"""

    def setUp(self):
        self.client = app_module.app.test_client()

    def _html(self) -> str:
        return self.client.get("/").get_data(as_text=True)

    def test_select_all_completes_partially_loaded_list(self):
        html = self._html()

        # 只加载了一页时点「全选」，应先把剩余清单补拉完再勾选。
        self.assertIn("function sourceScopeNarrowed()", html)
        self.assertIn("function completeSourceServerList()", html)
        self.assertIn("state.sourceServersNextMarker && !sourceScopeNarrowed()", html)
        self.assertIn("await completeSourceServerList();", html)
        # 服务端单次有台数上限：撞到上限后要按游标继续追加。
        self.assertIn("all: fetchAll,\n            marker: rebuilt ? '' : (state.sourceServersNextMarker || '')", html)
        self.assertIn("await loadSourceServers(false, { all: true, append: true });", html)

    def test_filter_options_sync_back_to_state(self):
        html = self._html()

        # 下拉重建后，旧值在新清单里不存在时必须回落成"不过滤"并回读 state，
        # 否则界面显示"全部 AZ…"，内部仍按旧值过滤，全选就什么都勾不上。
        self.assertIn("sel.value = options.indexOf(current) >= 0 ? current : '';", html)
        self.assertIn("readVmFilters();\n}\n\nfunction readVmFilters()", html)

    def test_select_all_reports_its_scope(self):
        html = self._html()

        self.assertIn("勾选当前筛选结果（' + pending + ' 台）", html)
        self.assertIn("已勾选当前结果的 ' + targets.length + ' 台；源项目还有更多 VM 未加载", html)

    def test_list_merge_dedupes_by_server_id(self):
        html = self._html()

        self.assertIn("function mergeSourceServers(existing, incoming)", html)
        self.assertIn("mergeSourceServers(state.sourceServers, data.servers || [])", html)

    def test_select_all_ticks_boxes_before_fetching_networks(self):
        html = self._html()

        # 取网卡信息要几秒，勾选状态不该等它：先把整表勾上（网卡列转「获取中…」），
        # 再 await 取数并补一遍。反过来先 await 再重绘，几百台时复选框会晚几秒才变勾。
        self.assertIn("function markSourceNetPending(pending)", html)
        self.assertIn(
            "markSourceNetPending(true);\n    renderSourceServers();\n    let missing = 0;",
            html,
        )
        self.assertIn("markSourceNetPending(true);\n    updateSourceRow(server);", html)
        self.assertIn("function setServerSelected(server, checked)", html)

    def test_job_vm_selection_survives_poll_rerender(self):
        html = self._html()

        # 作业详情每 3 秒轮询重绘 VM 表，勾选必须存在 state 里，重绘后回填。
        self.assertIn("function vmCheckedNames()", html)
        self.assertIn("ck.checked = checked.has(vm.name);", html)
        self.assertIn("ck.addEventListener('change', () => setVmChecked(vm.name, ck.checked));", html)
        self.assertIn("const names = Array.from(vmCheckedNames());", html)
        self.assertNotIn("$$('#vm-rows .vm-ck:checked')", html)


class PlanPreviewRenderTest(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()

    def _html(self) -> str:
        return self.client.get("/").get_data(as_text=True)

    def test_plan_preview_shows_pool_footprint(self):
        html = self._html()

        self.assertIn('id="plan-preview"', html)
        self.assertIn('id="relay-pool-hint"', html)
        self.assertIn("function renderPlanPreview()", html)
        self.assertIn("峰值并发盘数 ≈", html)
        self.assertIn("按需扩到并发上限", html)


class StrategyTemplateRemovalTest(unittest.TestCase):
    """策略模板已下线：前端入口、规则映射与三个后端接口都不该再存在。"""

    def setUp(self):
        self.client = app_module.app.test_client()

    def test_policy_endpoints_are_gone(self):
        self.assertEqual(self.client.get("/api/policies").status_code, 404)
        self.assertEqual(self.client.post("/api/policies", json={}).status_code, 404)
        self.assertEqual(self.client.delete("/api/policies/whatever").status_code, 404)

    def test_frontend_surface_is_removed(self):
        html = self.client.get("/").get_data(as_text=True)

        for selector in ('policy-select', 'policy-apply', 'policy-save',
                         'policy-delete', 'policy-rules-body', 'policy-rule-apply'):
            self.assertNotIn(f'id="{selector}"', html)
        for snippet in ('function ruleMatches(', 'function applyRulesToPlan(',
                        'function updateRuleHits(', 'POLICY_PARAM_FIELDS',
                        '/api/policies'):
            self.assertNotIn(snippet, html)


class RelayQueueRenderTest(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()

    def _html(self) -> str:
        return self.client.get("/").get_data(as_text=True)

    def test_slot_wait_table_and_retry_all_button(self):
        html = self._html()

        self.assertIn('id="relay-slot-waits"', html)
        self.assertIn('id="relay-retry-all"', html)
        self.assertIn("function relaySlotWaits(relay)", html)
        self.assertIn("function retryAllFailedDisks(buttonId)", html)
        self.assertIn("formatDuration(item.waited || 0)", html)

    def test_job_progress_report_card(self):
        html = self._html()

        self.assertIn('id="relay-report"', html)
        self.assertIn("function jobProgressReport(relay, diskRows, vms)", html)
        self.assertIn("完成度 ", html)
