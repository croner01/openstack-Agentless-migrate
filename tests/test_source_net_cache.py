"""源 VM 网卡摘要缓存：重复请求不该再打一遍源端。"""
import unittest
from unittest import mock

import app as app_module
from source_net_cache import SourceNetworkCache, source_fingerprint


class _Clock:
    """可控时钟，避免测试里 sleep。"""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class SourceNetworkCacheUnitTest(unittest.TestCase):
    def setUp(self):
        self.clock = _Clock()
        self.cache = SourceNetworkCache(60.0, 10, clock=self.clock)

    def _store(self, name="vm-a", server_id="srv-a"):
        self.cache.store("fp", {name: {"server_id": server_id, "ports": [], "volumes": []}})

    def test_store_then_lookup_hits(self):
        self._store()
        hits, misses = self.cache.lookup("fp", [("vm-a", "srv-a")])
        self.assertEqual(misses, [])
        self.assertEqual(hits["vm-a"]["server_id"], "srv-a")

    def test_lookup_miss_is_reported_for_fetching(self):
        hits, misses = self.cache.lookup("fp", [("vm-a", "srv-a")])
        self.assertEqual(hits, {})
        self.assertEqual(misses, [("vm-a", "srv-a")])

    def test_entry_expires_after_ttl(self):
        self._store()
        self.clock.advance(59.0)
        self.assertEqual(self.cache.lookup("fp", [("vm-a", "srv-a")])[1], [])
        self.clock.advance(2.0)
        self.assertEqual(
            self.cache.lookup("fp", [("vm-a", "srv-a")])[1], [("vm-a", "srv-a")]
        )

    def test_hit_works_without_server_id_in_request(self):
        """清单里没带 id 时按名字命中，不该因此漏掉缓存。"""
        self._store()
        hits, misses = self.cache.lookup("fp", [("vm-a", "")])
        self.assertEqual(misses, [])
        self.assertEqual(hits["vm-a"]["server_id"], "srv-a")

    def test_error_results_are_not_cached(self):
        """失败项必须回源重查，否则行内「重试」永远拿到同一份旧错误。"""
        self.cache.store("fp", {"vm-a": {"error": "源 VM 不存在"}})
        hits, misses = self.cache.lookup("fp", [("vm-a", "srv-a")])
        self.assertEqual(hits, {})
        self.assertEqual(misses, [("vm-a", "srv-a")])

    def test_other_project_fingerprint_does_not_hit(self):
        self._store()
        self.assertEqual(self.cache.lookup("other", [("vm-a", "srv-a")])[1],
                         [("vm-a", "srv-a")])

    def test_password_rotation_keeps_fingerprint(self):
        base = {"auth_url": "http://k/", "username": "u", "project_name": "p"}
        first = source_fingerprint(dict(base, password="old"))
        second = source_fingerprint(dict(base, password="new"))
        other = source_fingerprint(dict(base, password="old", project_name="p2"))
        self.assertEqual(first, second)
        self.assertNotEqual(first, other)

    def test_zero_ttl_disables_cache(self):
        cache = SourceNetworkCache(0.0, 10, clock=self.clock)
        cache.store("fp", {"vm-a": {"server_id": "srv-a", "ports": [], "volumes": []}})
        self.assertEqual(cache.lookup("fp", [("vm-a", "srv-a")])[1], [("vm-a", "srv-a")])

    def test_entries_are_capped(self):
        cache = SourceNetworkCache(60.0, 2, clock=self.clock)
        for index in range(5):
            cache.store("fp", {f"vm-{index}": {"server_id": f"srv-{index}", "ports": [], "volumes": []}})
            self.clock.advance(1.0)
        self.assertEqual(
            cache.lookup("fp", [("vm-0", "srv-0")])[1], [("vm-0", "srv-0")]
        )

    def test_volume_types_cached_and_expires(self):
        self.cache.store_volume_types("fp", [{"id": "t1", "name": "ceph"}])
        self.assertEqual(self.cache.lookup_volume_types("fp"), [{"id": "t1", "name": "ceph"}])
        self.clock.advance(61.0)
        self.assertIsNone(self.cache.lookup_volume_types("fp"))


class SourceVmNetworksRouteCacheTest(unittest.TestCase):
    """路由层：命中缓存就不该再建 OpenStackUtils / 再查一次源端。"""

    def setUp(self):
        self.client = app_module.app.test_client()
        self.cache = SourceNetworkCache(60.0, 100)
        patcher = mock.patch.object(app_module, "_SOURCE_NET_CACHE", self.cache)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _post(self, vm_names, server_ids, briefs=None):
        fake = mock.MagicMock()
        fake.collect_vm_network_briefs.side_effect = (
            briefs or (
                lambda names, ids: {
                    name: {"server_id": sid, "ports": [], "volumes": []}
                    for name, sid in zip(names, ids)
                }
            )
        )
        fake.list_volume_types.return_value = [{"id": "t1", "name": "ceph"}]
        payload = {
            "auth_url": "http://keystone/",
            "username": "u",
            "password": "p",
            "project_name": "proj",
            "vm_names": vm_names,
            "server_ids": server_ids,
        }
        with mock.patch.object(app_module, "OpenStackUtils", return_value=fake) as cls:
            response = self.client.post("/api/source-vm-networks", json=payload)
        return response, fake, cls

    def test_second_request_is_served_from_cache(self):
        response, fake, _cls = self._post(["vm-a"], ["srv-a"])
        self.assertEqual(response.status_code, 200)
        self.assertEqual(fake.collect_vm_network_briefs.call_count, 1)

        again, fake_again, cls_again = self._post(["vm-a"], ["srv-a"])
        self.assertEqual(again.status_code, 200)
        self.assertEqual(again.get_json()["servers"]["vm-a"]["server_id"], "srv-a")
        self.assertEqual(fake_again.collect_vm_network_briefs.call_count, 0)
        # 卷类型也走缓存，且不必为一个已缓存的请求再建连接。
        self.assertEqual(fake_again.list_volume_types.call_count, 0)
        self.assertEqual(cls_again.call_count, 0)

    def test_only_missing_vms_are_fetched(self):
        self._post(["vm-a"], ["srv-a"])
        _response, fake, _cls = self._post(["vm-a", "vm-b"], ["srv-a", "srv-b"])
        self.assertEqual(fake.collect_vm_network_briefs.call_args.args, ([
            "vm-b"], ["srv-b"]))

    def test_failed_vm_is_fetched_again(self):
        def first(names, ids):
            return {"vm-a": {"error": "源 VM 不存在"}}

        def second(names, ids):
            return {"vm-a": {"server_id": "srv-a", "ports": [], "volumes": []}}

        self._post(["vm-a"], ["srv-a"], briefs=first)
        _response, fake, _cls = self._post(["vm-a"], ["srv-a"], briefs=second)
        self.assertEqual(fake.collect_vm_network_briefs.call_count, 1)

    def test_cached_vm_is_not_returned_to_a_different_request(self):
        """只输出本次请求的 VM，别把缓存里别的 VM 混进响应。"""
        self._post(["vm-a"], ["srv-a"])
        response, fake, _cls = self._post(["vm-b"], ["srv-b"])
        self.assertEqual(list(response.get_json()["servers"]), ["vm-b"])
        self.assertEqual(fake.collect_vm_network_briefs.call_args.args, (["vm-b"], ["srv-b"]))


if __name__ == "__main__":
    unittest.main()
