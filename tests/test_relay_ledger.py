import json
import os
import tempfile
import unittest
from pathlib import Path

from relay_ledger import Ledger, VolumeTaskRecord, set_phase


class LedgerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "relay-ledger-job-1.json"

    def tearDown(self):
        self.tmp.cleanup()

    def test_upsert_then_reload_roundtrips(self):
        ledger = Ledger.load(self.path)
        ledger.upsert(
            VolumeTaskRecord(
                job_id="job-1",
                vm_id="vm-1",
                volume_id="vol-1",
                phase="copying",
                copied_bytes=4096,
            )
        )
        ledger.save()

        record = Ledger.load(self.path).get("job-1", "vol-1")

        self.assertEqual(record.phase, "copying")
        self.assertEqual(record.copied_bytes, 4096)

    def test_ledger_persists_skipped_bytes(self):
        ledger = Ledger.load(self.path)
        ledger.upsert(
            VolumeTaskRecord(
                job_id="job-1",
                vm_id="vm-1",
                volume_id="vol-1",
                phase="copying",
                copied_bytes=4096,
                total_bytes=8192,
                skipped_bytes=2048,
            )
        )
        ledger.save()

        record = Ledger.load(self.path).get("job-1", "vol-1")

        self.assertEqual(record.total_bytes, 8192)
        self.assertEqual(record.skipped_bytes, 2048)

    def test_load_missing_file_returns_empty_ledger(self):
        self.assertEqual(Ledger.load(self.path).all(), [])

    def test_save_sets_0600_permissions(self):
        ledger = Ledger.load(self.path)
        ledger.upsert(
            VolumeTaskRecord(job_id="job-1", vm_id="vm-1", volume_id="vol-1")
        )
        ledger.save()

        self.assertEqual(os.stat(self.path).st_mode & 0o777, 0o600)

    def test_upsert_updates_existing_record(self):
        ledger = Ledger.load(self.path)
        ledger.upsert(
            VolumeTaskRecord(job_id="job-1", vm_id="vm-1", volume_id="vol-1")
        )
        ledger.upsert(
            VolumeTaskRecord(
                job_id="job-1", vm_id="vm-1", volume_id="vol-1", phase="done"
            )
        )

        self.assertEqual(len(ledger.all()), 1)
        self.assertEqual(ledger.get("job-1", "vol-1").phase, "done")

    def test_save_leaves_no_temp_file(self):
        ledger = Ledger.load(self.path)
        ledger.upsert(
            VolumeTaskRecord(job_id="job-1", vm_id="vm-1", volume_id="vol-1")
        )
        ledger.save()
        ledger.save()

        leftovers = [
            path.name for path in self.path.parent.iterdir() if path.name != self.path.name
        ]
        self.assertEqual(leftovers, [])

    def test_reload_tolerates_unknown_future_fields(self):
        self.path.write_text(
            json.dumps(
                {
                    "records": [
                        {
                            "job_id": "job-1",
                            "vm_id": "vm-1",
                            "volume_id": "vol-1",
                            "future_field": "ignored",
                        }
                    ]
                }
            )
        )

        self.assertEqual(Ledger.load(self.path).get("job-1", "vol-1").phase, "queued")

    def test_concurrent_upsert_and_save_keeps_every_record(self):
        """并发准备（快照/派生）时多线程同时写台账，不能丢记录或写坏文件。"""
        import threading

        ledger = Ledger.load(self.path)
        count = 16
        start = threading.Barrier(count)

        def worker(index):
            start.wait(timeout=5)
            for _ in range(5):
                ledger.upsert(
                    VolumeTaskRecord(
                        job_id="job-1",
                        vm_id=f"vm-{index}",
                        volume_id=f"vol-{index}",
                        phase="cloning",
                    )
                )
                ledger.save()
                # 页面轮询会在同一时刻读台账
                ledger.all()

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        self.assertEqual(len(ledger.all()), count)
        self.assertEqual(len(Ledger.load(self.path).all()), count)


class LedgerPhaseSinceTest(unittest.TestCase):
    """阶段起点：``phase_since`` 只在换阶段时刷新，``updated_at`` 另行服务对账。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "relay-ledger-job-1.json"

    def tearDown(self):
        self.tmp.cleanup()

    def test_set_phase_stamps_only_on_change(self):
        record = VolumeTaskRecord(
            job_id="job-1", vm_id="vm-1", volume_id="vol-1", phase="queued"
        )

        set_phase(record, "snapshotting", now=100.0)
        self.assertEqual(record.phase_since, 100.0)

        # 同一个阶段再切一次（长等待里的 touch 就是这种调用）不能重置起点，
        # 否则「打快照 3 小时」会被显示成「已等待 ≤60s」。
        set_phase(record, "snapshotting", now=160.0)
        self.assertEqual(record.phase_since, 100.0)

        set_phase(record, "cloning", now=200.0)
        self.assertEqual(record.phase_since, 200.0)

    def test_phase_since_roundtrips(self):
        ledger = Ledger.load(self.path)
        record = VolumeTaskRecord(
            job_id="job-1", vm_id="vm-1", volume_id="vol-1", phase="queued"
        )
        set_phase(record, "cloning", now=123.5)
        ledger.upsert(record)
        ledger.save()

        restored = Ledger.load(self.path).get("job-1", "vol-1")

        self.assertEqual(restored.phase, "cloning")
        self.assertEqual(restored.phase_since, 123.5)

    def test_old_ledger_without_phase_since_loads_with_default(self):
        """升级前落盘的台账没有 phase_since：读成 0，由下一次 _save 补上。"""
        payload = {
            "records": [
                {
                    "job_id": "job-1",
                    "vm_id": "vm-1",
                    "volume_id": "vol-1",
                    "phase": "snapshotting",
                    "updated_at": 1000.0,
                }
            ]
        }
        with open(self.path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)

        record = Ledger.load(self.path).get("job-1", "vol-1")

        self.assertEqual(record.phase, "snapshotting")
        self.assertEqual(record.phase_since, 0.0)
