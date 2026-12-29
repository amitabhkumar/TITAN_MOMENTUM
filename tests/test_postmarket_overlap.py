from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, get_ident
from unittest import TestCase
from unittest.mock import Mock, patch
from titan.ingest import postmarket_filings as pm
from titan.pipeline import filing_publication as gate


class TestPostmarketOverlap(TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name) / "staging"
        self.day = "2025-03-18"
        self.manifest = (self.root / "ingest-postmarket" / self.day / pm.ROOT
                         / "announcements" / "manifest.json")
        self.manifest.parent.mkdir(parents=True)
        self.manifest.write_text("{}")
        self.sync = Mock()
        self.raw = {name: name.encode() for name in gate.NAMES}
        self.sync._daily_snapshot = ("folder", dict(self.raw))
        self.probe = self.enterContext(patch("titan.pipeline.publication_sync.snapshot",
                                             return_value=self.raw))
        self.work = self.enterContext(patch.object(pm, "scheduled"))
        self.hold = self.enterContext(patch("titan.pipeline.withheld_review.preserve"))

    def release(self, scheduled=True, success=True, trading=True):
        gate.release(self.sync, "run-postmarket", self.root, self.day, None,
                     scheduled, success, trading)

    def test_overlap_and_both_barriers(self):
        main = get_ident()
        started, synced, done = Event(), Event(), Event()

        def collect(*args):
            self.assertNotEqual(get_ident(), main)
            self.probe.assert_called_once()
            started.set()
            self.assertTrue(synced.wait(5))
            done.set()

        def sync():
            self.assertEqual(get_ident(), main)
            self.assertTrue(started.wait(5))
            self.sync.publish_daily.assert_not_called()
            synced.set()

        self.work.side_effect = collect
        self.sync.sync_up.side_effect = sync
        self.sync.publish_daily.side_effect = lambda *_: self.assertTrue(done.is_set())
        self.release()
        self.sync.publish_daily.assert_called_once()
        self.work.assert_called_once()
        self.hold.assert_not_called()

    def test_change_holds(self):
        self.sync._daily_snapshot[1][gate.DIGEST] += b"x"
        with self.assertRaisesRegex(ValueError, "changed during"):
            self.release()
        self.hold.assert_called_once()
        self.work.assert_called_once()
        self.sync.publish_daily.assert_not_called()

    def test_capture_failure_preserves_staged(self):
        self.work.side_effect = PermissionError("denied")
        with self.assertRaises(PermissionError):
            self.release()
        self.sync.sync_up.assert_called_once()
        self.hold.assert_called_once()
        self.work.assert_called_once()
        self.sync.publish_daily.assert_not_called()

    def test_sync_failure_never_publishes(self):
        self.sync.sync_up.side_effect = OSError("quota")
        with self.assertRaises(OSError):
            self.release()
        self.work.assert_called_once()
        self.sync.publish_daily.assert_not_called()

    def test_invalid_preflight_prevents_browser(self):
        self.probe.side_effect = ValueError("unbound")
        with self.assertRaises(ValueError):
            self.release()
        self.work.assert_not_called()
        self.sync.sync_up.assert_called_once()
        self.sync.publish_daily.assert_not_called()

    def test_no_snapshot_no_release(self):
        self.sync._daily_snapshot = None
        with self.assertRaises(ValueError):
            self.release()
        self.work.assert_called_once()
        self.sync.publish_daily.assert_not_called()

    def test_upstream_failure_never_starts_worker(self):
        self.release(success=False)
        self.hold.assert_called_once()
        self.work.assert_not_called()
        self.probe.assert_not_called()
        self.sync.publish_daily.assert_not_called()

    def test_closed_and_manual_not_parallel(self):
        self.release(scheduled=False)
        self.release(trading=False)
        self.work.assert_not_called()
        self.probe.assert_not_called()
        self.assertEqual(self.sync.sync_up.call_count, 2)


class TestOriginalReuse(TestCase):
    def setUp(self):
        self.day = "2025-03-18"
        self.row = dict(news="news", code="123456", state="Listed", public=self.day + "T08:00:00+05:30",
                        attachment="notice.pdf", url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/notice.pdf")
        self.key = pm.archive.request_key(self.row)
        self.data = b"%PDF-sample"
        self.trace = dict(sha256=pm.archive.checksum(self.data))
        self.store = Mock(files={}, batch_keys=set(), isolated={})
        self.store.recovered.by_key = {self.key: ({"row":self.row}, {"id":"file"})}
        self.store.recovered.read.return_value = self.data, self.trace
        self.bundle = self.enterContext(patch.object(pm.archive, "evidence", return_value=b"bundle"))

    def run_reuse(self, clock=lambda: 0):
        rows = pm.recovery_scope([self.row], self.store, self.day)
        return pm.reuse(rows, self.store, 100, clock)

    def test_exact_stored_chain(self):
        result = self.run_reuse()
        self.assertEqual(result["pending"], [])
        self.assertIn(self.key, result["saved"])
        self.bundle.assert_called_once_with(dict(self.row, original_recovery=self.trace),
                                            self.data, deferred=False)
        self.store.put.assert_called_once_with(self.key + ".zip", b"bundle")

    def test_different_link_remains_unresolved(self):
        self.store.recovered.read.side_effect = pm.archive.RelistingConflict("different")
        result = self.run_reuse()
        self.assertEqual(result["pending"], [self.key])
        self.assertEqual(result["conflicts"][self.key], "RelistingConflict")
        self.store.put.assert_not_called()

    def test_ordinary_hold_and_previous_files_not_replaced(self):
        for name in (self.key + ".zip", "hold-" + self.key + ".json"):
            self.store.files = {name: {}}
            self.assertFalse(self.run_reuse()["saved"])
        self.store.recovered.read.assert_not_called()
        self.store.put.assert_not_called()

    def test_other_sources_and_no_matching_candidate(self):
        for attr in ("isolated", "batch_keys"):
            with patch.object(self.store, attr, {self.key}):
                self.assertFalse(self.run_reuse()["saved"])
        self.store.recovered.by_key.clear()
        self.assertFalse(self.run_reuse()["saved"])
        self.store.put.assert_not_called()

    def test_bad_bytes_do_not_get_a_second_attempt(self):
        self.store.recovered.read.return_value = b"unexpected", self.trace
        with self.assertRaises(ValueError):
            self.run_reuse()
        self.store.recovered.read.assert_called_once()
        self.store.put.assert_not_called()

    def test_deadline_before_read_or_write(self):
        self.assertEqual(self.run_reuse(lambda: 45)["stopped"], "Budget")
        self.store.recovered.read.assert_not_called()
        self.assertEqual(self.run_reuse(iter([0,65]).__next__)["stopped"], "Budget")
        self.store.put.assert_not_called()

    def test_storage_error_stops_without_duplicate(self):
        self.store.put.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            self.run_reuse()
        self.store.put.assert_called_once()

    def test_orphaned_text_is_never_proof(self):
        self.store.files[self.key + ".text.json"] = {}
        with self.assertRaises(ValueError):
            self.run_reuse()
        self.store.put.assert_not_called()

    def test_deferred_receipt_cannot_replace_existing_bytes(self):
        from io import BytesIO
        from zipfile import ZipFile
        buf = BytesIO()
        with ZipFile(buf, "w") as f:
            f.writestr("original.pdf", b"changed")
            f.writestr("receipt.json", b"{}")
        self.store.files[self.key + ".source.zip"] = {}
        self.store.read.return_value = buf.getvalue()
        with self.assertRaises(ValueError):
            self.run_reuse()
        self.store.put.assert_not_called()

    def test_invalid_original_remains_pending(self):
        self.bundle.side_effect = ValueError("invalid")
        result = self.run_reuse()
        self.assertEqual(result["pending"], [self.key])
        self.assertEqual(result["conflicts"][self.key], "ValueError")
        self.store.put.assert_not_called()

    def test_complete_deferred_pair_stays_with_inventory_gate(self):
        self.store.files = {self.key + ".source.zip": {}, self.key + ".text.json": {}}
        self.assertFalse(self.run_reuse()["saved"])
        self.store.recovered.read.assert_not_called()
        self.store.put.assert_not_called()
