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
