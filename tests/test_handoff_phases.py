"""Check evidence boundaries on successful and withheld post-market paths."""
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.pipeline import filing_publication as handoff


class PhaseTests(TestCase):
    def test_sync_and_publication_are_distinct(self):
        sync = Mock()
        with self.assertLogs(handoff.__name__, "INFO") as log:
            handoff.release(sync, "run-postmarket", None, None, None, True, True, True)
        self.assertEqual(len(log.output),2)
        self.assertIn("phase=sync returned=True",log.output[0])
        self.assertIn("phase=publication returned=True",log.output[1])
        sync.sync_up.assert_called_once()
        sync.publish_daily.assert_called_once()

    def test_failure_never_releases_or_repeats(self):
        sync = Mock()
        sync.publish_daily.side_effect = ValueError("withheld")
        with self.assertLogs(handoff.__name__, "INFO") as log, \
                patch("titan.pipeline.withheld_review.preserve") as keep:
            with self.assertRaisesRegex(ValueError,"withheld"):
                handoff.release(sync, "run-postmarket", None, None, None, True, True, True)
        self.assertIn("phase=publication returned=False",log.output[1])
        self.assertIn("phase=preserve_failure",log.output[2])
        keep.assert_called_once()
        sync.publish_daily.assert_called_once()
        sync.sync_up.assert_called_once()

    def test_staging_failure_cannot_start_publication(self):
        sync = Mock()
        sync.sync_up.side_effect = OSError
        with self.assertLogs(handoff.__name__, "INFO") as log, self.assertRaises(OSError):
            handoff.release(sync, "run-postmarket", None, None, None, True, True, True)
        self.assertIn("phase=sync returned=False",log.output[0])
        sync.publish_daily.assert_not_called()
