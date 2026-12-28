"""Synthetic regression cases for the date selector only. No network."""
import unittest
from datetime import date
from unittest.mock import patch
from titan.storage import gdrive as gd

class EodLookbackTest(unittest.TestCase):
    def pick(self, names, *, end='2026-12-27', slots=5, special=(), provisional=(), exact=False, covered=(2026,)):
        folders = [(k, k) for k in sorted(names)]
        with patch.object(gd, 'load_exchange_calendar', return_value=({'2026-12-25':'Christmas'}, set(special), ['cal.json'])), \
             patch.object(gd, '_load_calendar_year_metadata', return_value=(set(covered), set(provisional))):
            result = gd._eod_lookback(folders, slots, date.fromisoformat(end) if end else None, exact)
        return [v[0] for v in result]

    def test_holiday_folder_cannot_displace_an_open_session(self):
        base = ['2026-12-'+str(i) for i in (18,21,22,23,24)]
        self.assertEqual(self.pick(base + ['2026-12-25','2026-12-26','2026-12-27']), base)

    def test_missing_session_is_visible_and_never_backfilled(self):
        with self.assertLogs(gd.logger, 'WARNING') as captured:
            self.assertEqual(self.pick(['2026-12-22','2026-12-23','2026-12-25'],slots=2), ['2026-12-23'])
        self.assertIn('2026-12-24', ' '.join(captured.output))

    def test_special_session_is_preserved(self):
        self.assertEqual(self.pick(['2026-12-24','2026-12-25','2026-12-26'], slots=2, special=['2026-12-26']), ['2026-12-24','2026-12-26'])

    def test_explicit_special_overrides_closure(self):
        self.assertEqual(self.pick(['2026-12-24','2026-12-25'],slots=1,special=['2026-12-25']), ['2026-12-25'])

    def test_provisional_year_preserves_unverified_source(self):
        with self.assertLogs(gd.logger,'WARNING'):
            self.assertEqual(self.pick(['2026-12-25'], slots=1, provisional=[2026]), ['2026-12-25'])

    def test_missing_year_is_not_assumed_closed(self):
        with self.assertLogs(gd.logger,'WARNING'):
            self.assertEqual(self.pick(['2026-12-25'], slots=1, covered=[]), ['2026-12-25'])

    def test_calendar_boundary_incomplete(self):
        with self.assertLogs(gd.logger,'WARNING'):
            self.assertEqual(self.pick(['2025-12-31','2026-01-01'],end='2026-01-01',slots=2), ['2025-12-31','2026-01-01'])

    def test_indices_only_bypass(self):
        self.assertEqual(self.pick(['2026-12-25'],slots=1,exact=True),['2026-12-25'])

    def test_undated_bypass(self):
        self.assertEqual(self.pick(['2026-12-24','2026-12-25'],slots=1,end=None),['2026-12-25'])

    def test_zero_lookback(self):
        self.assertEqual(self.pick(['2026-12-24'],slots=0),[])

    def test_duplicate_folders_must_not_overwrite_each_other(self):
        with self.assertRaises(ValueError):
            self.pick(['2026-12-24','2026-12-24'],slots=1)

class DeliveryPairTest(unittest.TestCase):
    def check(self, names, folders=1):
        from unittest.mock import Mock
        drive = Mock()
        drive.list_folders.return_value = [dict(name="delivery", id=str(i)) for i in range(folders)]
        drive.list_files.return_value = [dict(name=n, id=str(i)) for i, n in enumerate(names)]
        return [f["name"] for f in gd._delivery_pair(drive, "bse", date(2026, 12, 24))]

    def test_manifest_last_and_other_days_ignored(self):
        names = ["manifest.json", "00_SCBSEALL2312.zip", "00_SCBSEALL2412.zip", "response.json"]
        self.assertEqual(self.check(names), ["00_SCBSEALL2412.zip", "manifest.json"])

    def test_duplicate_file(self):
        self.assertEqual(self.check(["00_SCBSEALL2412.zip", "manifest.json", "manifest.json"]), [])

    def test_wrong_date(self):
        self.assertEqual(self.check(["00_SCBSEALL2312.zip", "manifest.json"]), [])

    def test_no_receipt(self):
        self.assertEqual(self.check(["00_SCBSEALL2412.zip"]), [])

    def test_multiple_folders(self):
        self.assertEqual(self.check(["00_SCBSEALL2412.zip", "manifest.json"], 2), [])
