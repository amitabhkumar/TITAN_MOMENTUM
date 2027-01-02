"""Saturday accepts only the last normal ETF close within the verified interval."""
from datetime import datetime, timedelta
from unittest import TestCase
from unittest.mock import patch
from titan.ingest.reference_browser import _table


class WeeklyEdition(TestCase):
    start = datetime.fromisoformat('2027-01-02T06:50:00+05:30')
    close = datetime.fromisoformat('2027-01-01T15:30:00+05:30')

    def table(self, stamp=None, start=None, **kwargs):
        return _table(['SYMBOL', 'UNDERLYING ASSET', 'CATEGORY', 'SUB-CATEGORY'],
                      ['SYN\tTest\tETF\tIndex', 'TOTAL\t\t\t'], stamp or self.close,
                      start or self.start, **kwargs)

    def test_saturday_preserves_stamp(self):
        entry = self.table(weekly_session='2027-01-02')
        self.assertEqual(entry['edition_scope'], 'PRIOR_CLOSE_EXCLUSIONS_ONLY')
        self.assertEqual(entry['as_of'], self.close.isoformat())

    def test_explicit_weekly_session_only(self):
        for args in [{}, dict(morning_session='2027-01-02'), dict(weekly_session='2027-01-01'),
                     dict(weekly_session='2027-01-02', morning_session='2027-01-02')]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                self.table(**args)

    def test_rejects_wrong_edition_and_time(self):
        for delta in (timedelta(days=-1), timedelta(seconds=-1), timedelta(hours=16)):
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                self.table(self.close + delta, weekly_session='2027-01-02')
        for shift in [timedelta(hours=2), timedelta(days=1), timedelta(days=2)]:
            now = self.start + shift
            with self.assertRaises(ValueError):
                self.table(start=now, weekly_session=now.date().isoformat())

    def test_unverified_calendar(self):
        with patch('titan.common.calendar_gate._load_calendar_year_metadata',
                   return_value=({2027}, {2027})), self.assertRaises(ValueError):
            self.table(weekly_session='2027-01-02')
