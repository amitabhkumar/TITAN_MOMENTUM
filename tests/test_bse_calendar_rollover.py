"""No browser or network. Calendar inputs and corruption cases are synthetic."""
import json
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.ingest import bse_bhavcopy as bh, bse_data as b

DAY = "2026-12-31"
SOURCE = b.ROOT + b.SOURCES["calendar"][0]
CAL = Path(b.__file__).resolve().parents[1] / "calendars"


def fake_table():
    dates = json.loads((CAL/"nse_bse_2027.json").read_bytes())["holidays"]
    rows = [["Sr. No.", "Holidays", "Date", "Day"]]
    for i, iso in enumerate(dates, 1):
        day = date.fromisoformat(iso)
        rows.append([str(i), "Example", day.strftime("%d-%b-%y"), day.strftime("%A")])
    return dict(caption="Trading Holidays for 2027 - Equity Segment, Equity Derivative Segment.", rows=rows)


def adapt(tables, day=DAY, stop=None, source=SOURCE, **overrides):
    result = dict(source_url=SOURCE, started_at=day+"T20:45:00+05:30", requested_report_date=day,
                  page_http_status=200, access_errors=[])
    result.update(overrides)
    page = Mock(url=source)
    page.locator.return_value.evaluate_all.return_value = tables
    with TemporaryDirectory() as tmp, patch.object(b, "now", return_value=stop or day+"T20:46:00+05:30"), \
            patch.object(b, "snapshot_page", return_value=dict(text="",links=[])):
        b.adapt(None, page, "calendar", day, Path(tmp), [], result)
        rows = json.loads((Path(tmp)/"equity_holidays.json").read_text())
        return result, rows


class RolloverTests(TestCase):
    def test_only_previous_reviewed_year_used(self):
        result, rows = adapt([fake_table()])
        self.assertEqual(result["status"], "NEXT_YEAR_TABLE_ONLY")
        self.assertNotIn(result["status"], b.VALIDATED_STATUSES)
        r = result["calendar_rollover"]
        self.assertEqual(sorted(r["editions"]), ["2026", "2027"])
        self.assertEqual(len(r["live_table"]["sha256"]), 64)
        self.assertEqual({x["date"][:4] for x in rows}, {"2027"})
        self.assertEqual({x[:4] for x in r["requested_holidays"]}, {"2026"})
        holidays = set(map(date.fromisoformat, r["requested_holidays"]))
        special = set(map(date.fromisoformat, r["special_sessions"]))
        bh._apply_pending_sessions(r, holidays, special)
        for text, expected in (("2026-12-31T20:45",DAY), ("2026-12-31T07:20","2026-12-30")):
            self.assertEqual(bh.targets(datetime.fromisoformat(text+"+05:30"), None, holidays, {2026}, special),
                             [date.fromisoformat(expected)])

    def test_current_table_unchanged(self):
        result, rows = adapt([fake_table()],day="2027-01-01")
        self.assertEqual(result["status"],"VALIDATED_DATED_RECORDS")
        self.assertNotIn("calendar_rollover", result)
        self.assertEqual(len(rows), 10)

    def test_reject_bad_rows(self):
        for fault in ("short","duplicate","mixed","weekday","date","caption","serial","ambiguous","empty"):
            table = fake_table()
            rows = table["rows"]
            if fault == "short": rows.pop()
            if fault == "duplicate": rows[2][2:] = rows[1][2:]
            if fault == "mixed": rows[1][2:] = ["31-Dec-26","Thursday"]
            if fault == "weekday": rows[1][3] = "Thursday"
            if fault == "date": rows[1][2:] = ["25-Jan-27","Monday"]
            if fault == "caption": table["caption"] = table["caption"].replace("2027","2026")
            if fault == "serial": rows[1][0] = "5"
            if fault == "empty": rows[1:] = []
            with self.subTest(fault=fault), self.assertRaises(ValueError):
                adapt([table,table] if fault=="ambiguous" else [table])

    def test_require_bound_official_evidence(self):
        for error in (dict(day="2026-12-24"), dict(day="2025-12-31"),
                      dict(stop="2027-01-01T00:00:00+05:30"), dict(started_at="2026-12-31T22:00:00+05:30"),
                      dict(started_at="2026-12-31T20:45:00"), dict(requested_report_date="2026-12-30"),
                      dict(page_http_status=403), dict(access_errors=[{"status":429}]),
                      dict(source="https://example.org/calendar")):
            with self.subTest(case=error), self.assertRaises(ValueError):
                adapt([fake_table()],**error)

    def test_require_both_unchanged_editions(self):
        for year in (2026,2027):
            with self.subTest(year=year), patch.dict(b._ROLLOVER_PINS,{year:"0"*64}), self.assertRaises(ValueError):
                adapt([fake_table()])
