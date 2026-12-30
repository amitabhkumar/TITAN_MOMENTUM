"""Synthetic dates and UI responses. No network."""
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, call, patch

from titan.ingest import bse_data as data
from titan.ingest.partial_announcements import read_partial

DAY = "2025-10-09"
START = datetime.fromisoformat(DAY + "T15:00:00+05:30")
UI = "https://www.bseindia.com/corporates/ann.html"
END = START + timedelta(minutes=9)


class PlannedReturn(TestCase):
    def exercise(self, counts=(148, 149, 149, 151, 151), fault=None):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.client = Mock()
        self.seen = []
        self.group = dict(date=DAY)
        self.m = dict(source_url=UI, dataset="announcements", status="FAILED", coverage="UNVERIFIED",
                      page_http_status=200, started_at=START.isoformat(), finished_at=END.isoformat(),
                      requested_report_date=DAY, response_clock="RESPONSE_AND_BODY_V1", exports=[],
                      access_errors=[], responses=[], daily_reconciliation=[self.group])

        def save(name, obj):
            raw = json.dumps(obj).encode()
            (self.root / name).write_bytes(raw)
            return dict(file=name, sha256=sha256(raw).hexdigest(), bytes=len(raw))

        def fetch(page, start, end, dest, group, n, label, *, backward):
            i = len(self.seen)
            self.seen.append(n)
            count = counts[i]
            lo = 50 * (n - 1) + max(counts) - count
            rows = [dict(NEWSID=f"test-{j}", SCRIP_CD=123456, NEWSSUB=f"Subject {j}", NEWS_DT=DAY,
                         DissemDT=(START - timedelta(seconds=j)).replace(tzinfo=None).isoformat())
                    for j in range(lo + 1, min(lo + 50, max(counts)) + 1)]
            obj = dict(Table=rows, Table1=[dict(ROWCNT=count)])
            url = ("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                   f"?pageno={n}&strCat=-1&strPrevDate=20251009&strScrip=&strSearch=P"
                   "&strToDate=20251009&strType=C&subcategory=-1")
            when = START + timedelta(minutes=i+1)
            src = save(label + ".json", obj)
            rec = dict(**src, page_number=n, official_rows=count, backward=backward, http_status=200,
                       url=url, retrieved_at=when.isoformat(),
                       after_dom=save(label + "_after_dom.json", dict(url=UI, text="Observed")))
            if fault and i == 3:
                rec.update(fault)
            group["requests"].append(rec)
            self.m["responses"].append(dict(**src, url=url, http_status=200, method="GET",
                                            content_type="application/json",
                                            response_observed_at=(when-timedelta(seconds=2)).isoformat(),
                                            retrieved_at=(when-timedelta(seconds=1)).isoformat()))
            expected = group.setdefault("expected_rows", count)
            data.observe_announcement_count(group, n, backward, count, expected)
            return obj

        with patch.object(data, "announcement_ui_response", side_effect=fetch):
            with self.assertRaises(ValueError) as err:
                data.announcement_day(self.client, DAY, self.root, self.group)
        self.assertNotIn("status", self.group)
        self.m["error"] = "ValueError: " + str(err.exception)

    def read(self):
        (self.root / "manifest.json").write_text(json.dumps(self.m))
        return read_partial(self.root, DAY, END)

    def test_first_turn_never_grows_and_all_flags_stay_negative(self):
        self.exercise()
        self.assertEqual(self.seen, [1, 2, 3, 2, 1])
        self.assertEqual(self.client.wait_for_timeout.call_args_list, [call(data.BSE_PACING_MS)] * 4)
        self.assertEqual((self.group["expected_rows"], self.group["return_boundary_high"]), (149, 151))
        out = self.read()
        self.assertEqual(len(out["rows"]), 151)
        self.assertEqual(out["unobserved_positions"], [])
        self.assertEqual(out["status"], "PARTIAL")
        self.assertFalse(any(out[k] for k in ("coverage_complete", "publishable", "forecast_credit",
                                              "trade_clearance", "watermark_advance")))

    def test_excess_growth_outward_growth_denial_and_unproved_page_stop(self):
        for counts, fault, at in [
            ((148, 151, 151), None, 2), ((148, 149, 149, 198), None, 4),
            ((148, 149, 149, 151), {"http_status": 403}, 4),
            ((148, 149, 149, 151), {"sha256": ""}, 4),
            ((148, 149, 149, 151), {"page_number": 1}, 4),
            ((148, 149, 149, 151, 149), None, 5),
        ]:
            with self.subTest(counts=counts, fault=fault):
                self.exercise(counts, fault)
                self.assertEqual(len(self.seen), at)
                with self.assertRaises(ValueError):
                    self.read()

    def test_incomplete_or_edited_return_stays_ineligible(self):
        self.exercise()
        for field, value in (("return_boundary_at", 2), ("return_boundary_high", 152),
                             ("requests", self.group["requests"][:-1])):
            with self.subTest(field=field), patch.dict(self.group, {field: value}):
                with self.assertRaises(ValueError):
                    self.read()
        (self.root / self.group["requests"][-1]["file"]).write_bytes(b"{}")
        with self.assertRaises(ValueError):
            self.read()
