"""Synthetic two-page moving window. No browser, cloud or publication."""
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from titan.ingest.partial_announcements import read_partial


DAY = "2025-09-23"
START = datetime.fromisoformat(DAY + "T16:00:00+05:30")
END = START + timedelta(minutes=5)
UI = "https://www.bseindia.com/corporates/ann.html"


class PartialAnnouncements(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.m = dict(dataset="announcements", coverage="UNVERIFIED", status="FAILED",
                      error="ValueError: Unobserved announcement position",
                      response_clock="RESPONSE_AND_BODY_V1", source_url=UI, page_http_status=200,
                      requested_report_date=DAY, started_at=START.isoformat(), finished_at=END.isoformat(),
                      access_errors=[], exports=[], responses=[],
                      daily_reconciliation=[dict(date=DAY, expected_rows=52, requests=[])])
        self.requests = self.m["daily_reconciliation"][0]["requests"]
        for i, (n, count, lo, hi) in enumerate([(1, 51, 0, 50), (2, 52, 49, 51), (1, 51, 0, 50)]):
            name = DAY + ("_ann_recheck_" if i == 2 else "_ann_page_") + f"{n:03d}"
            rows = [dict(NEWSID=f"item-{j}", SCRIP_CD=123456, NEWSSUB=f"Notice {j}",
                         NEWS_DT=DAY, DissemDT=(START - timedelta(seconds=j+1)).replace(tzinfo=None).isoformat())
                    for j in range(lo, hi)]
            url = ("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                   f"?pageno={n}&strCat=-1&strPrevDate=20250923&strScrip=&strSearch=P"
                   "&strToDate=20250923&strType=C&subcategory=-1")
            when = START + timedelta(minutes=i+1)
            self.requests.append(dict(page_number=n, official_rows=count, backward=i == 2,
                                      http_status=200, url=url, retrieved_at=when.isoformat(),
                                      after_dom=self.save(name + "_after_dom.json", dict(url=UI, text="Data"))))
            self.m["responses"].append(dict(url=url, http_status=200, method="GET", content_type="application/json",
                                            response_observed_at=(when-timedelta(seconds=2)).isoformat(),
                                            retrieved_at=(when-timedelta(seconds=1)).isoformat()))
            self.page(i, name + ".json", dict(Table=rows, Table1=[dict(ROWCNT=count)]))

    def save(self, name, obj):
        raw = json.dumps(obj).encode()
        (self.root / name).write_bytes(raw)
        return dict(file=name, sha256=sha256(raw).hexdigest(), bytes=len(raw))

    def page(self, i, name, obj):
        ref = self.save(name, obj)
        self.requests[i].update(ref)
        self.m["responses"][i].update(ref)

    def read(self, when=END):
        self.save("manifest.json", self.m)
        return read_partial(self.root, DAY, when)

    def test_preserve_observations_and_explicit_gaps(self):
        v = self.read()
        self.assertEqual(v["status"], "PARTIAL")
        self.assertEqual(v["unobserved_positions"], [1])
        self.assertEqual((len(v["rows"]), v["reported_peak"]), (51, 52))
        self.assertFalse(v["quarantined"])
        self.assertFalse(any(v[k] for k in ("publishable", "forecast_credit", "trade_clearance", "watermark_advance")))
        self.assertEqual(v["retrieved_at"]["item-49"], self.requests[0]["retrieved_at"])
        self.assertEqual(v["page_hash"]["item-50"], self.requests[1]["sha256"])
        self.assertEqual(v["rows"][0], json.loads((self.root / self.requests[0]["file"]).read_bytes())["Table"][0])

    def test_contradictory_facts_cannot_participate(self):
        name = self.requests[2]["file"]
        data = json.loads((self.root / name).read_bytes())
        data["Table"][0]["SCRIP_CD"] = 654321
        data["Table"][1]["DissemDT"] = DAY + "T18:00:00"
        data["Table"][2]["NEWSID"] = "replacement"
        self.page(2, name, data)
        v = self.read()
        self.assertEqual(set(v["quarantined"]), {"item-0", "item-1", "item-2", "replacement"})
        self.assertEqual(len(v["rows"]), 48)
        self.assertFalse(set(v["quarantined"]) & set(v["retrieved_at"]))

    def test_no_early_or_naive_cutoff(self):
        for when in (END - timedelta(seconds=1), END.replace(tzinfo=None)):
            with self.assertRaises(ValueError):
                self.read(when)

    def test_tampered_source_or_dom(self):
        for ref in (self.requests[0], self.requests[1]["after_dom"]):
            p = self.root / ref["file"]
            saved = p.read_bytes()
            p.write_bytes(saved + b" ")
            with self.assertRaises(ValueError):
                self.read()
            p.write_bytes(saved)

    def test_invalid_receipt_or_denial(self):
        for obj, k, value in (
                (self.m, "dataset", "quotes"), (self.m, "status", "VALIDATED_DATED_RECORDS"),
                (self.m, "error", "unknown"), (self.m, "access_errors", ["Blocked"]),
                (self.m, "page_http_status", 403), (self.requests[1], "http_status", 401),
                (self.requests[0], "url", "https://example.invalid/"),
                (self.requests[0], "file", "../wrong.json"),
                (self.requests[1], "retrieved_at", START.isoformat()),
                (self.requests[2], "backward", False), (self.m["responses"][0], "http_status", 429),
                (self.m["responses"][0], "sha256", "0" * 64)):
            old = obj[k]
            obj[k] = value
            with self.subTest(field=k), self.assertRaises(ValueError):
                self.read()
            obj[k] = old

    def test_missing_page_or_count_disagreement(self):
        self.requests[1]["official_rows"] = 51
        with self.assertRaises(ValueError):
            self.read()
        self.requests[1]["official_rows"] = 52
        self.requests.pop()
        with self.assertRaises(ValueError):
            self.read()

    def crossing(self):
        self.requests.clear()
        self.m["responses"].clear()
        self.m["error"] = "ValueError: Unbounded or unverified announcement ROWCNT"
        self.m["daily_reconciliation"][0].update(expected_rows=149, first_page_rows=50)
        for i, (n, count) in enumerate(((1, 148), (2, 149), (3, 149), (2, 151))):
            backward = i == 3
            name = DAY + ("_ann_recheck_" if backward else "_ann_page_") + f"{n:03d}"
            lo = 50 * (n - 1) + 151 - count
            rows = [dict(NEWSID=f"notice-{j}", SCRIP_CD=123456, NEWSSUB=f"Subject {j}",
                         NEWS_DT=DAY, DissemDT=(START - timedelta(seconds=j)).replace(tzinfo=None).isoformat())
                    for j in range(lo + 1, min(lo + 50, 151) + 1)]
            url = ("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                   f"?pageno={n}&strCat=-1&strPrevDate=20250923&strScrip=&strSearch=P"
                   "&strToDate=20250923&strType=C&subcategory=-1")
            when = START + timedelta(minutes=i+1)
            self.requests.append(dict(page_number=n, official_rows=count, backward=backward,
                                      http_status=200, url=url, retrieved_at=when.isoformat(),
                                      after_dom=self.save(name + "_after_dom.json", dict(url=UI, text="Observed"))))
            self.m["responses"].append(dict(url=url, http_status=200, method="GET", content_type="application/json",
                                            response_observed_at=(when-timedelta(seconds=2)).isoformat(),
                                            retrieved_at=(when-timedelta(seconds=1)).isoformat()))
            self.page(i, name + ".json", dict(Table=rows, Table1=[dict(ROWCNT=count)]))

    def test_return_crossing_retains_individual_rows_only(self):
        self.crossing()
        out = self.read()
        self.assertEqual(out["status"], "PARTIAL")
        self.assertEqual(out["page_counts"], [148, 149, 149, 151])
        self.assertEqual(out["unobserved_positions"], [1, 2, 3])
        self.assertEqual(len(out["rows"]), 148)
        self.assertFalse(any(out[k] for k in ("coverage_complete", "publishable", "forecast_credit",
                                               "trade_clearance", "watermark_advance")))

    def test_return_crossing_requires_exact_receipts_and_bound(self):
        self.crossing()
        group = self.m["daily_reconciliation"][0]
        last = self.requests[-1]
        for obj, field, v in (
            (self.m, "error", "ValueError: Unobserved announcement position"),
            (group, "expected_rows", 151), (group, "first_page_rows", 49),
            (last, "official_rows", 149), (last, "official_rows", 152),
            (last, "official_rows", 199), (last, "official_rows", 201),
            (last, "page_number", 1), (last, "backward", False),
            (self.requests[2], "official_rows", 151),
            (self.m["responses"][-1], "sha256", "a" * 64),
            (self.m["responses"][-1], "http_status", 429),
            (last["after_dom"], "bytes", 1),
        ):
            old = obj[field]
            obj[field] = v
            with self.subTest(field=field, v=v), self.assertRaises(ValueError):
                self.read()
            obj[field] = old
        self.requests.pop()
        with self.assertRaises(ValueError):
            self.read()

    def test_crossing_does_not_promote_changed_facts(self):
        self.crossing()
        name = self.requests[-1]["file"]
        data = json.loads((self.root / name).read_bytes())
        data["Table"][0]["ATTACHMENTNAME"] = "changed.pdf"
        self.page(3, name, data)
        out = self.read()
        self.assertEqual(out["quarantined"], {"notice-51": "contradictory disclosure"})
        self.assertNotIn("notice-51", out["retrieved_at"])
        self.assertEqual(len(out["rows"]), 147)
