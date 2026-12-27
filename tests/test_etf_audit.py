"""Offline NSE exclusion receipts and validation. All instruments are synthetic."""
from datetime import datetime
import gzip
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as Obj
from unittest import TestCase

from titan.pipeline.etf_audit import partition
from titan.pipeline.scan_validation import screen


def digest(data):
    return sha256(data).hexdigest()


class ExclusionTest(TestCase):
    def setUp(self):
        storage = TemporaryDirectory()
        self.addCleanup(storage.cleanup)
        self.root = Path(storage.name)
        day = "2025-03-11"
        self.folder = self.root / "ingest-eod" / day
        self.staged = Obj(staging_dir=self.folder)
        self.cutoff = datetime.fromisoformat(day + "T21:00:00+05:30")
        self.history = Obj(unmatched={("FUND", "EQ"), ("STOCK", "EQ"), ("OTHER", "EQ"),
                                      ("FUND", "ST"), ("MISSING", "EQ")},
                           listings=[], signal_session=day, reference=None, gaps=[])
        self.etf = self.folder / "reference_data" / "etf_list_11032025.csv"
        self.master = self.folder / "nse_reports" / "NSE_CM_security_11032025.csv.gz"
        for f in (self.etf, self.master):
            f.parent.mkdir(parents=True)
        data = b"SYMBOL,SECURITY_NAME\nFUND,Fund unit\nSTOCK,Conflicting\nMISSING,Absent\n"
        self.etf.write_bytes(data)
        body = (b"TckrSymb,SctySrs,ISIN\nFUND,EQ,INF000A01011\nSTOCK,EQ,INE001A01014\n"
                b"OTHER,EQ,INF003A01011\nFUND,ST,INF002A01011\n")
        raw = gzip.compress(body)
        self.master.write_bytes(raw)
        self.master_rec = dict(filename=self.master.name, rows=4, file_date=day, bytes=len(raw),
                               status="VALIDATED_DOWNLOAD", csv_bytes=len(body), sha256=digest(raw),
                               csv_sha256=digest(body), retrieved_at=day + "T19:30:00+05:30",
                               source_url="https://nsearchives.nseindia.in/content/cm/" + self.master.name)
        self.rec = dict(status="ok", method="NSE_VISIBLE_PAGE", file=self.etf.name, rows=3,
                        source_url="https://www.nseindia.in/market-data/exchange-traded-funds-etf",
                        edition_scope="SAME_DAY", as_of=day + "T16:00:00+05:30", sha256=digest(data))
        ref = dict(generated_at_ist=day + "T19:00:00+05:30", fetches=dict(etf_list=self.rec))
        nse = dict(report_date=day, datasets=[self.master_rec])
        self.meta = dict(job="ingest-eod", date_tag=day, finished_at_ist=day + "T20:00:00+05:30",
                         steps=dict(nse_reports=dict(manifest=nse), reference_data=dict(manifest=ref)))

    def check_partition(self, expected):
        (self.folder / "ingest_summary.json").write_text(json.dumps(self.meta))
        before = set(self.history.unmatched)
        excluded, rec = partition(self.staged, self.history, self.cutoff)
        self.assertEqual(excluded, expected)
        self.assertEqual(rec["remaining"] + len(rec["excluded"]), len(before))
        self.assertEqual(self.history.unmatched, before)
        _, result = screen(self.history, None, excluded_etfs=excluded)
        self.assertEqual(result["unmatched_symbols"], sorted("/".join(k) for k in before - expected))
        self.assertEqual(result["verified"], 0)
        return rec

    def test_requires_agreement_and_exact_series(self):
        rec = self.check_partition({("FUND", "EQ")})
        self.assertEqual(rec["excluded"], ["FUND/EQ"])
        self.assertEqual(rec["master_sha256"], self.master_rec["sha256"])

    def test_prior_day_morning_reuses_dated_pair(self):
        self.staged.staging_dir = self.root / "ingest-morning" / "2025-03-12"
        self.cutoff = datetime.fromisoformat("2025-03-12T08:00:00+05:30")
        self.check_partition({("FUND", "EQ")})

    def test_other_day_is_unverified(self):
        self.history.signal_session = "2025-03-10"
        self.assertEqual(self.check_partition(set())["status"], "UNVERIFIED")

    def test_equity_conflict(self):
        self.history.listings = [Obj(security=Obj(exchange="NSE", ticker="FUND"))]
        self.assertEqual(partition(self.staged, self.history, self.cutoff)[0], set())
        (self.folder / "ingest_summary.json").write_text(json.dumps(self.meta))
        self.assertEqual(partition(self.staged, self.history, self.cutoff)[0], set())

    def test_missing_master(self):
        self.master.unlink()
        self.check_partition(set())

    def test_stale_future_invalid_and_conflicting_receipts(self):
        for field, bad in (("rows", 4), ("sha256", "0"*64), ("method", "other"),
                           ("as_of", "2025-03-10T16:00:00+05:30"), ("as_of", "2025-03-11T21:30:00+05:30"),
                           ("source_url", "https://invalid.example/"), ("status", "failed")):
            with self.subTest(field=field):
                old = self.rec[field]
                self.rec[field] = bad
                self.check_partition(set())
                self.rec[field] = old

    def test_mismatched_master(self):
        self.master_rec["sha256"] = "2"*64
        self.check_partition(set())

    def test_late_receipt(self):
        self.meta["finished_at_ist"] = "2025-03-11T21:01:00+05:30"
        self.check_partition(set())

    def test_duplicate_symbol(self):
        raw = self.etf.read_bytes() + b"FUND,Duplicate\n"
        self.etf.write_bytes(raw)
        self.rec.update(rows=4, sha256=digest(raw))
        self.check_partition(set())
