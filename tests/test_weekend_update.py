"""Offline tests for a closed Saturday. No cloud accounts or current clocks."""
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from titan.pipeline import weekend_update as w


FRI = "2026-12-18"
SAT = "2026-12-19"
AT = w.stamp(SAT+"T08:00:00+05:30")


def folder(path, day, weekly):
    path.mkdir()
    ref = path / "reference_data"
    ref.mkdir()
    raw = b"SYMBOL,SERIES,ISIN NUMBER\nEX,EQ,INE001A01001\n"
    (ref / "EQUITY_L.csv").write_bytes(raw)
    started = day + ("T06:50:00+05:30" if weekly else "T20:00:00+05:30")
    finished = day + ("T06:55:00+05:30" if weekly else "T21:00:00+05:30")
    roster = dict(file="EQUITY_L.csv", rows=1, status="ok", sha256=w.digest(raw),
                  source_url="https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv")
    manifest = dict(generated_at_ist=started, fetches=dict(equity_l=roster))
    (ref / "fetch_reference_data_summary.json").write_text(json.dumps(manifest))
    summary = dict(job="ingest-weekly" if weekly else "ingest-eod", date_tag=day,
                   started_at_ist=started, finished_at_ist=finished, is_trading_day=not weekly,
                   steps={"reference_data": {"manifest": manifest}}, status="PARTIAL")
    (path / "ingest_summary.json").write_text(json.dumps(summary))


class WeekendUpdate(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.old = Path(tmp.name) / "fri"
        self.new = Path(tmp.name) / "sat"
        folder(self.old, FRI, False)
        folder(self.new, SAT, True)

    def test_weekend_preserves_session_and_permissions(self):
        result = w.integrate(self.old, self.new, AT)
        self.assertEqual(result["price_session"], FRI)
        self.assertEqual(result["target_session"], "2026-12-21")
        self.assertEqual((result["added_price_sessions"], result["permissions_granted"]), (0, 0))
        self.assertEqual(result["state"], "Partial")
        self.assertEqual(result["reference"]["equity_l"]["matched"], 1)
        self.assertTrue(result["gaps"])

    def test_no_future_no_naive_cutoff(self):
        for when in (w.stamp(SAT+"T06:54:59+05:30"), datetime(2026, 12, 19, 8)):
            with self.assertRaises(ValueError):
                w.integrate(self.old, self.new, when)

    def test_wrong_prior_session(self):
        path = self.old.parent / "stale"
        folder(path, "2026-12-17", False)
        with self.assertRaises(ValueError):
            w.integrate(path, self.new, AT)

    def test_corrupted_bytes_cannot_retire_or_add_issuer(self):
        prior = self.old / "reference_data/EQUITY_L.csv"
        before = prior.read_bytes()
        (self.new / "reference_data/EQUITY_L.csv").write_bytes(before.replace(b"EX", b"XY"))
        result = w.integrate(self.old, self.new, AT)
        self.assertNotIn("equity_l", result["reference"])
        self.assertTrue(any("equity_l withheld" in gap for gap in result["gaps"]))
        self.assertEqual(prior.read_bytes(), before)

    def test_mismatched_manifests(self):
        p = self.new / "reference_data/fetch_reference_data_summary.json"
        obj = w.read(p)
        obj["fetches"]["equity_l"]["source_url"] = "https://example.org/EQUITY_L.csv"
        p.write_text(json.dumps(obj))
        result = w.integrate(self.old, self.new, AT)
        self.assertNotIn("equity_l", result["reference"])

    def test_exact_index_source(self):
        self.assertTrue(w.index_source("https://www.niftyindices.com/IndexConstituent/ind_niftyfinancelist.csv"))
        self.assertTrue(w.index_source("https://nsearchives.nseindia.com/content/indices/ind_niftyautolist.csv"))
        self.assertFalse(w.index_source("https://nsearchives.nseindia.com.invalid/content/indices/ind_niftyautolist.csv"))
        self.assertFalse(w.index_source("https://www.niftyindices.com/other.csv"))

    def test_aged_actions_remain_in_history(self):
        one = dict(symbol="EX", ex_date="2026-09-09")
        two = dict(symbol="B", ex_date="2026-09-12")
        three = dict(symbol="C", ex_date="2026-12-21")
        values = w.differences("ca_feed", (dict(sha256="a"), [one, two, two]),
                               (dict(sha256="b", start="2026-09-10"), [two, three]))
        self.assertEqual(values["outside_new_window_retained"], [one])
        self.assertEqual(values["matched"], 1)
        self.assertEqual(values["absent_for_review"], [two])
        self.assertEqual(values["added_for_review"], [three])

    def test_no_overwrite(self):
        target = self.new.parent / "snapshot.json"
        payload = w.integrate(self.old, self.new, AT)
        first = w.save(target, payload)
        self.assertEqual(first, w.save(target, payload))
        with self.assertRaises(ValueError):
            w.save(target, dict(payload, state="Changed"))
        self.assertEqual(w.read(target)["payload"], payload)
        self.assertEqual(w.digest(target.read_bytes()), first)

