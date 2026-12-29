"""Synthetic post-market capture with independently bound raw responses and exports."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from titan.pipeline.postmarket_snapshot import snapshot, SOURCES

DAY = "2026-01-06"
T = DAY + "T16:00:00"
NOW = datetime.fromisoformat(DAY + "T16:12:00+05:30")


def write(path, value):
    data = json.dumps(value).encode()
    path.write_bytes(data)
    return dict(file=path.name, bytes=len(data), sha256=sha256(data).hexdigest())


def capture(folder, quotes=None, level=90):
    start, end = DAY + "T16:02:00+05:30", DAY + "T16:11:00+05:30"
    batches = []
    root = folder / "ingest-postmarket" / DAY
    for kind, url in SOURCES.items():
        dest = root / "bse_postmarket_snapshots" / kind
        dest.mkdir(parents=True, exist_ok=True)
        if kind == "market_quotes":
            data = [("Table", "market_quotes", quotes or [quote()])]
        else:
            data = [("Table", "52_week_high", [dict(SCRIP_CD=123456, dt_tm=T, Cur52wkHigh=123,
                     Cur52wkHighDT=T)]), ("Table1", "52_week_low", [dict(SCRIP_CD=234567, dt_tm=T,
                     Cur52wkLow=level, Cur52wkLowDT=T)])]
        raw = write(dest / "response_000.json", {key: rows for key, _, rows in data})
        response = dict(raw, url=url, http_status=200, method="GET", retrieved_at=DAY+"T16:03:00+05:30")
        exports = [dict(source_url=url, rows=len(rows), files=[dict(write(dest / (name+".json"), rows),
                       first_row=1, last_row=len(rows))]) for key, name, rows in data]
        batches.append(dict(dataset=kind, requested_report_date=DAY, page_http_status=200, access_errors=[],
                            started_at=start, finished_at=end, responses=[response], exports=exports,
                            status="VALIDATED_SNAPSHOT"))
    report = dict(job="ingest-postmarket", date_tag=DAY, is_trading_day=True, started_at_ist=start,
                  finished_at_ist=end, steps={"bse_postmarket_snapshots": {"manifest":
                  {"requested_report_date": DAY, "datasets": batches}}})
    write(root / "ingest_summary.json", report)
    return root


def quote(**changes):
    return dict(dict(scrip_cd=123456, FileDTTM=T, dt_tm=T, openrate=103, highrate=112, lowrate=101,
                     ltradert="105.0", prevdayclose=102, trd_vol=250, nooftrd=5), **changes)


class SnapshotTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)

    def test_named_provisional_fields_and_no_credit(self):
        capture(self.folder)
        packet = snapshot(self.folder, DAY, NOW)
        self.assertEqual(packet["status"], "PROVISIONAL")
        from titan.pipeline.postmarket_snapshot import evidence_note
        from titan.pipeline.review_contract import digest
        note = evidence_note(packet, {"frozen_only_pending": [{}, {}]})
        self.assertIn("inventory of 2 rows", note)
        self.assertIn(digest(packet), note)
        self.assertIn("market_quotes 1/1", note)
        self.assertFalse(any(packet[k] for k in ("eligible_for_recall", "official_close", "forecast_credit",
                                                "trade_clearance")))
        table = packet["sections"]["market_quotes"]["tables"]["market_quotes"]
        self.assertEqual(table["rows"][0][3:5], [105, 102])
        self.assertEqual(table["rows"][0][0], "123456")

    def test_zero_extremes_and_bad_rows_stay_separate(self):
        rows = [quote(), quote(scrip_cd=222222, trd_vol=0), quote(scrip_cd=333333, dt_tm="2001-01-01T11:11"),
                quote(scrip_cd=444444, FileDTTM=DAY+"T16:15:00"), quote(scrip_cd=555555, ltradert="nan")]
        capture(self.folder, rows, 0)
        p = snapshot(self.folder, DAY, NOW)
        q = p["sections"]["market_quotes"]["tables"]["market_quotes"]
        self.assertEqual((q["source_rows"], q["usable"], len(q["held_codes"])), (5, 1, 4))
        low = p["sections"]["high_low"]["tables"]["52_week_low"]
        self.assertEqual((low["rows"], low["held_codes"]), ([], ["234567"]))

    def test_duplicates_and_integrity_failure_do_not_erase_independent_sections(self):
        for kind in ("raw", "export", "duplicate", "origin", "traversal", "response", "rebound"):
            root = capture(self.folder, [quote(), quote()] if kind == "duplicate" else None)
            src = root / "bse_postmarket_snapshots" / "market_quotes"
            summary = root / "ingest_summary.json"
            doc = json.loads(summary.read_bytes())
            part = doc["steps"]["bse_postmarket_snapshots"]["manifest"]["datasets"][0]
            response = part["responses"][0]
            if kind == "raw":
                (src / "response_000.json").write_bytes(b"{}")
            if kind == "export":
                (src / "market_quotes.json").write_bytes(b"[]")
            if kind == "origin":
                response["url"] = "https://example.invalid/"
            if kind == "traversal":
                response["file"] = "../response_000.json"
            if kind == "response":
                response["http_status"] = 403
            if kind == "rebound":
                part["exports"][0]["files"][0].update(write(src / "market_quotes.json",
                                                            [quote(scrip_cd=987654)]))
            write(summary, doc)
            sec = snapshot(self.folder, DAY, NOW)["sections"]
            self.assertEqual(sec["market_quotes"]["status"], "UNAVAILABLE", kind)
            self.assertEqual(sec["high_low"]["status"], "PROVISIONAL", kind)

    def test_closed_missing_and_too_early(self):
        self.assertEqual(snapshot(self.folder, DAY, NOW)["status"], "UNAVAILABLE")
        root = capture(self.folder)
        early = datetime.fromisoformat(DAY + "T16:09:00+05:30")
        self.assertEqual(snapshot(self.folder, DAY, early)["status"], "UNAVAILABLE")
        p = root / "ingest_summary.json"
        write(p, dict(json.loads(p.read_bytes()), is_trading_day=False))
        self.assertEqual(snapshot(self.folder, DAY, NOW)["status"], "UNAVAILABLE")

    def test_legacy_observation_is_not_body_completion(self):
        capture(self.folder)
        packet = snapshot(self.folder, DAY, NOW)
        from titan.pipeline.postmarket_snapshot import evidence_note
        sec = packet["sections"]["market_quotes"]
        self.assertIsNone(sec["retrieved_at_ist"])
        self.assertEqual(sec["response_observed_at_ist"], DAY+"T16:03:00+05:30")
        self.assertEqual(sec["retrieval_upper_bound_ist"], DAY+"T16:11:00+05:30")
        self.assertIn("exact time unknown", evidence_note(packet, {}))

    def test_clock_contract_and_failure_isolation(self):
        p = capture(self.folder) / "ingest_summary.json"
        doc = json.loads(p.read_bytes())
        part = doc["steps"]["bse_postmarket_snapshots"]["manifest"]["datasets"][0]
        part["response_clock"] = "RESPONSE_AND_BODY_V1"
        response = part["responses"][0]
        response["response_observed_at"] = DAY+"T16:02:58+05:30"
        write(p, doc)
        sec = snapshot(self.folder, DAY, NOW)["sections"]["market_quotes"]
        self.assertEqual(sec["retrieval_basis"], "BODY_READ")
        self.assertEqual(sec["retrieved_at_ist"], DAY+"T16:03:00+05:30")
        self.assertEqual(sec["response_observed_at_ist"], response["response_observed_at"])
        for key, value in (("retrieved_at", DAY+"T16:02:57+05:30"),
                           ("retrieved_at", DAY+"T16:11:01+05:30"), ("retrieved_at", None),
                           ("response_observed_at", None), ("capture_error", "timeout")):
            part["responses"] = [dict(response, **{key: value})]
            write(p, doc)
            sections = snapshot(self.folder, DAY, NOW)["sections"]
            self.assertEqual(sections["market_quotes"]["status"], "UNAVAILABLE")
            self.assertEqual(sections["high_low"]["status"], "PROVISIONAL")
        part["responses"] = [response]
        for version in ("unknown", None):
            if version:
                part["response_clock"] = version
            else:
                part.pop("response_clock")
            write(p, doc)
            self.assertEqual(snapshot(self.folder, DAY, NOW)["sections"]["market_quotes"]["status"],
                             "UNAVAILABLE")
