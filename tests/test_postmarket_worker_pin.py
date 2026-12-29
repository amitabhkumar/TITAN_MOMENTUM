"""Offline synthetic morning release and post-market receipt binding."""
from collections import Counter
from datetime import datetime
from hashlib import md5
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from titan.ingest import filing_archive as archive
from titan.pipeline.filing_publication import result, scope
from titan.pipeline.postmarket_continuity import latest_worker, prepare
from titan.pipeline.research_ledger import stable_id

DAY = "2026-01-08"
CUTOFF = datetime.fromisoformat(DAY + "T16:10:00+05:30")
STAMP = DAY + "T07:30:00+05:30"


class Archive:
    root_folder_id = "root"

    def __init__(self):
        self.files = {}
        self.payload = {}
        self.reads = Counter()

    def add(self, name, payload):
        data = archive.pack(payload)
        self.files[name] = dict(name=name, id=name, modifiedTime=DAY + "T07:50:00+05:30",
                               sha256Checksum=archive.checksum(data),
                               md5Checksum=md5(data, usedforsecurity=False).hexdigest(),
                               description=archive.description(data, name))
        self.payload[name] = data

    def list_folders(self, parent):
        return [dict(name="filing_evidence", id="one") if parent == "root"
                else dict(name="bse_v1", id="two")]

    def find_file(self, folder, name, *, require_unique):
        if folder != "two" or not require_unique:
            raise AssertionError("Ambiguous lookup")
        return self.files.get(name)

    def download_bytes(self, ident):
        self.reads[ident] += 1
        return self.payload[ident]


def fixture():
    client = Archive()
    item = dict(decision_id="decision", event_id="event", source="BSE_ANNOUNCEMENTS",
                source_record_id="one", security=dict(isin="INE000A01011"), attachment="",
                exact_unanswered_question="Has the board approved it?")
    doc = dict(run_metadata=dict(mode="MORNING_SCAN", run_id="parent", session_date=DAY,
                                 is_trading_day=True), generated_at_ist=STAMP,
               triage_summary=dict(pending_items=[item]),
               incoming_evidence=dict(bse_announcements=dict(
                   acquisition=dict(status="VERIFIED_EXPORT", source_rows=1, excluded_unknown_time=0,
                                    excluded_after_cutoff=0, public_by_cutoff=1),
                   rows=[dict(news_id="one", scrip_code="111111", attachment="")],
                   total_raw=1, total_unique=1)))
    sha = archive.checksum(archive.pack(doc))
    key = "20260108073500000000.json"
    status = dict(schema=archive.VERSION, plan="plan-" + key, day=DAY, prior_issues={}, counts={},
                  stopped=None, pending_downloads=0, missing_by_key={}, remaining=0, held_or_retained=0,
                  deferred_text=dict(remaining=0), pending_review=True, transport_complete=True,
                  assessment_complete=False, forecast_credit=False, finished=DAY + "T07:41:00+05:30")
    client.add(status["plan"], dict(day=DAY, issues={}, as_of=DAY + "T07:35:00+05:30",
                                    captured=[dict(news="one", state="No attachment shown", attachment="")]))
    client.add("status-" + key, status)
    row = dict(version="TITAN_RESEARCH_JOIN_1", parent="parent", original_preserved=True,
               forecast_credit=False, trade_clearance=False, decisions_issued=0,
               source_digest_sha256=sha, prepared=DAY + "T07:45:00+05:30", filing_status=status,
               rows=[dict(decision_id="decision", event_id="event", research_key=stable_id("parent", item),
                          status="Pending", trade_clearance=False, forecast_credit=False)],
               counts=dict(Pending=1))
    checksum = archive.checksum(archive.pack(row))
    name = "research-20260108T074500000000-" + checksum + ".json"
    client.add(name, row)
    ref = dict(status="status-" + key, status_hash=archive.checksum(archive.pack(status)),
               research=name, research_hash=checksum, digest=sha)
    expected = scope(doc)
    proof = result(client, client.files, ref, doc, expected, sha, datetime.fromisoformat(STAMP), CUTOFF)
    pin = dict(status="VERIFIED_FILING_INPUTS", source_digest_sha256=sha, run_id="parent",
               trade_clearance=False, forecast_credit=False, assessment_complete=False, worker=proof,
               notices=1, listed=0, inline_only=1, scope_sha256=archive.checksum(archive.pack(expected)),
               inventory_sha256=archive.checksum(archive.pack({})))
    client.reads.clear()
    return client, doc, sha, pin


class MorningPin(TestCase):
    def test_exact_publication_only(self):
        client, doc, sha, pin = fixture()
        foreign = "research-20260108T075000000000-" + "b"*64 + ".json"
        client.add(foreign, {"parent": "foreign"})
        worker = latest_worker(client, doc, sha, CUTOFF, pin=pin)
        self.assertEqual(worker["status"], "VERIFIED_RESEARCH_ONLY")
        self.assertEqual(worker["filing_status"]["missing_by_key"], {})
        self.assertEqual(worker["by_decision"], {"decision": "Pending"})
        self.assertNotIn(foreign, client.reads)
        self.assertEqual(sorted(client.reads.values()), [1, 1, 1])

    def test_unpinned_is_held_even_with_one_archive(self):
        client, doc, sha, _ = fixture()
        self.assertEqual(latest_worker(client, doc, sha, CUTOFF)["status"], "UNVERIFIED")
        self.assertFalse(client.reads)

    def test_foreign_or_incomplete_receipt_held(self):
        for change in (
            lambda c,d,p: p.update(run_id="foreign"),
            lambda c,d,p: d["run_metadata"].update(mode="EVENING_DISCOVERY"),
            lambda c,d,p: p.update(scope_sha256="b"*64),
            lambda c,d,p: p.update(source_digest_sha256="b"*64),
            lambda c,d,p: p.update(assessment_complete=True),
            lambda c,d,p: p["worker"]["research"]["counts"].update(Pending=0),
            lambda c,d,p: c.files[p["worker"]["status_file"]].update(modifiedTime=DAY+"T17:00:00+05:30"),
            lambda c,d,p: c.files[p["worker"]["status_file"]].update(id=p["worker"]["research_file"]),
            lambda c,d,p: c.payload.update({p["worker"]["research_file"]: b"{}"}),
            lambda c,d,p: c.files.pop(p["worker"]["research_file"]),
            lambda c,d,p: c.files[p["worker"]["research_file"]].update(description="unverified"),
            lambda c,d,p: c.add(p["worker"]["status_file"].replace("status-", "plan-"),
                               dict(day=DAY, issues={}, as_of=STAMP, captured=[])),
        ):
            client, doc, sha, pin = fixture()
            change(client, doc, pin)
            with self.assertRaises((KeyError, ValueError)):
                latest_worker(client, doc, sha, CUTOFF, pin=pin)
            self.assertTrue(all(n == 1 for n in client.reads.values()))

    def test_wrong_parent_never_uses_pin(self):
        with patch("titan.pipeline.postmarket_continuity.morning", side_effect=ValueError()), \
             patch("titan.pipeline.postmarket_continuity.latest_worker") as worker:
            _, (meta, _, _) = prepare(None, None, SimpleNamespace(freeze_records=[]), None,
                                     DAY, CUTOFF, "test")
        worker.assert_not_called()
        self.assertEqual(meta["status"], "PARENT_UNVERIFIED")
        self.assertEqual(meta["worker"]["status"], "UNVERIFIED")
        self.assertEqual(meta["inherited"], 0)
