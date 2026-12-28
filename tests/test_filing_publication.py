"""Synthetic Drive and filing worker only. No exchange or cloud requests."""
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from hashlib import md5
import json

from titan.pipeline import filing_publication as gate, publication_sync as publication
from titan.pipeline.research_ledger import stable_id
from titan.storage.gdrive import GoogleDriveStateSync

ar = gate.archive
DAY = "2025-07-10"
START = datetime.fromisoformat(DAY + "T07:20:00+05:30")
PLAN = "plan-20250710073800000000.json"
STATUS = PLAN.replace("plan-", "status-")
ITEM = dict(news="sample", code="123456", attachment="sample.pdf", state="Listed")
KEY = ar.request_key(ITEM)


class Storage:
    root_folder_id = "root"

    def __init__(self):
        self.data = {}
        self.order = []

    def list_folders(self, folder):
        if folder == "root":
            return [dict(name="filing_evidence", id="archive")]
        return [dict(name="bse_v1", id="files")]

    def list_files(self, folder):
        return [dict(id=k, name=k, sha256Checksum=ar.checksum(v),
                     md5Checksum=md5(v, usedforsecurity=False).hexdigest(),
                     description=ar.description(v, k))
                for k, v in self.data.items() if (k in publication.NAMES) == (folder == "processed")]

    def ensure_folder(self, name):
        return name

    def download_bytes(self, key):
        return self.data[key]

    def upsert_bytes(self, folder, name, data, mimetype):
        self.order.append(name)
        self.data[name] = data
        return name, None


class TestFilingPublication(TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.folder = self.root / "processed"
        self.folder.mkdir()
        self.store = Storage()
        self.sync = GoogleDriveStateSync(self.store, staging_dir=self.root / "staging",
                                        ledger_dir=self.root / "ledger", frozen_dir=self.root / "frozen")
        self.sync._job = "run-morning"
        self.sync._session_date = DAY
        self.ok = True
        self.status = dict(day=DAY, plan=PLAN, schema=ar.VERSION, transport_complete=True,
                           pending_downloads=0, counts={}, held_or_retained=0, remaining=0,
                           prior_issues={}, stopped=None, deferred_text={"remaining":0},
                           pending_review=True, missing_by_key={}, forecast_credit=False,
                           assessment_complete=False, finished=DAY+"T08:00:00+05:30")
        self.run = dict(mode="MORNING_SCAN", session_date=DAY, run_id="CURRENT",
                        completion_time_ist=DAY+"T07:35:00+05:30", is_trading_day=True)
        self.row = dict(news_id="sample", scrip_code=ITEM["code"], attachment="sample.pdf")
        self.ann = dict(total_raw=1, total_unique=1, rows=[self.row], acquisition=dict(
            status="VERIFIED_EXPORT", source_rows=1, public_by_cutoff=1,
            excluded_unknown_time=0, excluded_after_cutoff=0))
        self.pending = dict(decision_id="DEC", event_id="E", source="BSE_ANNOUNCEMENTS",
                            source_record_id="sample", security=dict(isin=""), attachment="sample.pdf",
                            exact_unanswered_question="What changed?")
        self.doc = dict(run_metadata=self.run, generated_at_ist=DAY+"T07:36:00+05:30",
                        triage_summary=dict(pending_items=[self.pending]),
                        incoming_evidence=dict(bse_announcements=self.ann))
        self.store.data[KEY+".zip"] = b"synthetic"
        self.parent = "CURRENT"

    def worker(self, job, root, day, start):
        self.assertIsNotNone(self.sync._daily_snapshot)
        self.assertFalse(self.store.data.keys() & set(publication.NAMES))
        self.store.order.append("worker")
        self.store.data[STATUS] = ar.pack(self.status)
        self.store.data[PLAN] = ar.pack(dict(day=DAY, issues={}, captured=[ITEM],
                                             as_of=DAY+"T07:38:00+05:30"))
        row = dict(decision_id="DEC", event_id="E", research_key=stable_id(self.parent,self.pending),
                   status="Pending", trade_clearance=False, forecast_credit=False)
        raw = ar.pack(dict(rows=[row], parent=self.parent, version="TITAN_RESEARCH_JOIN_1",
                           source_digest_sha256=ar.checksum(self.raw[gate.DIGEST]), counts={"Pending":1},
                           original_preserved=True, trade_clearance=False, forecast_credit=False,
                           decisions_issued=0, prepared=DAY+"T08:01:00+05:30", filing_status=self.status))
        name = "research-20250710T080100000000-"+ar.checksum(raw)+".json"
        self.store.data[name] = raw
        gate.record_worker(self.folder, start.isoformat(), self.status, dict(name=name,sha256=ar.checksum(raw)))
        return True

    def publish(self, fn=None):
        self.raw = dict(zip(publication.NAMES, [b"{}", ar.pack(self.doc), ar.pack(dict(run=self.run))]))
        for name, data in self.raw.items():
            (self.folder/name).write_bytes(data)
        with patch.object(publication, "snapshot", return_value=self.raw), \
             patch.object(ar, "after_sync", side_effect=fn or self.worker), \
             patch.object(self.sync, "_prune_old_staging_folders", return_value=0):
            gate.release(self.sync, self.sync._job, self.sync.staging_dir, DAY, START,
                         True, self.ok, self.run["is_trading_day"])

    def blocked(self, fn=None):
        with self.assertRaises((ValueError, FileNotFoundError, KeyError, RuntimeError)):
            self.publish(fn)
        self.assertFalse(self.store.data.keys() & set(publication.NAMES))
        self.assertTrue((self.folder/gate.DIGEST).exists())

    def test_commit_is_last_and_queue_unchanged(self):
        self.publish()
        self.assertEqual(self.store.order, ["worker", *publication.NAMES])
        receipt = json.loads(self.store.data[gate.RECEIPT])["filing_evidence"]
        self.assertEqual(receipt["worker"]["research"]["counts"], {"Pending":1})
        self.assertEqual(self.store.data[gate.DIGEST], self.raw[gate.DIGEST])
        self.assertFalse(receipt["assessment_complete"] or receipt["trade_clearance"])

    def test_missing_despite_success(self):
        self.status.update(missing_by_key={KEY:"sample"}, pending_downloads=1)
        self.blocked()

    def test_evening_budget(self):
        self.sync._job = "run-evening"
        self.run["mode"] = "EVENING_DISCOVERY"
        self.blocked(lambda *args: False)

    def test_no_implicit_success(self):
        self.blocked(lambda *args: None)

    def test_no_worker_receipt(self):
        self.blocked(lambda *args: True)

    def test_foreign_receipt(self):
        self.parent = "ANOTHER"
        self.blocked()

    def test_orphan_text(self):
        self.store.data[KEY+".text.json"] = b"x"
        self.blocked()

    def test_deferred_without_text(self):
        self.store.data[KEY+".source.zip"] = self.store.data.pop(KEY+".zip")
        self.blocked()

    def test_missing_original_is_blocked(self):
        self.store.data.clear()
        self.blocked()

    def test_unverified_export(self):
        self.ann["acquisition"]["status"]="PARTIAL"
        self.blocked()

    def test_postmarket_missing_parent(self):
        self.sync._job = "run-postmarket"
        self.run["mode"] = "POST_MARKET_REVIEW"
        self.blocked()
        self.assertEqual(self.store.order, [])

    def test_dispatch_failed(self):
        self.ok = False
        self.publish()
        self.assertFalse(self.store.data.keys() & set(publication.NAMES))
        self.assertEqual(self.store.order, [])

    def test_mixed_local_snapshot(self):
        def change(*args):
            self.worker(*args)
            (self.folder/gate.RECEIPT).write_bytes(b"{}")
            return True
        self.blocked(change)

    def test_tamper(self):
        def tamper(*args):
            self.worker(*args)
            self.store.data[STATUS] += b" "
            return True
        self.blocked(tamper)

    def test_no_session(self):
        self.run.update(is_trading_day=False, market_closure={"outcome_status":"NO_TRADING_SESSION"})
        self.ann.update(rows=[], total_raw=0,total_unique=0)
        self.doc["triage_summary"]["pending_items"] = []
        self.publish()
        self.assertEqual(self.store.order, list(publication.NAMES))
        self.assertEqual(json.loads(self.store.data[gate.RECEIPT])["filing_evidence"]["status"],"NO_TRADING_SESSION")

    def postmarket(self):
        from titan.pipeline.queue_integrity import canonical_hash
        self.sync._job = "run-postmarket"
        self.run["mode"] = "POST_MARKET_REVIEW"
        self.row["review_decision_id"] = "DEC"
        self.doc["postmarket_continuity"] = dict(status="PARENT_VERIFIED", conflicts=[], parent="P",
            worker=dict(status="VERIFIED_RESEARCH_ONLY", filing_status=self.status),
            inherited=1, added=0, by_notice={"sample":"DEC"},
            parent_queue_sha256=canonical_hash([self.pending]))

    def test_postmarket_reuses_proofs_without_collection(self):
        self.postmarket()
        self.publish()
        self.assertEqual(self.store.order, list(publication.NAMES))

    def test_postmarket_cannot_clear_missing_attachment(self):
        self.postmarket()
        self.store.data.clear()
        self.blocked()
        self.assertEqual(self.store.order, [])

    def test_prior_missing(self):
        self.postmarket()
        self.status.update(pending_downloads=1,missing_by_key={KEY:"sample"})
        self.blocked()

    def test_stale_run(self):
        self.run["completion_time_ist"] = DAY+"T06:59:00+05:30"
        self.blocked()

    def test_pipeline_cannot_bypass_worker(self):
        self.sync._job = "pipeline-evening"
        self.run["mode"] = "EVENING_DISCOVERY"
        self.blocked()

    def test_deferred_pair(self):
        self.store.data[KEY+".source.zip"] = self.store.data.pop(KEY+".zip")
        self.store.data[KEY+".text.json"] = b"readback"
        self.publish()
        self.assertEqual(self.store.order, ["worker", *publication.NAMES])

    def test_held_key_stays_blocked_even_with_archive(self):
        self.store.data["hold-"+KEY+".json"] = b"hold"
        self.blocked()

    def test_one_inline_item_is_not_a_missing_pdf(self):
        self.row["attachment"] = self.pending["attachment"] = ""
        self.postmarket()
        self.store.data.clear()
        self.publish()
        evidence = json.loads(self.store.data[gate.RECEIPT])["filing_evidence"]
        self.assertEqual((evidence["listed"],evidence["inline_only"]), (0,1))
        self.assertFalse(evidence["assessment_complete"])

    def test_same_count_different_attachment(self):
        self.row["attachment"] = "changed.pdf"
        self.blocked()

    def test_rejected_worker_with_no_pending_downloads(self):
        self.status["deferred_text"]["remaining"] = 1
        self.blocked()


    def test_cannot_release_staged_input_twice(self):
        self.publish()
        with self.assertRaises(ValueError):
            self.sync.publish_daily((START,True,True))
        self.assertEqual(self.store.order, ["worker", *publication.NAMES])

    def test_worker_failure_retains_audit_and_forbids_any_writes(self):
        with self.assertRaisesRegex(RuntimeError, "Filing stage incomplete"):
            self.publish(lambda *args: False)
        self.assertTrue((self.folder/gate.DIGEST).exists())
        self.assertFalse(self.store.data.keys() & set(publication.NAMES))
