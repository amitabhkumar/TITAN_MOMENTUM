"""Synthetic data only. No exchange requests, credentials, decisions or Drive writes."""
from datetime import datetime
from pathlib import Path
from hashlib import sha256
from tempfile import TemporaryDirectory
from unittest import TestCase
from copy import deepcopy
import json

from titan.pipeline.postmarket_continuity import build, attach, notice, worker_record
from titan.pipeline.review_contract import binding
from titan.pipeline.queue_integrity import inventory
from titan.pipeline.research_ledger import stable_id
from titan.storage.staging_transfer import transfer

DAY = "2026-12-15"
CUTOFF = datetime.fromisoformat(DAY + "T16:05:00+05:30")


def event(key="a", title="Award of order", **kw):
    return dict(NEWSID=key, SLONGNAME="Synthetic", SCRIP_CD="123456",
                DissemDT=DAY+"T10:00:00", NEWSSUB=title, ATTACHMENTNAME=key+".pdf", **kw)


def rows(raw):
    return [dict(notice(v), access_label="Unknown", isin="", ticker="", exchange="", series="") for v in raw]


def model(ann, parent=None):
    tri, state = build(ann, "R2" if parent else "R1", CUTOFF, parent, {})
    doc = dict(generated_at_ist=DAY+"T08:05:00+05:30", index_memberships={},
               sector_map_coverage={}, handoff={"target": DAY},
               run_metadata=dict(run_id="R2" if parent else "R1", session_date=DAY, mode="POST_MARKET_REVIEW"),
               incoming_evidence=dict(bse_announcements={"rows":rows(ann)}),
               triage_summary=dict(pending_items=[p.model_dump(mode="json") for p in tri.pending_items],
                                   routine_items=[], accounting=tri.accounting.model_dump()))
    attach(doc, state, {"status": "VERIFIED_EXPORT"})
    return doc


def base():
    doc = model([event()])
    sec = dict(isin="INE000000001", ticker="MOCK", series="EQ", exchange="NSE")
    doc["incoming_evidence"]["bse_announcements"]["rows"][0].update(**sec, access_label="Unavailable")
    doc["triage_summary"]["pending_items"][0]["security"].update(sec)
    doc["run_metadata"].update(mode="MORNING_SCAN", price_session=dict(
        expected="2026-12-14", nse_equity=["2026-12-14"], bse_equity=["2026-12-14"],
        nse_indices=["2026-12-14"], gaps=[]))
    doc["open_warnings"] = ["one", "one"]
    doc.pop("postmarket_continuity")
    return doc


class TestReview(TestCase):
    def test_partial_on_missing_parent(self):
        self.assertEqual(inventory(model([]))["scope"], "PARTIAL")

    def test_parent_preserved_even_without_new_items(self):
        p = base()
        result = model([], p)
        self.assertEqual(result["triage_summary"]["pending_items"], p["triage_summary"]["pending_items"])
        self.assertEqual(result["postmarket_continuity"]["inherited_open_warnings"], ["one","one"])

    def test_reconcile_distinct_events(self):
        p = base()
        doc = model([event(), event("b", "Closure of trading window")], p)
        self.assertEqual(inventory(doc)["pending"], 2)
        self.assertEqual(inventory(doc)["scope"], "FULL")
        old, new = doc["incoming_evidence"]["bse_announcements"]["rows"]
        self.assertEqual((old["isin"], old["access_label"]), ("INE000000001","Unavailable"))
        self.assertEqual((new["isin"],new["access_label"]), ("", "Unknown"))
        self.assertNotEqual(old["review_decision_id"], new["review_decision_id"])
        self.assertEqual(binding(doc, {}, DAY)["price_session"], "2026-12-14")
        old["access_label"] = "Unknown"
        with self.assertRaises(ValueError):
            inventory(doc)

    def test_no_inherited_clearance(self):
        p = base()
        p["incoming_evidence"]["bse_announcements"]["rows"][0]["access_label"]="No known special constraint"
        self.assertEqual(model([event()], p)["incoming_evidence"]["bse_announcements"]["rows"][0]["access_label"],"Unknown")

    def test_held_revision(self):
        result = model([event(title="Revised")], base())
        self.assertEqual(inventory(result)["scope"], "PARTIAL")
        self.assertEqual(inventory(result)["pending"], 2)
        with self.assertRaises(ValueError):
            build([event(), event(title="Revised")], "R", CUTOFF)

    def test_loss_or_edited_question_rejected(self):
        for field in ["event_summary", "decision_id", "attachment", "exact_unanswered_question"]:
            doc = model([event()], base())
            doc["triage_summary"]["pending_items"][0][field] = "changed"
            with self.assertRaises(ValueError):
                inventory(doc)

    def test_price_unverified(self):
        parent = base()
        parent["run_metadata"]["price_session"]["gaps"]=["missing"]
        doc = model([event()], parent)
        self.assertIsNone(binding(doc, {}, DAY)["price_session"])
        doc["run_metadata"]["price_evidence"]["reference"] = DAY
        with self.assertRaises(ValueError):
            binding(doc, {}, DAY)

    def test_worker_link(self):
        doc = base()
        item = doc["triage_summary"]["pending_items"][0]
        row = dict(decision_id=item["decision_id"], event_id=item["event_id"], research_key=stable_id("R1",item),
                   status="Pending",trade_clearance=False,forecast_credit=False)
        record = dict(rows=[row],parent="R1",source_digest_sha256="a"*64,version="TITAN_RESEARCH_JOIN_1",
                      counts={"Pending":1},original_preserved=True,trade_clearance=False,forecast_credit=False,
                      decisions_issued=0,prepared=DAY+"T08:10:00+05:30")
        def read():
            return worker_record(json.dumps(record).encode(),"a"*64,doc,CUTOFF)
        self.assertEqual(read()["counts"], {"Pending":1})
        row["event_id"]="foreign"
        with self.assertRaises(ValueError):
            read()


class Drive:
    def __init__(self):
        self.files = {}
        self.deny = self.uncertain = self.corrupt = False

    def list_files(self, folder):
        return [dict(name=k,id=k,sha256Checksum=sha256(v).hexdigest()) for k,v in self.files.items()]

    def create_bytes(self, folder, name, data, mimetype):
        if name in self.files:
            raise AssertionError("duplicate")
        if self.deny and name=="3":
            raise PermissionError
        self.files[name]=data if not self.corrupt else b"changed"
        if self.uncertain and name=="1":
            raise TimeoutError
        return name,None

    def upsert_bytes(self, *args, **kw):
        raise AssertionError("unexpected overwrite")


class TestSync(TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store=Drive()
        self.tasks=[]
        for name in ["ingest_summary.json","manifest.json"]+[str(i) for i in range(18)]:
            path=Path(tmp.name)/name
            path.write_bytes(b"x" * (1100000 if name=="5" else 2))
            self.tasks.append(("folder",path))

    def sync(self):
        return transfer(self.store,lambda:self.store,self.tasks,(),lambda p:"test")

    def test_preflight_and_recovery(self):
        self.store.uncertain=True
        self.assertEqual(self.sync()["created"],20)
        self.assertEqual(list(self.store.files)[-2:],["manifest.json","ingest_summary.json"])
        self.assertEqual(self.sync()["reused"],20)

    def test_corrupt(self):
        self.store.corrupt=True
        with self.assertRaises(ValueError):
            self.sync()
        self.assertNotIn("manifest.json",self.store.files)

    def test_denied(self):
        self.store.deny=True
        with self.assertRaises(PermissionError):
            self.sync()
        self.assertNotIn("manifest.json",self.store.files)

    def test_duplicate(self):
        self.tasks.append(self.tasks[0])
        with self.assertRaises(ValueError):
            self.sync()
        self.assertFalse(self.store.files)


class TestTransport(TestCase):
    def test_preserved_reviews_never_clear_failed_transport(self):
        from titan.ingest.filing_archive import _transport_complete, _reserve
        status = dict(counts={"retained_for_review": 8}, held_or_retained=8, remaining=8, stopped=None,
                      pending_downloads=0, deferred_text={"remaining":0}, prior_issues={},
                      pending_review=True, assessment_complete=False, forecast_credit=False)
        self.assertTrue(_transport_complete(status))
        for change in [dict(stopped="Budget"),dict(held_or_retained=9),dict(pending_downloads=1),
                       dict(deferred_text={"remaining":1}), dict(prior_issues={"x":1}),
                       dict(assessment_complete=True),dict(forecast_credit=True),dict(remaining=False)]:
            self.assertFalse(_transport_complete(dict(status,**change)))
        self.assertEqual(_reserve(1,True),30)
        self.assertEqual(_reserve(30,True),80)
        self.assertEqual(_reserve(600,True),120)

    def test_bound_source_before_text(self):
        import time
        from types import SimpleNamespace as NS
        from unittest.mock import patch
        from titan.ingest.research_receipt import read_groups
        from titan.storage import gdrive
        class Remote:
            def __init__(self, service, root):
                self.root_folder_id=root
            def download_bytes(self, key):
                return key.encode()
        calls=[]
        groups=[["source","text"],["other"]]
        store=NS(drive=Remote(None,"R"), files={k:{"id":k} for group in groups for k in group},
                 accept=lambda k,b:calls.append((k,b)))
        with patch.object(gdrive,"GoogleDriveClient",Remote), patch.object(gdrive,"build_drive_service",return_value=None), \
                patch.object(gdrive.GDriveConfig,"from_env",return_value=NS(root_folder_id="R")):
            read_groups(store,groups,time.monotonic()+5)
            self.assertEqual(calls,[])
            read_groups(store,groups,time.monotonic()+100)
        self.assertEqual(calls,[("source",b"source"),("text",b"text"),("other",b"other")])
