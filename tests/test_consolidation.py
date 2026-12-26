from copy import deepcopy
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from types import SimpleNamespace
from unittest import TestCase

from titan.ingest.research_receipt import finish
from titan.pipeline.consolidation import join, digest, encode, review_seed, SEED
from titan.pipeline.notice_terms import window

STAMP = "2024-12-23T19:00:00+05:30"
PUBLIC = "2024-12-23T16:05:00"
TITLE = "Example Manufacturing - 123456 - Closure of Trading Window"
PAGE = ("Example Manufacturing. Scrip 123456. December 23, 2024. Notice to stock exchanges. "
        "The trading window will remain closed from December 24, 2024 until 48 hours after declaration "
        "of the financial results for the quarter ending December 31, 2024. This restriction applies to "
        "all designated persons including their immediate relatives under the insider trading policy.")


def example():
    sec = dict(exchange="BSE", ticker="123456", series="A", isin="INE000A00000", issuer_name="Example")
    q = dict(source="BSE_ANNOUNCEMENTS", source_record_id="new", security=sec, public_time=PUBLIC,
             event_id="EV", pending_id="Q", decision_id="D", event_summary="window",
             attachment="notice.pdf", exact_unanswered_question="Which dates?", research_priority="Priority",
             why_it_matters="Restriction timing", next_checkpoint="Check filing")
    ann = dict(news_id="new", scrip_code="123456", isin=sec["isin"], news_dt=PUBLIC, subject=TITLE,
               attachment=q["attachment"], exchange_summary="window")
    doc = dict(run_metadata=dict(run_id="run-a", mode="MORNING_SCAN", is_trading_day=True,
                                 completion_time_ist=STAMP, session_date=STAMP[:10]),
               incoming_evidence={"bse_announcements": {"rows":[ann]}},
               triage_summary={"pending_items":[q]}, routes_coverage=[dict(status="Partial")])
    row = dict(code="123456", news="new", attachment=q["attachment"], subject=TITLE,
               public=PUBLIC, url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/notice.pdf")
    return doc, {"new":dict(row=row, sha256="1"*64, pages=1, page_text=[PAGE], sparse_pages=[])}


class Consolidate(TestCase):
    def setUp(self):
        self.doc, self.proofs = example()
        self.obj = join(self.doc, [], STAMP, proofs=self.proofs)
        self.assertEqual(self.obj["counts"], {"Routine":1})

    def test_repeat_preserves_inputs(self):
        before = deepcopy(self.doc)
        merged = join(self.doc, [], STAMP, seeds=[self.obj], proofs=self.proofs)
        self.assertEqual(merged["counts"], self.obj["counts"])
        self.assertEqual(merged["rows"], self.obj["rows"])
        self.assertEqual(before, self.doc)
        self.assertEqual(merged["route_status"], ["Partial"])
        self.assertFalse(merged["forecast_credit"] or merged["trade_clearance"])

    def test_rekey_only_on_same_evidence(self):
        self.doc["run_metadata"]["run_id"] = "run-b"
        row = self.doc["triage_summary"]["pending_items"][0]
        row.update(pending_id="Qb", event_id="EVb", decision_id="Db")
        result = join(self.doc, [], STAMP, seeds=[self.obj])
        self.assertEqual(result["counts"], {"Routine":1})
        self.assertNotEqual(result["rows"][0]["research_key"], self.obj["rows"][0]["research_key"])
        self.assertEqual(result["filings"][0]["decision_id"], "Db")
        row["exact_unanswered_question"] = "Different question"
        self.assertEqual(join(self.doc, [], STAMP, seeds=[self.obj])["counts"], {"Pending":1})

    def test_altered_metadata(self):
        for name in ("subject","scrip_code","news_id","isin","attachment","news_dt","exchange_summary"):
            doc = deepcopy(self.doc)
            doc["incoming_evidence"]["bse_announcements"]["rows"][0][name] += "x"
            self.assertEqual(join(doc, [], STAMP, seeds=[self.obj])["counts"], {"Pending":1})

    def test_changed_body_and_duplicate_notice(self):
        self.proofs["new"]["sha256"] = "2"*64
        self.assertEqual(join(self.doc, [], STAMP, seeds=[self.obj], proofs=self.proofs)["counts"], {"Pending":1})
        self.doc["incoming_evidence"]["bse_announcements"]["rows"] *= 2
        self.assertEqual(join(self.doc, [], STAMP, proofs=self.proofs)["counts"], {"Pending":1})

    def test_no_future_or_partial_credit(self):
        self.assertEqual(join(self.doc, [], "2024-12-23T08:30:00+05:30",
                              seeds=[self.obj], proofs=self.proofs)["counts"], {"Pending":1})
        for name,value in (("pages",2),("sparse_pages",[1]),("page_text",["x"*12000])):
            proofs = deepcopy(self.proofs)
            proofs["new"][name] = value
            self.assertEqual(join(self.doc, [], STAMP, proofs=proofs)["counts"], {"Pending":1})

    def test_conflict_hold(self):
        altered = deepcopy(self.obj)
        altered["filings"][0]["mechanism"] = "Different interpretation"
        self.assertEqual(join(self.doc, [], STAMP, seeds=[altered,self.obj])["counts"], {"Pending":1})
        altered["forecast_credit"] = True
        with self.assertRaises(ValueError):
            join(self.doc, [], STAMP, seeds=[altered])

    def test_ambiguous_and_wrong_dates(self):
        for edit in ("December 24, 2023","December 44, 2024","December 2l, 2024","December 25, 2026"):
            self.assertIsNone(window([PAGE.replace("December 24, 2024",edit)], PUBLIC, ""))
        self.assertIsNone(window([PAGE], PUBLIC, "Interim dividend"))

    def test_seed_and_dated_sidecar(self):
        with TemporaryDirectory() as temp:
            folder = Path(temp)/"processed"
            folder.mkdir()
            file = folder/"sop_v3_latest_session_digest.json"
            file.write_bytes(encode(self.doc))
            packed = encode(self.obj)
            path = folder/(SEED+digest(packed)+".json")
            path.write_bytes(packed)
            self.assertEqual(review_seed(folder, STAMP), self.obj)
            saves = {}
            store = SimpleNamespace(files={}, proofs={}, put=lambda name,b:saves.update({name:b}))
            for job, mode in (("ingest-morning","MORNING_SCAN"),("ingest-eod","EVENING_DISCOVERY")):
                self.doc["run_metadata"]["mode"] = mode
                from titan.pipeline.handoff import publish, LISTS
                self.doc.pop("handoff", None)
                self.doc["run_metadata"].update(cutoff_time_ist=STAMP,
                    artifact_basename="test-freeze",completeness="PRELIMINARY")
                self.doc.update(generated_at_ist=STAMP,four_levels={"status":"UNAVAILABLE"},
                    market_movers={k:[] for k in LISTS},
                    pdf_delivery=dict(durably_frozen=True,frozen_sha256="1"*64,
                        json_state="Verified",artifact_basename="test-freeze"),
                    routes_coverage=[dict(route_id=i,status="Partial") for i in range(1,10)])
                self.doc["triage_summary"].update(headline_decisions=[],flagged_decisions=[],
                    routine_items=[],accounting=dict(raw_items=1,unique_items=1,
                        pending_items=1,routine_items=0,assessed_items=0))
                recall=dict(generated_at_ist=STAMP,latest_session_date=STAMP[:10],latest_run_mode=mode)
                publish(file,folder/"sop_v3_recall_summary.json",self.doc,recall,None,
                        datetime.fromisoformat(STAMP),lambda p,value:p.write_bytes(encode(value)))
                source = Path(temp)/"staging"/job/STAMP[:10]/"bse_data"/"announcements"
                obj = finish(source, STAMP[:10], store, monotonic()+90, STAMP)
                self.assertEqual(obj["sha256"],digest(saves[obj["name"]]))
                self.assertEqual(obj["counts"], {"Routine":1})
                self.assertEqual(file.read_bytes(),encode(self.doc))
            path.write_bytes(packed+b" ")
            with self.assertRaises(ValueError):
                review_seed(folder, STAMP)

    def test_ownership_read_only(self):
        q = self.doc["triage_summary"]["pending_items"][0]
        q["source"] = "NSE_BULK_BLOCK_DEALS"
        q["security"]["exchange"] = "NSE"
        q["source_record_id"] = "2024-12-23/bulk_deals/6|2024-12-23/block_deals/2"
        legs = [dict(ref=r,client="Synthetic",side="BUY",quantity=12)
                for r in q["source_record_id"].split("|")]
        self.doc["evidence_tasks"] = dict(ownership={"Q":{"legs":legs}})
        self.doc["momentum_scan"] = dict(signal_session="2024-12-23")
        for name in ("bulk_deals","block_deals"):
            self.doc["incoming_evidence"][name] = dict(rows=[
                dict(deal_date="2024-12-23", symbol="123456", client_name="Synthetic", side="BUY",
                     quantity=12,trade_price=21.5)])
        merged = join(self.doc, [], STAMP)
        self.assertEqual(merged["ownership"][0]["overlap"],1)
        self.assertEqual(merged["counts"], {"Pending":1})
        self.doc["incoming_evidence"]["bulk_deals"]["rows"] *= 2
        self.assertNotIn("legs",join(self.doc, [], STAMP)["ownership"][0])

    def test_new_and_deferred_pdf_readback(self):
        from io import BytesIO
        from zipfile import ZipFile
        from titan.ingest.research_receipt import capture
        from titan.ingest.filing_archive import VERSION, request_key
        row = self.proofs["new"]["row"]
        key = request_key(row)
        pdf = b"%PDF-1.7 synthetic receipt check"
        store = SimpleNamespace(proofs={}, sources={})
        for deferred in (False, True):
            store.proofs.clear()
            data = BytesIO()
            meta = dict(schema=VERSION, row=row, sha256=digest(pdf), bytes=len(pdf),
                        pages=1, assessed=False, forecast_credit=False, text_deferred=deferred,
                        sparse_pages=[])
            with ZipFile(data, "w") as z:
                z.writestr("receipt.json", encode(meta))
                z.writestr("original.pdf", pdf)
                z.writestr("page_text.json", encode([] if deferred else [PAGE]))
            capture(store, key+(".source.zip" if deferred else ".zip"), data.getvalue())
            if deferred:
                self.assertFalse(store.proofs)
                text = dict(meta, key=key, page_text=[PAGE])
                with self.assertRaises(ValueError):
                    capture(store, key+".text.json", encode(dict(text, sha256="2"*64)))
                capture(store, key+".text.json", encode(text))
            self.assertEqual(join(self.doc, [], STAMP, proofs=store.proofs)["counts"], {"Routine":1})
            with self.assertRaises(ValueError):
                capture(store, "2"*64+".zip", data.getvalue())
