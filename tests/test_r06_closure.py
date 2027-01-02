"""Exercise same-scan closure news through the ordinary worker with a synthetic PDF and in-memory Drive."""
from datetime import datetime
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from reportlab.pdfgen.canvas import Canvas

from tests.test_held_filings import Memory
from titan.common.calendar_gate import next_trading_day, previous_trading_day
from titan.ingest import filing_archive as archive, filing_browser, research_receipt
from titan.pipeline import filing_publication as gate, handoff, ordinary_evidence, scan_checklist
from titan.storage import gdrive


TITLE = "Fixture Limited - 123456 - Commencement of commercial production in joint venture"


class ClosureNews(TestCase):
    def fixture(self, day="2026-12-06", *, empty=False, carried=False):
        self.day = day
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.folder = self.root / "processed"
        self.folder.mkdir()
        self.directory = self.root / "staging" / "ingest-eod" / day / "bse_data" / "announcements"
        self.directory.mkdir(parents=True)
        self.started = datetime.fromisoformat(day+"T20:45:00+05:30")
        self.now = datetime.fromisoformat(day+"T21:00:00+05:30")
        prior = previous_trading_day(day)
        closure = dict(issue_date=day, outcome_status="NO_TRADING_SESSION",
                       last_completed_normal_session=prior, last_completed_trading_session=prior,
                       target_trading_session=next_trading_day(day), comparison=dict(status="Withheld"),
                       observed_price_session_dates=dict(nse_equity=[prior], bse_equity=[], nse_indices=[]))
        run = dict(run_id="TEST-CLOSED", mode="EVENING_DISCOVERY", session_date=day, is_trading_day=False,
                   cutoff_time_ist=day+"T22:00:00+05:30", completion_time_ist=day+"T20:50:00+05:30",
                   market_closure=closure, artifact_basename="frozen", completeness="PRELIMINARY")
        run["source_coverage"] = dict(observed_at=run["completion_time_ist"], through_cutoff_verified=False)
        asset = dict(exchange="BSE", ticker="123456", series="A", isin="INE000A00000", issuer_name="Fixture")
        q = dict(source="BSE_ANNOUNCEMENTS", source_record_id="case", security=asset, attachment="sample.pdf",
                 event_id="EV", pending_id="Q", decision_id="D", public_time=day+"T20:30:00",
                 event_summary=TITLE, exact_unanswered_question="Which unit opened?",
                 research_priority="Priority", why_it_matters="Capacity", next_checkpoint="Check dispatches")
        rows = [] if empty else [dict(news_id="case", scrip_code=asset["ticker"], isin=asset["isin"], company_name="Fixture",
                 news_dt=q["public_time"], attachment=q["attachment"], subject=TITLE, exchange_summary=TITLE)]
        ann = dict(rows=rows, total_raw=len(rows), total_unique=len(rows), acquisition=dict(
            status="VERIFIED_ZERO" if empty else "VERIFIED_EXPORT", source_rows=len(rows),
            cutoff=run["completion_time_ist"], public_by_cutoff=len(rows), excluded_unknown_time=0, excluded_after_cutoff=0))
        queue = [] if empty else [q]
        if carried:
            queue.append(dict(q, decision_id="EARLIER", event_id="OLD", pending_id="CARRY", source_record_id="old",
                              source="Inherited", public_time=prior+"T17:00:00", attachment="old.pdf",
                              exact_unanswered_question="Was the earlier licence renewed?"))
        self.doc = dict(run_metadata=run, generated_at_ist=day+"T20:51:00+05:30",
            incoming_evidence=dict(bse_announcements=ann), technical_assessments=dict(rows=[]),
            four_levels=dict(status="UNAVAILABLE"), market_movers={k:[] for k in handoff.LISTS},
            pdf_delivery=dict(durably_frozen=True, frozen_sha256="1"*64, json_state="Verified",
                              artifact_basename="frozen"),
            routes_coverage=[dict(route_id=i, status="Partial") for i in range(1,10)],
            triage_summary=dict(headline_decisions=[], flagged_decisions=[], routine_items=[], pending_items=queue,
                accounting=dict(raw_items=len(queue), unique_items=len(queue), pending_items=len(queue),
                                routine_items=0, assessed_items=0)))
        self.client = Memory()
        self.client.root_folder_id = "root"
        self.client.list_folders = lambda name: [dict(name="filing_evidence" if name == "root" else "bse_v1",
                                                      id="private")]
        if empty:
            self.seal()
            return
        page = self.directory / (day+"_ann_page_001.json")
        page.write_bytes(archive.pack(dict(Table=[dict(NEWSID="case", NEWS_DT=q["public_time"],
                      SCRIP_CD=asset["ticker"], NEWSSUB=TITLE, ATTACHMENTNAME=q["attachment"])])))
        link = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/sample.pdf"
        dom = self.directory / (page.stem+"_after_dom.json")
        source = "https://www.bseindia.com/corporates/ann.html"
        dom.write_bytes(archive.pack(dict(url=source, links=[dict(url=link)])))
        request = dict(http_status=200, file=page.name, sha256=archive.checksum(page.read_bytes()),
                       bytes=page.stat().st_size, url="https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w",
                       retrieved_at=day+"T20:47:00+05:30", after_dom=dict(file=dom.name,
                       bytes=dom.stat().st_size, sha256=archive.checksum(dom.read_bytes())))
        daily = dict(date=day, status="VALIDATED_DATED_RECORDS", requests=[request])
        manifest = dict(dataset="announcements", page_http_status=200, source_url=source, requested_report_date=day,
                        started_at=self.started.isoformat(), finished_at=day+"T20:48:00+05:30", status=daily["status"],
                        record_dates_match=True, unique_ids=True, daily_reconciliation=[daily])
        (self.directory/"manifest.json").write_bytes(archive.pack(manifest))
        top = dict(datasets=[manifest], date_plan=dict(historical_replay=False, announcement_window_truncated=False))
        ingest = dict(job="ingest-eod", date_tag=day, started_at_ist=self.started.isoformat(),
                      finished_at_ist=day+"T20:49:00+05:30", is_trading_day=False, steps=dict(bse_data=dict(manifest=top)))
        ingest["scan_inputs"] = scan_checklist.ingest_inputs(ingest)
        path = self.directory.parents[1]/"ingest_summary.json"
        path.write_bytes(archive.pack(ingest))
        self.doc["scan_inputs"] = scan_checklist.ordinary_inputs(path, run, datetime.fromisoformat(run["completion_time_ist"]))
        self.assertEqual(self.doc["scan_inputs"]["state"], "Recorded")
        self.seal()

    def seal(self):
        day, run = self.day, self.doc["run_metadata"]
        recall = dict(generated_at_ist=self.doc["generated_at_ist"], latest_session_date=day,
                      latest_run_mode=run["mode"], recall_status="NO_TRADING_SESSION")
        handoff.publish(self.folder/gate.DIGEST, self.folder/gate.NAMES[0], self.doc, recall, None,
                        datetime.fromisoformat(run["completion_time_ist"]), lambda p,obj:p.write_bytes(archive.pack(obj)))
        self.raw = {k:(self.folder/k).read_bytes() for k in gate.NAMES}
        self.digest = archive.checksum(self.raw[gate.DIGEST])

    def collect(self):
        with (patch.object(archive, "datetime", wraps=datetime) as clock,
              patch.object(archive, "stamp", return_value=self.now.isoformat()),
              patch.object(gdrive.GDriveConfig, "from_env", return_value=Mock()),
              patch.object(gdrive, "build_drive_service"), patch.object(gdrive, "GoogleDriveClient", return_value=self.client),
              patch.object(archive, "read_isolated_sources", return_value={}),
              patch.object(archive, "retained_batch_keys", return_value=set()),
              patch.object(filing_browser, "Browser") as browser):
            clock.now.return_value = self.now
            download = browser.return_value.__enter__.return_value.download
            buf = BytesIO()
            canvas = Canvas(buf, invariant=1)
            for i, line in enumerate([
                "Scrip 123456. Fixture Limited. Synthetic disclosure for software tests.",
                "A joint venture of the company has commenced commercial production on 3 December 2026.",
                "The installed capacity of 100 tonnes per annum was confirmed.",
                "This communication has been made available to both stock exchanges by the issuer.",
            ]):
                canvas.drawString(15, 720-20*i, line)
            canvas.save()
            download.return_value = buf.getvalue()
            self.assertTrue(archive.run(self.directory, self.day, self.started.isoformat(), 240))
            download.assert_called_once()
        for k, entry in self.client.objects.items():
            entry.update(size=len(self.client.raw[k]), createdTime=self.now.isoformat(),
                         modifiedTime=self.now.isoformat(), version="1")
        self.ref = json.loads(gate.marker(self.folder, self.started.isoformat()).read_bytes())
        self.audit = json.loads(archive.receipt_path(self.folder, self.started.isoformat()).read_bytes())
        self.assertEqual(self.audit["status"], "RECORDED")
        self.assertEqual(self.audit["research"], self.ref["research"])
        self.assertEqual(self.audit["research_sha256"], self.ref["research_hash"])

    def result(self):
        return gate.result(self.client, gate.files(self.client), self.ref, self.doc, gate.scope(self.doc),
                           self.digest, self.started, self.now)

    def release(self):
        with patch.object(gate, "datetime", wraps=datetime) as clock:
            clock.now.return_value = self.now
            return gate.authorize(self.client, self.raw, "run-evening", self.root/"staging", (self.started, True, True))

    def test_same_run_research_referenced_in_ordinary_publication(self):
        self.fixture()
        self.collect()
        released = self.release()
        self.assertEqual(self.raw[gate.DIGEST], released[gate.DIGEST])
        self.assertEqual(self.raw[gate.NAMES[0]], released[gate.NAMES[0]])
        proof = json.loads(released[gate.RECEIPT])["filing_evidence"]
        self.assertEqual(proof["worker"]["research_file"], self.ref["research"])
        self.assertEqual(proof["worker"]["research"]["by_decision"], {"D":"Assessed"})
        self.assertFalse(proof["trade_clearance"] or proof["forecast_credit"] or proof["assessment_complete"])
        gate.marker(self.folder, self.started.isoformat()).unlink()
        with self.assertRaises(FileNotFoundError):
            self.release()

    def test_sealed_closure_evidence_consumed_in_the_same_review(self):
        for day in ("2026-12-05", "2026-12-06", "2026-12-25"):
            with self.subTest(day=day):
                self.fixture(day, carried=True)
                self.collect()
                released = self.release()
                receipt = json.loads(released[gate.RECEIPT])
                doc = json.loads(released[gate.DIGEST])
                reviewed = ordinary_evidence.consume(doc, released[gate.DIGEST], receipt, self.now)
                worker = receipt["filing_evidence"]["worker"]
                subset = reviewed["filing_subset"]
                self.assertEqual(subset["bound_worker"]["name"], worker["research_file"])
                self.assertEqual(subset["counts"], {"Assessed":1})
                self.assertEqual([q["decision_id"] for q in subset["completed_links"]], ["D"])
                self.assertEqual(subset["links"], [])
                self.assertEqual(reviewed["scan_checklist"]["capture"]["state"], "Recorded")
                self.assertEqual(reviewed["research_handoff"]["technical"], [])
                self.assertTrue(reviewed["review_queue"]["unresolved_parents"])
                self.assertIsNone(reviewed["review_queue"]["priority_new"])
                tasks = {r["decision_id"]:r for r in reviewed["review_queue"]["items"]}
                self.assertEqual(set(tasks), {"D", "EARLIER"})
                self.assertEqual(tasks["D"]["evidence"]["quotes"][0]["page"], 1)
                self.assertFalse(tasks["EARLIER"]["evidence"]["quotes"])
                worker["research"]["sha256"] = "0"*64
                with self.assertRaises(ValueError):
                    ordinary_evidence.consume(doc, released[gate.DIGEST], receipt, self.now)

    def test_saturday_sunday_and_holiday_verified_research_only(self):
        for day in ("2026-12-05", "2026-12-06", "2026-12-25"):
            with self.subTest(day=day):
                self.fixture(day, carried=True)
                self.collect()
                proof = self.result()
                self.assertEqual(proof["research_file"], self.audit["research"])
                self.assertEqual(proof["research"]["sha256"], self.audit["research_sha256"])
                ledger = json.loads(self.client.raw[proof["research_file"]])
                self.assertEqual(ledger["counts"], {"Assessed":1, "Pending":1})
                self.assertEqual((ledger["source_digest_sha256"], ledger["parent"]), (self.digest, "TEST-CLOSED"))
                self.assertEqual(ledger["filings"][0]["facts"][0]["page"], 1)
                self.assertIn("No comparable", ledger["filings"][0]["prior_response"])
                self.assertEqual(ledger["rows"][1]["question"], "Was the earlier licence renewed?")
                self.assertFalse(ledger["forecast_credit"] or ledger["trade_clearance"] or ledger["decisions_issued"])
                self.assertEqual(self.raw, {k:(self.folder/k).read_bytes() for k in gate.NAMES})

    def test_pinned_receipt_required_even_for_nontrading_news(self):
        self.fixture()
        self.collect()
        for change in (dict(research=None), dict(research_hash="a"*64), dict(digest="b"*64)):
            with self.subTest(change=change), patch.dict(self.ref, change), self.assertRaises(ValueError):
                self.result()
        self.client.raw[self.ref["research"]] += b" "
        with self.assertRaises(ValueError):
            self.result()

    def test_verified_zero_does_not_invent_a_research_receipt(self):
        self.fixture(empty=True)
        self.assertFalse(research_receipt.needs_research_join(self.doc))
        released = self.release()
        proof = json.loads(released[gate.RECEIPT])["filing_evidence"]
        self.assertEqual(proof["status"], "NO_TRADING_SESSION")
        self.assertNotIn("worker", proof)

    def test_empty_but_unverified_is_never_a_zero(self):
        self.fixture(empty=True)
        self.doc.pop("handoff")
        self.doc["incoming_evidence"]["bse_announcements"]["acquisition"]["status"] = "UNAVAILABLE"
        self.seal()
        with self.assertRaisesRegex(ValueError, "unverified closed-evening zero"):
            self.release()

    def test_late_worker_cannot_contribute_to_earlier_closure(self):
        self.fixture()
        self.collect()
        self.now = datetime.fromisoformat(self.day+"T22:01:00+05:30")
        late = json.loads(self.client.raw[self.ref["research"]])
        late["prepared"] = self.now.isoformat()
        raw = archive.pack(late)
        checksum = archive.checksum(raw)
        name = "research-" + self.now.strftime("%Y%m%dT%H%M%S%f") + "-" + checksum + ".json"
        self.client.create_bytes("private", name, raw, description=archive.description(raw, name))
        self.ref.update(research=name, research_hash=checksum)
        with self.assertRaises(ValueError):
            self.result()

    def test_no_fresh_prices_technical_queue_or_invented_closure(self):
        self.fixture()
        run = self.doc["run_metadata"]
        for obj, change in ((self.doc, dict(momentum_scan={})), (run, dict(price_session={})),
                            (self.doc, dict(technical_assessments=dict(rows=[{}]))),
                            (run["market_closure"], dict(last_completed_trading_session=self.day)),
                            (self.doc["handoff"], dict(target=self.day)), (run, dict(is_trading_day=True))):
            with self.subTest(change=change), patch.dict(obj, change), self.assertRaises(ValueError):
                research_receipt.needs_research_join(self.doc)
        self.fixture("2026-12-07")
        with self.assertRaises(ValueError):
            research_receipt.needs_research_join(self.doc)
