"""Entirely synthetic. No exchange or Google credentials required."""
from datetime import datetime
from io import BytesIO
import json
from time import monotonic
from unittest import TestCase
from unittest.mock import Mock, patch

from reportlab.pdfgen.canvas import Canvas
from titan.ingest import filing_archive as ar, filing_browser
from titan.pipeline import filing_publication as gate, handoff, withheld_review
from titan.storage import gdrive
from tests import test_independent_filing_capture as fixture
from tests.test_held_filings import Memory

DAY, START = fixture.DAY, fixture.START
NOW = DAY + "T07:32:00+05:30"
TITLE = "Fixture Limited - 123456 - Commencement of commercial production in joint venture"


def document(code):
    buf = BytesIO()
    canvas = Canvas(buf, invariant=1)
    for i, line in enumerate([
        f"Scrip {code}. Fixture Limited. Synthetic disclosure for software tests.",
        "A joint venture of the company has commenced commercial production on 3 September 2025.",
        "The installed capacity of 100 tonnes per annum was confirmed.",
        "This communication has been made available to both stock exchanges by the issuer.",
    ]):
        canvas.drawString(15, 720-20*i, line)
    canvas.save()
    return buf.getvalue()


def sample(i):
    return dict(news=f"fresh-{i}", code=str(120000+i), attachment=f"{i}.pdf",
                url=fixture.URL.replace("sample", str(i)), state="Listed", tier=0,
                page_hash="a"*64, public=DAY+f"T06:{i%60:02}:00+05:30", collected=NOW,
                subject=TITLE, question="Which unit opened?")


class Collector(TestCase):
    def setUp(self):
        self.drive = Memory()

    def process(self, rows, download, seconds=300):
        self.outcomes = {}
        return ar.process(rows, {}, DAY, ar.Archive(self.drive), download, monotonic()+seconds,
                          withheld="a"*64, outcomes=self.outcomes)

    def test_all_78_synthetic_originals_reach_checked_archive(self):
        rows = [sample(i) for i in range(78)]
        payload = {row["url"]:document(row["code"]) for row in rows}
        download = Mock(side_effect=payload.__getitem__)
        result = self.process(rows, download)
        self.assertEqual((len(self.outcomes), result["download_invocations"], download.call_count),
                         (78, 78, 78))
        self.assertEqual(result["capture_outcome_counts"], {"ARCHIVED":78})
        self.assertEqual(result["capture_outcomes_sha256"], ar.checksum(ar.pack(self.outcomes)))
        for item in rows:
            receipt = self.outcomes[ar.request_key(item)]
            self.assertEqual(receipt["original_sha256"], ar.checksum(payload[item["url"]]))
            self.assertEqual(receipt["sha256"], ar.checksum(self.drive.raw[receipt["archive"]]))
        self.assertFalse(result["publishable"] or result["forecast_credit"] or result["assessment_complete"])
        # Earlier acquisition plans are still protected. No repeated browser requests.
        follow = self.process(rows, Mock(side_effect=AssertionError))
        self.assertEqual(follow["capture_outcome_counts"], {"REUSED":78})
        self.assertEqual(follow["download_invocations"], 0)

    def test_denial_distinguished_from_remaining_untouched_urls(self):
        rows = [sample(i) for i in range(78)]
        rows.append(dict(sample(99), tier=2, public=NOW))
        download = Mock(side_effect=PermissionError("synthetic denial"))
        status = self.process(rows, download)
        download.assert_called_once_with(sample(59)["url"])
        self.assertEqual(status["capture_outcome_counts"], {"UNAVAILABLE":1, "PENDING":78})
        self.assertEqual(status["pending_downloads"], 79)
        self.assertEqual(status["download_invocations"], 1)
        self.assertFalse(status["transport_complete"])
        for row in self.outcomes.values():
            self.assertEqual(row["attempted"], row["news"] == "fresh-59")
            self.assertIn("PermissionError", row["reason"])

    def test_overlap_prior_alias_and_budget(self):
        prior = dict(sample(1), public="2025-09-03T11:00:00+05:30")
        alias = dict(sample(1), news="alias")
        status = self.process([prior, alias, sample(2)], Mock(side_effect=AssertionError), seconds=0)
        self.assertEqual(status["download_invocations"], 0)
        self.assertIn("prior", self.outcomes[ar.request_key(alias)]["reason"].lower())
        self.assertIn("Budget", self.outcomes[ar.request_key(sample(2))]["reason"])
        self.assertEqual(len(self.outcomes), 3)

    def test_same_link_one_call_no_attachment_recorded(self):
        primary, inline = sample(1), dict(sample(2), url="", attachment="", state="No attachment shown")
        download = Mock(return_value=document(primary["code"]))
        status = self.process([primary, dict(primary, news="alias"), inline], download)
        download.assert_called_once()
        self.assertEqual(status["capture_outcome_counts"], {"ARCHIVED":2, "NO_ATTACHMENT":1})
        self.assertEqual(status["download_invocations"], 1)


class HeldWorker(TestCase):
    def setUp(self):
        fixture_case = self.case = fixture.RestrictedCapture()
        fixture_case.setUp()
        self.addCleanup(fixture_case.doCleanups)
        path = fixture_case.processed
        req = fixture_case.manifest["daily_reconciliation"][0]["requests"][0]
        page = fixture_case.directory / req["file"]
        source = json.loads(page.read_bytes())
        row = source["Table"][0]
        row.update(NEWSSUB=TITLE)
        req.update(fixture.bse.write_blob(page.parent, page.name, ar.pack(source)))
        fixture_case.write()
        doc = json.loads(fixture_case.raw[gate.DIGEST])
        run = doc["run_metadata"]
        run.update(cutoff_time_ist=DAY+"T08:30:00+05:30", artifact_basename="frozen", completeness="PRELIMINARY")
        asset = dict(exchange="BSE", ticker="123456", series="A", isin="INE000A00000", issuer_name="Fixture")
        q = dict(source="BSE_ANNOUNCEMENTS", source_record_id="sample", security=asset,
                 public_time=row["NEWS_DT"], event_id="EV", pending_id="Q", decision_id="D",
                 event_summary=TITLE, attachment="sample.pdf", exact_unanswered_question="Which unit opened?",
                 research_priority="Priority", why_it_matters="Capacity", next_checkpoint="Check dispatches")
        doc["incoming_evidence"]["bse_announcements"]["rows"][0].update(
            isin=asset["isin"], news_dt=q["public_time"], subject=TITLE, exchange_summary=TITLE)
        doc.update(four_levels={"status":"UNAVAILABLE"}, market_movers={k:[] for k in handoff.LISTS},
                   pdf_delivery=dict(durably_frozen=True, frozen_sha256="1"*64,
                                     json_state="Verified", artifact_basename="frozen"),
                   routes_coverage=[dict(route_id=i, status="Partial") for i in range(1,10)],
                   triage_summary=dict(headline_decisions=[], flagged_decisions=[], routine_items=[],
                                       pending_items=[q], accounting=dict(raw_items=1, unique_items=1,
                                       pending_items=1, routine_items=0, assessed_items=0)))
        recall = dict(generated_at_ist=doc["generated_at_ist"], latest_session_date=DAY,
                      latest_run_mode=run["mode"])
        handoff.publish(path/gate.DIGEST, path/gate.NAMES[0], doc, recall, None,
                        datetime.fromisoformat(run["completion_time_ist"]), lambda p,obj:p.write_bytes(ar.pack(obj)))
        self.frozen = {k:(path/k).read_bytes() for k in gate.NAMES}
        self.held = ar.checksum(withheld_review.pack(self.frozen, gate.NAMES, run["mode"], DAY,
                                                     START, "UPSTREAM")[1])
        self.ref = ar.receipt_path(path, START.isoformat())
        self.drive = Memory()
        self.download = Mock(return_value=document("123456"))
        self.enterContext(patch.object(ar, "stamp", return_value=NOW))
        self.enterContext(patch.object(ar, "filing_limit", return_value=240))
        self.enterContext(patch.object(gdrive.GDriveConfig, "from_env", return_value=Mock()))
        self.enterContext(patch.object(gdrive, "build_drive_service"))
        self.enterContext(patch.object(gdrive, "GoogleDriveClient", return_value=self.drive))
        self.enterContext(patch.object(ar, "read_isolated_sources", return_value={}))
        self.enterContext(patch.object(ar, "retained_batch_keys", return_value=set()))
        browser = self.enterContext(patch.object(filing_browser, "Browser"))
        browser.return_value.__enter__.return_value.download = self.download

    def worker(self, seconds=240):
        return ar.run(self.case.directory, DAY, START.isoformat(), seconds, self.held)

    def receipt(self):
        data = self.ref.read_bytes()
        self.assertEqual(data, self.drive.raw["filing-audit-" + ar.checksum(data) + ".json"])
        audit = json.loads(data)
        self.assertFalse(audit["publishable"] or audit["watermark_advance"])
        self.assertEqual(audit["source_digest_sha256"], ar.checksum(self.frozen[gate.DIGEST]))
        self.assertEqual(audit["withheld_sha256"], self.held)
        status = self.drive.raw[audit["worker_status"]]
        self.assertEqual(ar.checksum(status), audit["worker_status_sha256"])
        self.assertEqual(json.loads(status)["capture_outcomes_sha256"], ar.checksum(ar.pack(audit["outcomes"])))
        return audit

    def test_held_body_joined_with_exact_run_and_no_release(self):
        self.assertTrue(self.worker())
        audit = self.receipt()
        self.assertEqual(audit["status"], "RECORDED")
        raw = self.drive.raw[audit["research"]]
        self.assertEqual(audit["research_sha256"], ar.checksum(raw))
        receipt = json.loads(raw)
        self.assertEqual(receipt["counts"], {"Assessed":1})
        self.assertEqual(receipt["filings"][0]["facts"][0]["page"], 1)
        self.assertEqual(receipt["parent"], "RUN123")
        self.assertFalse(receipt["publishable"] or receipt["forecast_credit"] or receipt["decisions_issued"])
        self.assertEqual(self.frozen, {k:(self.case.processed/k).read_bytes() for k in gate.NAMES})
        with self.assertRaises(FileExistsError):
            self.worker()
        self.download.assert_called_once()

    def test_deny_keeps_research_pending_and_reported(self):
        self.download.side_effect = PermissionError("No access")
        self.assertFalse(self.worker())
        audit = self.receipt()
        self.assertEqual(audit["stopped"], "PermissionError")
        self.assertEqual(json.loads(self.drive.raw[audit["research"]])["counts"], {"Pending":1})
        self.download.assert_called_once()

    def test_post_observation_receipt_reaches_matching_subset_and_checklist(self):
        from titan.pipeline import filing_subset as subset, scan_checklist
        from titan.pipeline.review_contract import digest
        self.assertTrue(self.worker())
        audit = self.receipt()
        doc = json.loads(self.frozen[gate.DIGEST])
        ann, = doc["incoming_evidence"]["bse_announcements"]["rows"]
        self.drive.root_folder_id = "root"
        self.drive.list_folders = lambda key: [dict(name="filing_evidence" if key == "root"
                                                    else "bse_v1", id="archive")]
        for key, entry in self.drive.objects.items():
            entry.update(size=len(self.drive.raw[key]), createdTime=NOW, modifiedTime=NOW, version="1")
        observation = dict(news_id="sample", code=ann["scrip_code"], file_name=ann["attachment"],
                           public_ist=ann["news_dt"] + "+05:30", evidence=dict(row_sha256=digest(ann)))
        packet = dict(slot=dict(session=DAY, run=audit["run_id"], mode="MORNING_SCAN", revision=digest(doc),
                                observed=doc["handoff"]["observed"], cutoff=doc["run_metadata"]["cutoff_time_ist"]),
                      queue=dict(active=doc["triage_summary"]["pending_items"]), gaps=[],
                      observations=dict(status="VERIFIED_EXPORT", rows=[observation]), archive_sha256=self.held)
        subset.enrich(packet, doc, self.drive, clock=lambda:datetime.fromisoformat(NOW),
                      source_sha=audit["source_digest_sha256"])
        subset.validate(packet)
        self.assertEqual(packet["filing_subset"]["counts"], {"Assessed":1})
        exact, = packet["filing_subset"]["completed"]
        self.assertEqual(exact["worker"]["sha256"], audit["research_sha256"])
        self.assertEqual(exact["result"]["facts"][0]["page"], 1)
        cap = scan_checklist._capture(packet, self.case.staging, START)
        self.assertEqual(cap["state"], "Recorded")
        self.assertEqual(cap["outcomes"], audit["outcomes"])
        self.assertEqual(cap["outside_scope"], 0)

    def test_denied_admission_records_local_failure_without_drive_or_browser(self):
        self.case.snapshot.write_bytes(b"tampered")
        with self.assertRaises(ValueError):
            self.worker()
        self.assertEqual(json.loads(self.ref.read_bytes())["status"], "FAILED")
        self.assertFalse(self.drive.raw)
        self.download.assert_not_called()

    def test_audit_refuses_symlinked_parent(self):
        origin = self.case.processed
        target = origin.rename(origin.with_name("other"))
        origin.symlink_to(target, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.worker()
        self.assertFalse(self.ref.exists() or self.drive.raw)
        self.download.assert_not_called()

    def test_audit_does_not_read_symlinked_digest(self):
        origin = self.case.processed / gate.DIGEST
        target = origin.rename(origin.with_name("other"))
        origin.symlink_to(target)
        with self.assertRaises(ValueError):
            self.worker()
        audit = json.loads(self.ref.read_bytes())
        self.assertIsNone(audit["source_digest_sha256"])
        self.assertFalse(self.drive.raw)
        self.download.assert_not_called()

    def test_budget_stop_no_claims(self):
        self.assertFalse(self.worker(seconds=2))
        audit = self.receipt()
        self.assertEqual(audit["status"], "PENDING")
        self.assertEqual(audit["stopped"], "Budget")
        self.assertIsNone(audit["research"])
        self.download.assert_not_called()

    def test_parent_reserves_private_delivery_time(self):
        with patch.dict("os.environ", TITAN_P0_PRIVATE_REVIEW="1"), \
                patch.object(ar, "filing_limit", return_value=105), \
                patch.object(ar.subprocess, "run") as start:
            self.assertFalse(ar.after_sync("run-morning", self.case.staging, DAY, START, withheld=self.held))
        start.assert_not_called()
        audit = json.loads(self.ref.read_bytes())
        self.assertEqual((audit["status"], audit["reason"]), ("PENDING","Budget"))
        self.assertFalse(audit["outcomes"])

    def test_uncertain_write_no_repeat(self):
        initial = self.drive.create_bytes
        def interrupt(folder, name, raw, **kw):
            result = initial(folder, name, raw, **kw)
            if name.endswith(".zip"):
                raise TimeoutError()
            return result
        self.drive.create_bytes = interrupt
        with self.assertRaises(TimeoutError):
            self.worker()
        audit = json.loads(self.ref.read_bytes())
        self.assertEqual(audit["status"], "FAILED")
        row, = audit["outcomes"].values()
        self.assertTrue(row["attempted"])
        self.assertEqual(row["result"], "PENDING")
        self.download.assert_called_once()
