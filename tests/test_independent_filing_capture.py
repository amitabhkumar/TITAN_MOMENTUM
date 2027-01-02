"""Synthetic, offline checks. No real exchange, storage or browser calls."""
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch
import json
import logging
import time

from titan.ingest import bse_data as bse, filing_archive as ar, held_filings
from titan.pipeline import filing_publication as gate, withheld_review


DAY = "2025-09-04"
START = datetime.fromisoformat(DAY + "T07:20:00+05:30")
URL = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/sample.pdf"


class ReturnTraversal(TestCase):
    def test_only_existing_traversal(self):
        for count, page in ((485, 3), (1138, 19)):
            with self.subTest(page=page), TemporaryDirectory() as tmp:
                start = datetime.fromisoformat(DAY + "T15:45:00")
                rows = [dict(NEWSID=str(i), SCRIP_CD="123456", NEWS_DT=DAY,
                             DissemDT=(start-timedelta(seconds=i)).isoformat()) for i in range(count)]
                visited = []
                def observe(tab, begin, end, dest, record, n, label, *, backward):
                    visited.append(n)
                    shifted = not backward and n == page
                    total = count - int(shifted)
                    expected = record.setdefault("expected_rows", total)
                    bse.observe_announcement_count(record, n, backward, total, expected)
                    at = 50 * (n-1) + int(shifted)
                    return {"Table": rows[at:at+50]}
                state = {}
                with patch.object(bse, "announcement_ui_response", side_effect=observe):
                    self.assertEqual(bse.announcement_day(Mock(), DAY, Path(tmp), state), rows)
                pages = list(range(1, (count+49)//50+1))
                self.assertEqual(visited, pages + pages[-2::-1])
                self.assertEqual(state["lower_count"], dict(page=page, before=count, observed=count-1))
                self.assertFalse(state["pagination_stable"])
                self.assertEqual(state["captured_unique_rows"], count)

    def test_boundary_or_second_change_is_still_denied(self):
        for n, backward in ((1, False), (4, False), (3, True)):
            with self.assertRaises(ValueError):
                bse.observe_announcement_count(dict(first_page_rows=50), n, backward, 162, 163)
        result = dict(first_page_rows=50)
        bse.observe_announcement_count(result, 3, False, 162, 163)
        with self.assertRaises(ValueError):
            bse.observe_announcement_count(result, 4, False, 162, 163)


class RestrictedCapture(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.staging = self.base / "staging"
        self.run = self.staging / "ingest-morning" / DAY
        self.directory = self.run / "bse_data" / "announcements"
        self.directory.mkdir(parents=True)
        self.processed = self.base / "processed"
        self.processed.mkdir()
        name = DAY + "_ann_page_001"
        self.snapshot = self.directory / (name + "_after_dom.json")
        row = dict(NEWSID="sample", SCRIP_CD="123456", NEWS_DT=DAY+"T06:20:00",
                   ATTACHMENTNAME="sample.pdf", NEWSSUB="Regulatory announcement")
        page = ar.pack(dict(Table=[row]))
        req = bse.write_blob(self.directory, name + ".json", page)
        req.update(http_status=200, retrieved_at=DAY+"T07:21:30+05:30",
                   url="https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w?pageno=1",
                   after_dom=bse.write_blob(self.directory, self.snapshot.name, ar.pack(dict(links=[dict(url=URL)]))))
        self.manifest = dict(dataset="announcements", requested_report_date=DAY,
                             started_at=DAY+"T07:21:00+05:30", finished_at=DAY+"T07:22:00+05:30",
                             status="VALIDATED_DATED_RECORDS", page_http_status=200,
                             record_dates_match=True, unique_ids=True, expected_rows=1, captured_unique_rows=1,
                             source_url="https://www.bseindia.com/corporates/ann.html", access_errors=[],
                             daily_reconciliation=[dict(date=DAY, requests=[req], status="VALIDATED_DATED_RECORDS")])
        steps = {key: dict(ok=key!="nse_market_data") for key in (
            "nse_market_data","bse_bhavcopy","bse_data","nse_reports","nse_deals","reference_data")}
        steps["bse_data"].update(status="COMPLETE", manifest=dict(status="COMPLETE", datasets=[self.manifest],
                                 date_plan=dict(historical_replay=False, announcement_window_truncated=False)))
        self.summary = dict(status="PARTIAL", job="ingest-morning", date_tag=DAY, is_trading_day=True,
                            started_at_ist=START.isoformat(), finished_at_ist=DAY+"T07:23:00+05:30", steps=steps)
        run = dict(run_id="RUN123", session_date=DAY, mode="MORNING_SCAN", is_trading_day=True,
                   completion_time_ist=DAY+"T07:25:00+05:30")
        ann = dict(total_raw=1, total_unique=1,
                   rows=[dict(news_id="sample", scrip_code="123456", attachment="sample.pdf")],
                   acquisition=dict(status="VERIFIED_EXPORT", source_rows=1, excluded_unknown_time=0,
                                    excluded_after_cutoff=0, public_by_cutoff=1))
        doc = dict(run_metadata=run, generated_at_ist=DAY+"T07:26:00+05:30",
                   incoming_evidence=dict(bse_announcements=ann))
        self.raw = dict(zip(gate.NAMES, (b"{}", ar.pack(doc), ar.pack(dict(run=run)))))
        for key, data in self.raw.items():
            (self.processed / key).write_bytes(data)
        self.digest = ar.checksum(withheld_review.pack(self.raw, gate.NAMES, "MORNING_SCAN", DAY,
                                                       START, "UPSTREAM")[1])
        self.write()

    def write(self):
        (self.run / "ingest_summary.json").write_bytes(ar.pack(self.summary))
        (self.directory / "manifest.json").write_bytes(ar.pack(self.manifest))

    def check(self, digest=None, *, change=None):
        items, issues = ar.read_capture(self.directory, DAY, START, require_dom_receipts=True)
        if change:
            items[0].update(change)
        with patch.object(ar, "filing_limit", return_value=120):
            gate.withheld_capture(self.directory, DAY, START, digest or self.digest, items, issues)
        return items

    def test_exact_hold_only(self):
        self.assertEqual(self.check()[0]["url"], URL)
        with self.assertRaises(ValueError):
            self.check("f"*64)
        with self.assertRaises(ValueError):
            self.check(change=dict(code="234567"))
        self.summary["steps"]["nse_reports"]["ok"] = False
        self.write()
        with self.assertRaises(ValueError):
            self.check()

    def test_dom_modified_or_missing(self):
        self.snapshot.write_bytes(b'{"links":[]}')
        with self.assertRaises(ValueError):
            self.check()
        self.snapshot.unlink()
        with self.assertRaises(ValueError):
            self.check()

    def test_no_bse_denials(self):
        self.manifest["access_errors"] = [dict(status=403)]
        self.write()
        with self.assertRaises(PermissionError):
            self.check()

    def test_hold_never_publishes(self):
        for verified, scheduled, worker in ((True,True,1),(False,True,0),(True,False,0)):
            sync = Mock()
            sync._daily_snapshot = ("processed", self.raw)
            with patch.object(withheld_review, "preserve", return_value=self.digest if verified else None), \
                    patch.object(ar, "after_sync", return_value=True) as worker_call:
                gate.release(sync, "run-morning", self.staging, DAY, START, scheduled, False, True)
            sync.publish_daily.assert_not_called()
            self.assertEqual(worker_call.call_count, worker)
            if worker:
                self.assertEqual(worker_call.call_args.kwargs, dict(withheld=self.digest))

    def test_no_retry_or_research_on_old_key(self):
        current = self.check()
        store = Mock(spec=["previous","files","put","recorded"])
        store.previous.return_value = (current, DAY)
        store.files = {}
        store.recorded.return_value = False
        collect = Mock()
        result = ar.process(current, {}, DAY, store, collect, time.monotonic()+300, withheld=self.digest)
        collect.assert_not_called()
        self.assertEqual(result["counts"]["withheld_prior"], 1)
        self.assertFalse(result["publishable"])
        self.assertEqual(json.loads(store.put.call_args_list[0].args[1])["pending"], current)
        with self.assertRaises(ValueError):
            gate.verify_status(result, DAY)

    def test_no_publication_even_on_successful_transport(self):
        current = self.check()
        store = Mock(spec=["previous","files","put","recorded"])
        store.previous.return_value = ([], DAY)
        store.files = {}
        store.recorded.return_value = True
        collect = Mock()
        result = ar.process(current, {}, DAY, store, collect, time.monotonic()+300, withheld=self.digest)
        collect.assert_not_called()
        self.assertTrue(result["transport_complete"])
        with self.assertRaises(ValueError):
            gate.verify_status(result, DAY)

    def test_first_denial_stops_once(self):
        current = self.check()
        current.append(dict(current[0], news="other", attachment="other.pdf", url=URL.replace("sample","other")))
        store = Mock(spec=["previous","files","put","recorded"])
        store.previous.return_value = ([], DAY)
        store.files = {}
        store.recorded.return_value = False
        collect = Mock(side_effect=PermissionError("Denied"))
        result = ar.process(current, {}, DAY, store, collect, time.monotonic()+300, withheld=self.digest)
        collect.assert_called_once()
        self.assertEqual(result["pending_downloads"],2)
        self.assertEqual(result["stopped"],"PermissionError")
        self.assertFalse(result["publishable"])

    def test_worker_saves_one_original_and_audit_without_release(self):
        from io import BytesIO
        from pypdf import PdfWriter
        from titan.storage import gdrive
        from titan.ingest import filing_browser, research_receipt
        from zipfile import ZipFile
        writer, payload = PdfWriter(), BytesIO()
        writer.add_blank_page(width=140, height=140)
        writer.write(payload)
        drive, objects = Mock(), {}
        drive.list_files.return_value = []
        def create(folder, name, raw, **kwargs):
            self.assertNotIn(name, objects)
            objects[name] = raw
            return name, None
        drive.create_bytes.side_effect = create
        drive.download_bytes.side_effect = objects.__getitem__
        args = (str(self.directory), DAY, START.isoformat(), "200", self.digest)
        with (patch.object(ar, "filing_limit", return_value=240),
              patch.object(gdrive.GDriveConfig, "from_env", return_value=Mock()),
              patch.object(gdrive, "build_drive_service"),
              patch.object(gdrive, "GoogleDriveClient", return_value=drive),
              patch.object(ar, "read_isolated_sources", return_value={}),
              patch.object(ar, "retained_batch_keys", return_value=set()),
              patch.object(ar, "attention", return_value={}),
              patch.object(filing_browser, "Browser") as browser,
              patch.object(research_receipt, "finish", return_value=None) as research,
              patch.object(gate, "record_worker") as record):
            collect = browser.return_value.__enter__.return_value.download
            collect.return_value = payload.getvalue()
            self.assertTrue(ar.run(*args))
            with self.assertRaises(FileExistsError):
                ar.run(*args)
            collect.assert_called_once_with(URL)
            record.assert_not_called()
            research.assert_called_once()
        self.assertEqual(len(objects), 4)
        audit = ar.receipt_path(self.processed, START.isoformat()).read_bytes()
        self.assertEqual(objects["filing-audit-" + ar.checksum(audit) + ".json"], audit)
        self.assertEqual(json.loads(audit)["status"], "PENDING")
        status, = [json.loads(v) for k,v in objects.items() if k.startswith("status-")]
        self.assertFalse(status["publishable"])
        self.assertEqual(status["withheld_sha256"], self.digest)
        with ZipFile(BytesIO(objects[ar.request_key(self.check()[0]) + ".zip"])) as bundle:
            self.assertEqual(bundle.read("original.pdf"), payload.getvalue())


class HeldText(TestCase):
    def test_font_warning_is_not_a_verified_readback(self):
        text = "Company filing issuer identifier announcement attachment direct disclosure 12456789"
        def extract():
            logging.getLogger("pypdf._cmap").error("Unsupported encoding")
            return text
        with patch("pypdf.PdfReader") as reader:
            reader.return_value.is_encrypted = False
            page = Mock()
            page.extract_text.side_effect = extract
            reader.return_value.pages = [page]
            with self.assertRaises(ValueError):
                held_filings.check_source(b"%PDF-sample", [text], ["issuer"])
