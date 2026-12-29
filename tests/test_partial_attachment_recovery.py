"""Synthetic data only. No browser, exchange, storage or live credentials."""
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.ingest import postmarket_filings as pm
from titan.pipeline import filing_publication as gate


class PartialAttachmentRecovery(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "staging"
        self.start = datetime.fromisoformat("2025-03-18T16:02:00+05:30")
        self.day = self.start.date().isoformat()
        stamp = self.start.isoformat()
        self.run = self.root / "ingest-postmarket" / self.day
        self.folder = self.run / pm.ROOT / "announcements"
        self.folder.mkdir(parents=True)
        self.processed = self.root.parent / "processed"
        self.processed.mkdir()
        pack = pm.archive.pack
        url = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/sample.pdf"
        record = dict(NEWSID="notice", SCRIP_CD="123456", NEWSSUB="Example",
                      DissemDT=self.day + "T10:00:00", NEWS_DT=self.day + "T10:00:00",
                      ATTACHMENTNAME="sample.pdf")
        self.page = self.folder / (self.day + "_ann_page_001.json")
        self.dom = self.page.with_name(self.page.stem + "_after_dom.json")
        raw = pack({"Table": [record], "Table1": [{"ROWCNT": 1}]})
        dom = pack({"links": [{"url": url}]})
        self.page.write_bytes(raw)
        self.dom.write_bytes(dom)
        req = dict(file=self.page.name, sha256=pm.archive.checksum(raw), http_status=200,
                   retrieved_at=stamp, url="https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w",
                   after_dom=dict(file=self.dom.name, bytes=len(dom), sha256=pm.archive.checksum(dom)))
        daily = dict(date=self.day, status="VALIDATED_DATED_RECORDS", requests=[req], expected_rows=1,
                     captured_unique_rows=1, unique_ids=True, record_dates_match=True)
        common = dict(execution_calendar_date=self.day, date_policy="standard", requested_report_date=self.day,
                      started_at=stamp, finished_at=stamp, access_errors=[], page_http_status=200, responses=[])
        host = "https://www.bseindia.com"
        self.ann = dict(common, dataset="announcements", source_url=host+"/corporates/ann.html",
                        status=daily["status"], expected_rows=1, captured_unique_rows=1, requests=[req],
                        daily_reconciliation=[daily], unique_ids=True, record_dates_match=True,
                        requested_from_date=self.day)
        self.quote = dict(common, dataset="market_quotes", status="FAILED",
                          source_url=host+"/markets/Equity/EQReports/MarketWatch.aspx",
                          error="ValueError: Required data response not observed: GetMktData/w")
        self.high = dict(common, dataset="high_low", status="VALIDATED_SNAPSHOT",
                         source_url=host+"/markets/equity/EQReports/HighLow?Flag=H")
        plan = dict(historical_replay=False, announcement_window_truncated=False, event_date=self.day,
                    policy="standard", announcement_from_date=self.day)
        self.manifest = dict(schema_version=2, requested_report_date=self.day, date_plan=plan,
                             started_at=stamp, finished_at=stamp, status="PARTIAL",
                             datasets=[self.quote, self.ann, self.high])
        self.step = dict(ok=False, status="PARTIAL", manifest=self.manifest)
        self.summary = dict(job="ingest-postmarket", date_tag=self.day, is_trading_day=True,
                            started_at_ist=stamp, finished_at_ist=stamp, status="PARTIAL_OR_BLOCKED",
                            steps={pm.ROOT: self.step})
        self.write()
        acq = dict(status="VERIFIED_EXPORT", source_rows=1, public_by_cutoff=1,
                   excluded_unknown_time=0, excluded_after_cutoff=0)
        row = dict(news_id="notice", scrip_code="123456", attachment="sample.pdf")
        ann = dict(acquisition=acq, rows=[row], total_raw=1, total_unique=1)
        meta = dict(is_trading_day=True, mode="POST_MARKET_REVIEW", session_date=self.day,
                    completion_time_ist=stamp)
        self.doc = dict(sop_version="V3.0_Rev1", generated_at_ist=stamp, run_metadata=meta,
                        incoming_evidence=dict(bse_announcements=ann))
        self.raw = {name: name.encode() for name in gate.NAMES}
        self.raw[gate.DIGEST] = pack(self.doc)
        for k,v in self.raw.items():
            (self.processed / k).write_bytes(v)
        self.sync = Mock()
        self.sync._daily_snapshot = ("folder", dict(self.raw))
        self.probe = self.enterContext(patch("titan.pipeline.publication_sync.snapshot", return_value=self.raw))
        self.preserve = self.enterContext(patch("titan.pipeline.withheld_review.preserve"))
        self.after = self.enterContext(patch.object(pm.archive, "after_sync"))

    def write(self):
        for item in self.manifest["datasets"]:
            folder = self.folder.parent / item["dataset"]
            folder.mkdir(exist_ok=True)
            saved = {k:v for k,v in item.items() if k not in ("execution_calendar_date", "date_policy")}
            (folder/"manifest.json").write_bytes(pm.archive.pack(saved))
        (self.folder.parent/"manifest.json").write_bytes(pm.archive.pack(self.manifest))
        (self.run/"ingest_summary.json").write_bytes(pm.archive.pack(self.summary))

    def receipt(self):
        return pm.partial_receipt(self.root, self.day, self.start)

    def binding(self):
        return dict(summary=self.receipt(), publication={k:pm.archive.checksum(v) for k,v in self.raw.items()})

    def collect(self, binding):
        return pm.capture(self.folder, self.day, self.start, self.start, recovery=binding)

    def release(self, scheduled=True, trading=True):
        gate.release(self.sync, "run-postmarket", self.root, self.day, self.start, scheduled, False, trading)
        self.sync.publish_daily.assert_not_called()
        self.after.assert_not_called()

    def test_verified_attachment_capture_without_release(self):
        bound = self.binding()
        self.assertTrue(bound["summary"])
        with self.assertRaises(ValueError):
            self.collect(None)
        started, staged = Event(), Event()

        def collect(*args, recovery):
            self.assertEqual(recovery, bound)
            rows, digest = self.collect(recovery)
            self.assertEqual(rows[0]["news"], "notice")
            self.assertEqual(digest, bound["publication"][gate.DIGEST])
            started.set()
            self.assertTrue(staged.wait(5))

        def stage():
            self.assertTrue(started.wait(5))
            staged.set()

        self.sync.sync_up.side_effect = stage
        with patch.object(pm, "scheduled", side_effect=collect) as work:
            self.release()
            work.assert_called_once()
        self.preserve.assert_called_once()
        self.assertEqual(self.preserve.call_args.args[-1], "UPSTREAM")

    def test_incomplete_current_day_even_with_prior_success(self):
        self.ann.update(status="FAILED", error="ValueError: Announcement ROWCNT changed again during verification")
        self.ann["daily_reconciliation"].append(dict(date=self.day, requests=[]))
        self.write()
        with patch.object(pm, "scheduled") as work:
            self.release()
            work.assert_not_called()
        self.probe.assert_not_called()
        self.preserve.assert_called_once()

    def test_day_gap_and_wrong_daily_count(self):
        self.ann["requested_from_date"] = self.manifest["date_plan"]["announcement_from_date"] = "2025-03-17"
        self.write()
        self.assertIsNone(self.receipt())
        self.ann["requested_from_date"] = self.manifest["date_plan"]["announcement_from_date"] = self.day
        self.ann["daily_reconciliation"][0]["expected_rows"] = 2
        self.write()
        self.assertIsNone(self.receipt())

    def test_ambiguous_denied_or_uncategorized_failure(self):
        for key, value in [("error","PermissionError: denied"), ("error","ValueError: HTTP 403"),
                           ("error","ValueError: unknown"), ("access_errors",[{"status":401}]),
                           ("responses",[{"http_status":429}]), ("page_http_status",403),
                           ("requested_report_date","2025-03-17"), ("status","ACCESS_BLOCKED")]:
            with self.subTest(key=key), patch.dict(self.quote, {key:value}):
                self.write()
                self.assertIsNone(self.receipt())
        self.high.update(status="FAILED", error="ValueError: Required data response not observed: MktHighLowDataNew/w")
        self.write()
        self.assertTrue(self.receipt())

    def test_receipt_start_is_exact_job_clock(self):
        self.assertTrue(self.receipt())
        self.summary["started_at_ist"] = (self.start - timedelta(microseconds=1)).isoformat()
        self.write()
        self.assertIsNone(self.receipt())

    def test_missing_sibling_stale_manifest_or_extra_steps(self):
        sibling = self.folder.parent/"high_low"/"manifest.json"
        sibling.unlink()
        self.assertIsNone(self.receipt())
        self.write()
        sibling.write_text("{}")
        self.assertIsNone(self.receipt())
        self.summary["steps"]["unexpected"] = {}
        self.write()
        self.assertIsNone(self.receipt())

    def test_changed_publication_page_summary_or_dom(self):
        bound = self.binding()
        for path in [*(self.processed/k for k in gate.NAMES), self.page, self.dom,
                     self.run/"ingest_summary.json"]:
            raw = path.read_bytes()
            with self.subTest(path=path), self.assertRaises(ValueError):
                path.write_bytes(raw+b" ")
                self.collect(bound)
            path.write_bytes(raw)

    def test_unavailable_digest_and_changed_identity(self):
        incoming = self.doc["incoming_evidence"]["bse_announcements"]
        for record, update in [(incoming["acquisition"], {"status":"UNAVAILABLE"}),
                               (incoming["rows"][0], {"attachment":"different.pdf"})]:
            with patch.dict(record, update), self.assertRaises(ValueError):
                self.raw[gate.DIGEST] = pm.archive.pack(self.doc)
                (self.processed/gate.DIGEST).write_bytes(self.raw[gate.DIGEST])
                self.collect(self.binding())

    def test_partial_only_one_attempt_and_same_deadline(self):
        with patch.object(pm, "seconds", return_value=90), patch.object(pm.subprocess, "run") as launch:
            launch.return_value.returncode = 1
            self.release()
            self.release()
            launch.assert_called_once()
            args = launch.call_args.args[0]
            self.assertEqual(pm.parse(args[-1]), self.binding())
            self.assertEqual((args[-2], launch.call_args.kwargs["timeout"]), ("80",90))
            self.assertEqual(self.preserve.call_count, 2)

    def test_partial_without_budget_or_valid_preflight(self):
        with patch.object(pm, "seconds", return_value=89), patch.object(pm.subprocess, "run") as launch:
            self.release()
            launch.assert_not_called()
        self.probe.side_effect = ValueError("unbound")
        with patch.object(pm, "scheduled") as work:
            self.release()
            self.release(scheduled=False)
            self.release(trading=False)
            work.assert_not_called()
        self.assertEqual(self.sync.sync_up.call_count, 4)

    def test_sync_failure_cannot_publish_or_retry(self):
        self.sync.sync_up.side_effect = OSError("quota")
        with patch.object(pm, "scheduled") as work, self.assertRaises(OSError):
            self.release()
        work.assert_called_once()
        self.sync.publish_daily.assert_not_called()
