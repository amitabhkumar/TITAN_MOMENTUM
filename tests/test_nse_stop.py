"""Offline refusal and prior-close regressions. No exchange calls."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from titan.ingest import nse_reports, nse_stop, orchestrator, prior_close, reference_data
from titan.ingest.nse_reports import IST

DAY = "2025-01-13"
CLOCK = datetime(2025, 1, 14, 7, 20, tzinfo=IST)
FAIL = "NseAccessDenied: NSE access denied: https://www.nseindia.in/all-reports (HTTP 403, title='Access Denied')"


class TestNseStop(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "staging"
        self.calls = {k: Mock(return_value={"status": "COMPLETE"}) for k in
                      (*nse_stop.NSE_STEPS, "bse_bhavcopy", "bse_data", "bse_weekly")}
        self.ledger = Mock()

    def ingest(self, job="ingest-morning", now=CLOCK):
        return orchestrator.run_ingest_job(job, now_ist=now, staging_root=self.root,
                                           connectors_override=self.calls, watermark_ledger=self.ledger)

    def test_morning_one_denial_held_even_across_independent_steps(self):
        self.calls["nse_market_data"].return_value = dict(
            status="PARTIAL_OR_BLOCKED", report_date=DAY,
            files={"indices": {"status": "UNAVAILABLE", "reason": FAIL}})
        saved = self.root / "ingest-morning" / "2025-01-14" / "nse_reports" / "manifest.json"
        saved.parent.mkdir(parents=True)
        saved.write_bytes(b"old-evidence")
        result = self.ingest()
        self.assertEqual(result["status"], "PARTIAL")
        for name in ("nse_reports", "nse_deals", "reference_data"):
            self.calls[name].assert_not_called()
            s = result["steps"][name]
            self.assertFalse(s["ok"])
            self.assertEqual(s["status"], "BLOCKED_PRIOR_NSE_DENIAL")
            self.assertEqual(s["manifest"]["report_date"], DAY)
            self.assertEqual(s["manifest"]["blocked_by"], "nse_market_data")
            self.assertIs(s["manifest"]["network_attempted"], False)
            self.assertNotIn("reports_page", s["manifest"])
        self.assertEqual(saved.read_bytes(), b"old-evidence")
        self.ledger.record_attempt.assert_not_called()
        self.calls["bse_bhavcopy"].assert_called_once()
        self.calls["bse_data"].assert_called_once()
        self.calls["nse_market_data"].return_value = {"status": "COMPLETE"}
        self.assertEqual(self.ingest()["status"], "COMPLETE")

    def test_eod_file_and_page_denials(self):
        for code in (401, 403, 429):
            for obs in ({"file_http_statuses": [302, code]}, {"page_http_status": code}):
                self.calls["nse_market_data"].return_value = dict(
                    status="PARTIAL_OR_BLOCKED", report_date=DAY, datasets=[{"observation": obs}])
                r = self.ingest("ingest-eod", datetime(2025, 1, 13, 20, 45, tzinfo=IST))
                self.assertEqual(r["status"], "PARTIAL")
                self.calls["nse_reports"].assert_not_called()
                self.calls["nse_deals"].assert_not_called()
                self.calls["reference_data"].assert_not_called()
                self.assertTrue(r["steps"]["bse_data"]["ok"])

    def test_reports_and_deals_can_be_first_refusal(self):
        self.calls["nse_reports"].return_value = dict(status="FAILED", reports_page={"status": 403})
        self.ingest()
        self.calls["nse_deals"].assert_not_called()
        self.calls["nse_reports"].return_value = {"status": "COMPLETE"}
        self.calls["nse_deals"].return_value = dict(status="PARTIAL_OR_BLOCKED", navigation_error=FAIL)
        self.ingest()
        self.calls["nse_deals"].assert_called_once()
        self.calls["reference_data"].assert_not_called()

    def test_denial_exception_and_weekly_reference_stop(self):
        self.calls["reference_data"].side_effect = nse_reports.NseAccessDenied("request refused")
        result = self.ingest("ingest-weekly", datetime(2025, 1, 18, 6, 50, tzinfo=IST))
        self.assertEqual(result["status"], "PARTIAL")
        self.calls["bse_weekly"].assert_called_once()
        self.calls["nse_reports"].assert_not_called()

    def test_unrelated_errors_and_bse_denial_do_not_propagate(self):
        self.calls["nse_market_data"].return_value = dict(status="BLOCKED", error="HTTP 404")
        self.calls["bse_bhavcopy"].return_value = dict(status="BLOCKED", error="HTTP 403")
        self.assertEqual(self.ingest()["status"], "PARTIAL")
        for name in ("nse_reports", "nse_deals", "reference_data"):
            self.calls[name].assert_called_once()

    def test_reference_first_denial_stops_sector_etf_actions(self):
        session = Mock()
        session.get.return_value.status_code = 403
        result = reference_data.run_reference_data_ingest(now_ist=CLOCK, session=session, output_dir=self.root)
        session.get.assert_called_once()
        self.assertTrue(nse_stop.denied(result))
        self.assertEqual(result["status"], "FAILED")
        self.assertFalse(result["fetches"]["ca_feed"]["network_attempted"])

    def test_mid_sector_denial_preserves_previous_rows(self):
        session = Mock()
        session.get.side_effect = [Mock(status_code=200, content=b"SYMBOL,ISIN\nTEST,TEST001\n"),
                                   Mock(status_code=200, content=b"SYMBOL,ISIN\nTEST,TEST001\n"),
                                   Mock(status_code=429)]
        result = reference_data.run_reference_data_ingest(now_ist=CLOCK, session=session, output_dir=self.root)
        self.assertEqual(session.get.call_count, 3)
        self.assertEqual(result["status"], "PARTIAL")
        self.assertEqual(result["fetches"]["symbol_sector_map"]["indices_loaded"], 1)
        self.assertFalse(result["fetches"]["etf_list"]["network_attempted"])

    def test_reuse_exact_prior_prices_only_then_stop_at_first_refusal(self):
        del self.calls["nse_market_data"]
        path = self.root / "ingest-eod" / DAY / "nse_market_data"
        path.mkdir(parents=True)
        receipt = dict(report_date=DAY, finished_at=DAY+"T21:00:00+05:30", datasets=[])
        files = [("indices", "ind_close_all_13012025.csv",
                  b"Index Name,Index Date,Closing Index Value\nTEST,13-01-2025,1\n"),
                 ("equity_delivery", "sec_bhavdata_full_13012025.csv",
                  b"SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY\n"
                  b"TEST,EQ,13-Jan-2025,1,1,1,1,1,1,1\n")]
        for kind, name, body in files:
            (path / name).write_bytes(body)
            receipt["datasets"].append(dict(dataset=kind, file=name, status="VALIDATED_DATED_CSV",
                                            sha256=sha256(body).hexdigest()))
        (path / "manifest.json").write_text(json.dumps(receipt))
        self.calls["nse_reports"].return_value = dict(status="FAILED", report_date=DAY, error=FAIL)
        with patch.object(prior_close.nse_market_data, "collect", return_value={"error": FAIL}) as fetch:
            result = self.ingest()
            fetch.assert_not_called()
            self.assertEqual(result["steps"]["nse_market_data"]["manifest"]["files"]["indices"]["status"],
                             "REUSED")
            self.assertEqual(result["steps"]["nse_deals"]["manifest"]["blocked_by"], "nse_reports")
            (path / files[0][1]).write_bytes(b"changed")
            result = self.ingest()
            self.assertEqual(fetch.call_args.kwargs["selected_kinds"], ["indices"])
            self.assertEqual(result["steps"]["nse_deals"]["manifest"]["blocked_by"], "nse_market_data")
            self.calls["nse_reports"].assert_called_once()
            self.calls["nse_deals"].assert_not_called()
            self.calls["reference_data"].assert_not_called()

    def test_no_download_event_preserves_denial_observation(self):
        page = Mock()
        def timeout(*args, **kwargs):
            callback = page.on.call_args.args[1]
            callback(Mock(url="https://nsearchives.nseindia.in/data.csv", status=403))
            raise TimeoutError("no download")
        page.expect_download.side_effect = timeout
        item = {}
        with self.assertRaises(nse_reports.NseAccessDenied):
            nse_reports._card_download(page, Mock(), item)
        page.remove_listener.assert_called_once()
        self.assertEqual(item["denial_during_click_http"], 403)

    def test_visible_http_200_challenge_is_a_denial(self):
        with self.assertRaises(nse_reports.NseAccessDenied):
            nse_reports.check_nse_access("https://www.nseindia.in/all-reports", 200, "Verify you are human")
