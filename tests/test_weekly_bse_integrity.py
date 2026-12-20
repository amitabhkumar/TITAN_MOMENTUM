"""Offline checks of BSE weekly reference capture, including same-day error pages."""
import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from titan.ingest import bse_data as b


DAY = "2024-07-06"
WHEN = DAY + "T07:05:00+05:30"
START = DAY + "T07:00:00+05:30"
MASTER = dict(SCRIP_CD="500001", ISIN_NUMBER="INE001A01001", Status="Active", Segment="Equity")
ACTION = dict(scrip_code="500001", Ex_date="05 Jul 2024", Purpose="Bonus", exdate="20240705")
WINDOW = b.query_url(b._ACTION_DEFAULT, strSearch="S",
                     Fdate=(date.fromisoformat(DAY)-timedelta(days=370)).strftime("%Y%m%d"),
                     TDate=(date.fromisoformat(DAY)+timedelta(days=30)).strftime("%Y%m%d"))


class ReferenceChecks(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dest = Path(temp.name)
        self.result = dict(started_at=START, requested_report_date=DAY)
        self.page = MagicMock()
        state = patch.object(b, "snapshot_page", return_value={"links": []})
        state.start()
        self.addCleanup(state.stop)
        self.fetcher = patch.object(b, "browser_json", side_effect=AssertionError("unexpected request"))
        self.fetch = self.fetcher.start()
        self.addCleanup(self.fetcher.stop)

    def response(self, url, rows, number=1):
        name = f"response_{number:03}.json"
        blob = b.write_blob(self.dest, name, json.dumps(rows).encode())
        return dict(url=url, http_status=200, method="GET", content_type="application/json; charset=utf-8",
                    retrieved_at=WHEN, **blob)

    def run_capture(self, key, records):
        b.adapt(None, self.page, key, DAY, self.dest, records, self.result)

    def test_master_capture_avoids_submit_and_keeps_exception(self):
        rows = [MASTER, dict(MASTER, SCRIP_CD="500002", ISIN_NUMBER=None)]
        rec = self.response(b._ACTIVE_EQUITY, rows)
        self.run_capture("security_master", [rec])
        self.page.locator.assert_not_called()
        self.assertEqual(self.result["status"], "VALIDATED_SNAPSHOT")
        self.assertEqual(self.result["master_exceptions"], ["500002"])
        self.assertEqual(self.result["exports"][0]["rows"], 2)
        self.assertEqual(self.result["requests"][0]["sha256"], rec["sha256"])

    def test_action_capture_reuses_verified_body_and_time(self):
        rec = self.response(WINDOW, [ACTION])
        self.run_capture("corporate_actions", [rec])
        req, = self.result["requests"]
        self.assertEqual(req["retrieved_at"], WHEN)
        self.assertEqual(req["captured_file"], rec["file"])
        self.assertEqual(req["file"], "corporate_actions_window.json")
        self.assertEqual((self.dest / req["file"]).read_bytes(), (self.dest / rec["file"]).read_bytes())
        self.assertEqual(self.result["status"], "VALIDATED_DATED_RECORDS")

    def test_default_uses_one_existing_dated_query(self):
        rec = self.response(b._ACTION_DEFAULT, [ACTION])
        self.fetch.side_effect = None
        self.fetch.return_value = [ACTION], dict(url=WINDOW, retrieved_at=WHEN)
        self.run_capture("corporate_actions", [rec])
        self.fetch.assert_called_once_with(self.page, WINDOW, self.dest, "corporate_actions_window")

    def test_denied_or_missing_default_no_fetch(self):
        for key in ("security_master", "corporate_actions"):
            self.result["network_failures"] = [{"url": "https://api.bseindia.com/error_Bse.html"}]
            with self.assertRaisesRegex(ValueError, "error page"):
                self.run_capture(key, [])
        self.result["network_failures"] = []
        with self.assertRaises(ValueError):
            self.run_capture("corporate_actions", [])
        self.fetch.assert_not_called()
        self.page.locator.assert_not_called()

    def test_no_reissue_after_observed_but_unfinished_request(self):
        for key, url in (("security_master", b._ACTIVE_EQUITY), ("corporate_actions", WINDOW)):
            self.result["reference_requests"] = [{"url": url}]
            with self.assertRaisesRegex(ValueError, "already issued"):
                self.run_capture(key, [])
        self.page.locator.assert_not_called()
        self.fetch.assert_not_called()

    def test_master_rejects_wrong_group_duplicate_or_empty(self):
        for rows in ([], [MASTER, MASTER], [dict(MASTER, Status="Suspended")]):
            with self.assertRaises(ValueError):
                self.run_capture("security_master", [self.response(b._ACTIVE_EQUITY, rows)])
        self.assertFalse(b._same_request(b._ACTIVE_EQUITY.replace("Group=", "Group=X"), b._ACTIVE_EQUITY))

    def test_reject_untrusted_or_wrong_date_or_duplicate_filters(self):
        for url in (WINDOW.replace("api.bseindia.com", "api.example.org"),
                    WINDOW.replace("scripcode=", "scripcode=500001"),
                    WINDOW + "&scripcode=", b.query_url(WINDOW, TDate="20240707")):
            with self.assertRaises(ValueError):
                self.run_capture("corporate_actions", [self.response(url, [ACTION])])

    def test_no_retry_on_capture_or_integrity_failure(self):
        rec = self.response(WINDOW, [ACTION])
        for changes in (dict(sha256="0"*64), dict(method="POST"), dict(http_status=403),
                        dict(content_type="text/html"), dict(capture_error="Failed"),
                        dict(retrieved_at=DAY + "T06:55:00+05:30"),
                        dict(retrieved_at="2024-07-07T07:05:00+05:30")):
            with self.assertRaises(ValueError):
                self.run_capture("corporate_actions", [dict(rec, **changes)])
        self.fetch.assert_not_called()

    def test_conflicting_actions_do_not_silently_choose_last(self):
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            self.run_capture("corporate_actions", [self.response(WINDOW, [ACTION]),
                             self.response(WINDOW, [dict(ACTION, Purpose="Split")], 2)])
        self.assertFalse(self.result["exports"])

    def test_inconsistent_dates_and_empty_purpose_rejected(self):
        for row in (dict(ACTION, exdate="20240704"), dict(ACTION, Purpose="")):
            with self.assertRaises(ValueError):
                self.run_capture("corporate_actions", [self.response(WINDOW, [row])])

    def test_non_json_and_redirect_rejected_before_decoding(self):
        self.fetcher.stop()
        for url in ("https://api.bseindia.com/error_Bse.html", WINDOW):
            self.page.evaluate.return_value = dict(status=200, url=url, text="\n<html>Error</html>")
            with self.assertRaisesRegex(ValueError, "redirected|HTML"):
                b.browser_json(self.page, WINDOW, self.dest, "corporate_actions_window")

    def test_error_page_recorded_without_repeating_requests(self):
        handlers = {}
        self.page.on.side_effect = lambda k, f: handlers.update({k:f})
        self.page.locator.return_value.inner_text.return_value = "List of Securities"
        self.page.goto.return_value = SimpleNamespace(status=200)
        req = SimpleNamespace(method="GET",url=b._ACTIVE_EQUITY)
        resp = SimpleNamespace(url="https://api.bseindia.com/error_Bse.html", headers={"content-type":"text/html"},
                               status=200, request=req)
        def on_ready(*args, **kwargs):
            handlers["request"](req)
            handlers["response"](resp)
        self.page.wait_for_load_state.side_effect = on_ready
        ctx = MagicMock()
        ctx.new_page.return_value = self.page
        with patch.object(b, "snapshot_page", return_value=dict(title="List of Securities", inputs=[], tables=[])):
            receipt = b.collect_one(ctx, "security_master", DAY, self.dest)
        self.assertEqual(receipt["status"], "FAILED")
        self.assertEqual(receipt["reference_requests"][0]["url"], b._ACTIVE_EQUITY)
        self.assertEqual(receipt["network_failures"][0]["url"], resp.url)
        self.assertFalse(receipt["exports"])
        self.fetch.assert_not_called()
