"""Offline worker tests. Simulate events, never an exchange or a Drive client."""
import sys
from time import monotonic
from types import SimpleNamespace as Obj
from unittest import TestCase
from unittest.mock import MagicMock, Mock, patch

from titan.ingest import filing_archive as ar
from titan.ingest.filing_browser import Browser
from tests.test_r05_archive import DAY, document, sample
from tests.test_held_filings import Memory


class BrowserError(Exception):
    pass


class AcquisitionStages(TestCase):
    def setUp(self):
        api = MagicMock()
        api.Error = BrowserError
        self.enterContext(patch.dict(sys.modules, {"playwright.sync_api": api}))
        self.browser = self.enterContext(Browser())
        self.drive = Memory()
        self.launch = api.sync_playwright.return_value.__enter__.return_value.chromium.launch_persistent_context
        self.page = self.launch.return_value.new_page.return_value
        self.listing = Obj(status=200)
        self.page.goto.return_value = self.listing
        self.page.locator.return_value.inner_text.return_value = "Corporate announcements"
        self.link = self.page.locator.return_value.filter.return_value
        self.link.count.return_value = 1
        self.download = self.page.expect_download.return_value.__enter__.return_value.value
        self.item = sample(1)
        self.raw = document(self.item["code"])
        self.download.url = self.item["url"]
        self.download.failure.return_value = None
        self.download.path.return_value.stat.return_value.st_size = len(self.raw)
        self.download.path.return_value.read_bytes.return_value = self.raw
        self.events = {}
        self.page.on.side_effect = self.events.__setitem__
        self.page.remove_listener.side_effect = lambda name, handler: self.assertIs(self.events.pop(name), handler)
        self.link.click.side_effect = lambda **kw: self.transport(200)

    def transport(self, status):
        request = Obj(url=self.download.url, method="GET")
        self.events["request"](request)
        if status is not None:
            self.events["response"](Obj(request=request, url=request.url, status=status))

    def capture(self, *, items=None, collector=None, seconds=300):
        self.outcomes = {}
        status = ar.process(items or [self.item], {}, DAY, ar.Archive(self.drive),
                            collector or self.browser.download, monotonic()+seconds,
                            withheld="a"*64, outcomes=self.outcomes)
        self.assertFalse(self.events)
        self.assertEqual(status["capture_outcomes_sha256"], ar.checksum(ar.pack(self.outcomes)))
        return self.record()["stages"]

    def record(self):
        return self.outcomes[ar.request_key(self.item)]

    def test_untrusted_address_stops_before_listing(self):
        self.item["url"] = "https://invalid.example/path.pdf"
        with self.assertRaisesRegex(ValueError, "Archive URL conflict"):
            self.capture()
        self.assertEqual(self.record()["result"], "QUARANTINED")
        self.assertEqual(self.record()["stages"], dict(ar.new_stages(), validation="FAILED"))
        self.launch.assert_not_called()

    def test_listing_exception_no_http_inferred(self):
        self.page.goto.side_effect = TimeoutError()
        self.assertEqual(self.capture(), dict(ar.new_stages(), listing="FAILED"))
        self.link.click.assert_not_called()

    def test_listing_access_refused_no_attachment_started(self):
        self.listing.status = 403
        s = self.capture(items=[self.item, sample(0)])
        self.assertEqual(s, dict(ar.new_stages(), listing="FAILED", listing_http=403))
        self.assertTrue(self.record()["attempted"])  # Collector invoked only.
        self.assertEqual(self.record()["reason"], "PermissionError")
        self.assertEqual(self.outcomes[ar.request_key(sample(0))]["stages"], ar.new_stages())
        self.page.expect_download.assert_not_called()
        self.page.goto.assert_called_once()

    def test_listing_challenge_despite_http_success(self):
        self.page.locator.return_value.inner_text.return_value = "Access Denied"
        self.assertEqual(self.capture(), dict(ar.new_stages(), listing="FAILED", listing_http=200))
        self.link.click.assert_not_called()

    def test_attachment_refused_is_distinct_from_listing_failure(self):
        self.link.click.side_effect = lambda **kw: self.transport(403)
        s = self.capture()
        self.assertEqual(s, dict(ar.new_stages(), listing="OK", listing_http=200, request="OK",
                                 response="FAILED", attachment_http=403, download="FAILED"))
        self.assertEqual(self.record()["reason"], "PermissionError")
        self.link.click.assert_called_once()
        self.download.delete.assert_called_once()
        self.assertNotIn("returned_at", self.record())

    def test_exact_pinned_navigation_observes_404_without_inventing_cause(self):
        self.link.count.return_value = 0
        req = Obj(url=self.item["url"], method="GET")
        self.page.goto.side_effect = [self.listing, Obj(url=req.url, request=req, status=404)]
        s = self.capture()
        self.assertEqual((s["request"], s["response"], s["attachment_http"]), ("OK", "FAILED", 404))
        self.assertEqual(self.page.goto.call_count, 2)
        self.link.click.assert_not_called()
        self.assertEqual(self.record()["result"], "UNAVAILABLE")

    def test_transport_observed_without_response(self):
        def lost_response(**kwargs):
            self.transport(None)
            raise TimeoutError()
        self.link.click.side_effect = lost_response
        s = self.capture()
        self.assertEqual((s["request"], s["response"], s["download"]), ("OK", "UNKNOWN", "FAILED"))
        self.assertIsNone(s["attachment_http"])
        self.link.click.assert_called_once()

    def test_no_observed_request_is_not_assumed_even_on_download(self):
        self.link.click.side_effect = None
        s = self.capture()
        self.assertEqual((s["request"], s["response"], s["download"]), ("UNKNOWN", "UNKNOWN", "OK"))
        self.assertIsNone(s["attachment_http"])
        self.assertEqual(self.record()["result"], "ARCHIVED")

    def test_preflight_is_not_an_attachment_request(self):
        def preflight(**kwargs):
            req = Obj(url=self.download.url, method="OPTIONS")
            self.events["request"](req)
            self.events["response"](Obj(request=req, url=req.url, status=200))
            raise TimeoutError()
        self.link.click.side_effect = preflight
        s = self.capture()
        self.assertEqual((s["request"], s["response"], s["attachment_http"]), ("UNKNOWN", "UNKNOWN", None))
        self.assertEqual(s["download"], "FAILED")
        self.link.click.assert_called_once()

    def test_unrelated_response_not_attributed_to_download(self):
        def unrelated(**kwargs):
            self.transport(None)
            for url in (self.download.url, sample(99)["url"]):
                self.events["response"](Obj(request=Obj(url=url), url=url, status=404))
        self.link.click.side_effect = unrelated
        s = self.capture()
        self.assertEqual((s["request"], s["response"], s["attachment_http"]), ("OK", "UNKNOWN", None))
        self.assertEqual(s["readback"], "OK")

    def test_success_then_reused_listing_fresh_request(self):
        def sequential(**kwargs):
            self.download.url = sample(2-self.link.click.call_count)["url"]
            self.transport(200 if self.link.click.call_count == 1 else None)
        self.link.click.side_effect = sequential
        s = self.capture(items=[self.item, sample(0)])
        self.assertEqual(s, dict(listing="OK", request="OK", response="OK", download="OK",
                                 validation="OK", storage="OK", readback="OK", listing_http=200,
                                 attachment_http=200))
        again = self.outcomes[ar.request_key(sample(0))]["stages"]
        self.assertEqual(again, dict(s, listing="REUSED", response="UNKNOWN",
                                     listing_http=None, attachment_http=None))
        self.assertEqual(self.launch.call_args.kwargs["headless"], False)
        self.page.goto.assert_called_once()

    def test_cached_archive_no_new_http_evidence(self):
        self.capture()
        s = self.capture()
        self.assertEqual(s, dict(ar.new_stages(), download="REUSED"))
        self.link.click.assert_called_once()
        self.assertFalse(self.record()["attempted"])

    def test_shared_url_local_evidence_revalidation(self):
        second = dict(self.item, news="alias")
        self.capture(items=[self.item, second])
        row, = [r for r in self.outcomes.values() if not r["attempted"]]
        self.assertEqual(row["stages"], dict(ar.new_stages(), download="REUSED", validation="OK",
                                              storage="OK", readback="OK"))
        self.link.click.assert_called_once()

    def test_non_pdf_is_not_a_download_failure(self):
        self.download.path.return_value.read_bytes.return_value = b"<html>not original</html>"
        s = self.capture()
        self.assertEqual((s["response"], s["download"], s["validation"]), ("OK", "OK", "FAILED"))
        self.assertEqual(self.record()["result"], "QUARANTINED")
        self.assertEqual(s["storage"], "NOT_RUN")

    def test_malformed_pdf_is_quarantined_not_credited(self):
        self.download.path.return_value.read_bytes.return_value = b"%PDF-broken"
        s = self.capture()
        self.assertEqual((s["response"], s["download"], s["validation"]), ("OK", "OK", "FAILED"))
        self.assertEqual((s["storage"], s["readback"]), ("NOT_RUN", "NOT_RUN"))
        self.assertTrue(any(k.startswith("quarantine-") for k in self.drive.raw))
        self.assertEqual(self.record()["result"], "QUARANTINED")

    def test_transport_success_download_failure(self):
        self.download.failure.return_value = "canceled"
        s = self.capture()
        self.assertEqual((s["response"], s["download"], s["validation"]), ("OK", "FAILED", "NOT_RUN"))
        self.download.delete.assert_called_once()
        self.assertEqual(self.record()["result"], "UNAVAILABLE")

    def test_opaque_collector_no_guessing(self):
        opaque = Mock(side_effect=PermissionError("not for a portable receipt"))
        s = self.capture(collector=opaque)
        self.assertEqual(s, dict(ar.new_stages(), listing="UNKNOWN", request="UNKNOWN",
                                 response="UNKNOWN", download="UNKNOWN"))
        self.assertNotIn("portable receipt", str(self.record()))
        opaque.assert_called_once()

    def test_no_attempt_after_budget_expiry(self):
        self.assertEqual(self.capture(seconds=0), ar.new_stages())
        self.assertFalse(self.record()["attempted"])
        self.launch.assert_not_called()

    def check_save_failure(self, error, storage, readback):
        create = self.drive.create_bytes
        writes = []
        def save(folder, name, data, **kw):
            if name.endswith(".zip"):
                writes.append(name)
                if error:
                    raise error
            return create(folder, name, data, **kw)
        self.drive.create_bytes = save
        if not error:
            get = self.drive.download_bytes
            self.drive.download_bytes = lambda name: b"changed" if name.endswith(".zip") else get(name)
        with self.assertRaises(error or ValueError):
            self.capture()
        row = self.record()
        s = row["stages"]
        self.assertEqual((s["validation"], s["storage"], s["readback"]), ("OK", storage, readback))
        self.assertEqual(row["result"], "PENDING")
        self.assertNotIn("readback_at", row)
        self.link.click.assert_called_once()
        self.assertEqual(len(writes), 1)

    def test_audited_write_only_transport_cannot_get_readback_credit(self):
        store = Obj(files={}, previous=lambda: ([], None), recorded=lambda _: False, put=Mock())
        outcomes = {}
        with self.assertRaisesRegex(ValueError, "requires archive readback"):
            ar.process([self.item], {}, DAY, store, lambda _: self.raw, monotonic()+300,
                       outcomes=outcomes)
        row, = outcomes.values()
        self.assertEqual((row["result"], row["stages"]["readback"]), ("PENDING", "NOT_RUN"))
        self.assertNotIn("readback_at", row)
        self.assertFalse(any(call.args[0].endswith(".zip") for call in store.put.call_args_list))

    def test_archive_denied(self):
        self.check_save_failure(PermissionError, "FAILED", "NOT_RUN")

    def test_archive_commit_unknown(self):
        self.check_save_failure(TimeoutError, "UNKNOWN", "NOT_RUN")

    def test_archive_readback_mismatch(self):
        self.check_save_failure(None, "OK", "FAILED")
