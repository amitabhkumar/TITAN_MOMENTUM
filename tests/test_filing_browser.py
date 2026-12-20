from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock

from titan.ingest.filing_browser import LIVE, FilingBrowser, native_pdf, verify_listing

LIST = "https://www.bseindia.com/corporates/announcements"
URL = LIVE + "abc-124.pdf"


class FilingBrowserTest(TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.path = Path(root.name) / "test.pdf"
        self.path.write_bytes(b"%PDF-1.4\n%%EOF")
        self.page = Mock(url=LIST)
        self.download = Mock(url=URL)
        self.download.failure.return_value = None
        self.download.path.return_value = self.path
        self.page.expect_download.return_value = nullcontext(SimpleNamespace(value=self.download))
        self.page.goto.side_effect = RuntimeError("Download is starting")

    def fetch(self, url=URL, limit=100):
        return native_pdf(self.page, LIST, url, limit, RuntimeError)

    def test_public_redirect_requires_controls(self):
        self.page.goto.side_effect = None
        self.page.goto.return_value.status = 200
        self.page.locator.return_value.inner_text.return_value = "BSE"
        self.assertEqual(verify_listing(self.page), LIST)
        self.page.get_by_role.return_value.wait_for.assert_called_once()
        self.page.url = "https://www.bseindia.com.example.org/path"
        with self.assertRaises(ValueError):
            verify_listing(self.page)

    def test_one_native_download(self):
        self.assertEqual(self.fetch(), self.path.read_bytes())
        self.page.goto.assert_called_once_with(URL, referer=LIST, wait_until="commit", timeout=30000)

    def test_no_unapproved_route(self):
        for url in (URL + "?next=1", LIVE+"../a.pdf", LIVE+"a.aspx", "https://example.org/abc.pdf"):
            with self.assertRaises(ValueError):
                self.fetch(url)
        self.page.goto.assert_not_called()

    def test_landing_page_is_not_a_download(self):
        self.page.goto.side_effect = None
        self.page.goto.return_value.status = 403
        with self.assertRaisesRegex(ValueError, "403"):
            self.fetch()

    def test_mismatch_html_truncation_and_size(self):
        self.download.url = URL.replace("abc", "def")
        with self.assertRaises(ValueError):
            self.fetch()
        self.download.url = URL
        with self.assertRaises(ValueError):
            self.fetch(limit=3)
        for data in (b"HTML", b"%PDF-1.4"):
            self.path.write_bytes(data)
            with self.assertRaises(ValueError):
                self.fetch()

    def test_no_browser_start_before_valid_url_or_after_failure(self):
        b = FilingBrowser()
        b.open = Mock(side_effect=TimeoutError)
        with self.assertRaises(ValueError):
            b.fetch("https://example.org/xyz.pdf", 200)
        b.open.assert_not_called()
        with self.assertRaises(TimeoutError):
            b.fetch(URL, 200)
        with self.assertRaises(ValueError):
            b.fetch(LIVE+"second.pdf", 200)
        b.open.assert_called_once()
        b.close()

    def test_explicit_archive(self):
        url = URL.replace("/AttachLive/", "/AttachHis/")
        self.download.url = url
        self.assertEqual(self.fetch(url), self.path.read_bytes())
        self.page.goto.assert_called_once_with(url, referer=LIST, wait_until="commit", timeout=30000)

    def test_archive_rejects_mismatch(self):
        with self.assertRaises(ValueError):
            self.fetch(URL.replace("/AttachLive/", "/AttachHis/"))

    def test_archive_component_checks(self):
        for tail in ("../abc.pdf", "%2Fabc.pdf", "a.pdf?mirror=x", "/abc.pdf", "a.pdf#fragment"):
            with self.assertRaises(ValueError):
                self.fetch(LIVE.replace("AttachLive", "AttachHis") + tail)
        self.page.goto.assert_not_called()

    def browser_with_response(self, status):
        b = FilingBrowser()
        b.page, b.listing, b.error_type = self.page, LIST, RuntimeError
        self.page.goto.side_effect = None
        self.page.goto.return_value = SimpleNamespace(status=status, url=URL)
        self.page.locator.return_value.inner_text.return_value = "BSE Corporate Announcements"
        self.page.get_by_role.return_value.is_visible.return_value = True
        return b

    def test_missing_file_no_retry(self):
        b = self.browser_with_response(404)
        with self.assertRaisesRegex(ValueError, "HTTP 404"):
            b.fetch(URL, 100)
        self.assertFalse(b.stopped)
        self.assertEqual(self.page.goto.call_count, 1)
        self.download.url = LIVE + "next.pdf"
        self.page.goto.side_effect = RuntimeError("Download is starting")
        self.assertEqual(b.fetch(self.download.url, 100), self.path.read_bytes())
        self.assertEqual(b.attempts, 2)

    def test_changed_page_stops(self):
        b = self.browser_with_response(404)
        self.page.get_by_role.return_value.is_visible.return_value = False
        with self.assertRaises(ValueError):
            b.fetch(URL, 100)
        self.assertTrue(b.stopped)

    def test_redirect_stops(self):
        b = self.browser_with_response(404)
        self.page.goto.return_value.url = LIVE + "redirect.pdf"
        with self.assertRaises(ValueError):
            b.fetch(URL, 100)
        self.assertTrue(b.stopped)

    def test_access_failure_stops(self):
        for status in (403, 429, 500):
            b = self.browser_with_response(status)
            with self.assertRaises(ValueError):
                b.fetch(URL, 100)
            self.assertTrue(b.stopped)
