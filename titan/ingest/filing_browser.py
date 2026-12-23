"""A bounded, visible browser download of an exact link seen by the normal BSE collector."""
from contextlib import ExitStack
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from titan.ingest.bse_data import page_blocked
from titan.ingest.filing_archive import MAX_BYTES, attachment


class Browser:
    def __enter__(self):
        self.stack = ExitStack()
        self.page = None
        return self

    def __exit__(self, *args):
        self.stack.close()

    def open(self):
        from playwright.sync_api import sync_playwright
        path = Path(self.stack.enter_context(TemporaryDirectory()))
        profile = path / "Default"
        profile.mkdir()
        (profile / "Preferences").write_text(json.dumps({"plugins": {"always_open_pdf_externally": True}}))
        pw = self.stack.enter_context(sync_playwright())
        context = pw.chromium.launch_persistent_context(str(path), headless=False, accept_downloads=True)
        self.stack.callback(context.close)
        page = context.new_page()
        response = page.goto("https://www.bseindia.com/corporates/ann",
                             wait_until="domcontentloaded", timeout=20000)
        if not response or response.status != 200 or page_blocked(page.locator("body").inner_text(timeout=5000)):
            raise PermissionError("Listing unavailable")
        self.page = page

    def download(self, url):
        from playwright.sync_api import Error
        if not attachment(url):
            raise ValueError("Untrusted link")
        if self.page is None:
            self.open()
        page = self.page
        with page.expect_download(timeout=20000) as event:
            link = page.locator('a[href="' + url + '"]').filter(visible=True)
            if link.count() == 1:
                link.click(timeout=10000)
            else:
                # Older pages may no longer be visible. Use only the exact previously displayed URL.
                try:
                    response = page.goto(url, wait_until="commit", timeout=15000)
                    if response is None or response.status != 200:
                        raise PermissionError("File access denied")
                except Error as exc:
                    if "ERR_ABORTED" not in str(exc) and "Download is starting" not in str(exc):
                        raise
        file = event.value
        try:
            if file.url != url or file.failure():
                raise ValueError("Unverified download")
            path = file.path()
            if not path or path.stat().st_size > MAX_BYTES:
                raise ValueError("Download size")
            return path.read_bytes()
        finally:
            file.delete()
