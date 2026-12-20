"""Native BSE announcement downloads for the bounded current session only."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from titan.ingest.bse_data import page_blocked

ORIGIN = "https://www.bseindia.com"
ANNOUNCEMENTS = ORIGIN + "/corporates/ann.html"
LIVE = ORIGIN + "/xml-data/corpfiling/AttachLive/"
ARCHIVE = ORIGIN + "/xml-data/corpfiling/AttachHis/"


class MissingFiling(ValueError):
    """A single confirmed missing PDF on a still healthy exchange page."""


def attachment(url):
    # Only an explicit exchange URL can select the archive. Never guess a
    # second URL, retry a failed download or expand the session window.
    return isinstance(url, str) and any(
        url.startswith(prefix) and re.fullmatch(r"[a-zA-Z0-9_-]+\.pdf", url[len(prefix):], re.I)
        for prefix in (LIVE, ARCHIVE)
    )


def public_page(url):
    parsed = urlsplit(url)
    return parsed.scheme == "https" and parsed.netloc in {"bseindia.com", "www.bseindia.com"}


def verify_listing(page):
    """BSE may redirect the legacy entry point to a newer official page."""
    for url in ("https://bseindia.com", ANNOUNCEMENTS):
        response = page.goto(url, wait_until="domcontentloaded", timeout=50000)
        if (not response or response.status != 200 or not public_page(page.url)
                or page_blocked(page.locator("body").inner_text(timeout=10000))):
            raise ValueError("BSE announcement page unavailable or challenged")
    for control in ("from", "to"):
        page.locator(f"#corporates-ann-{control}-date").wait_for(state="visible", timeout=20000)
    page.get_by_role("button", name="Submit", exact=True).wait_for(state="visible", timeout=15000)
    if not public_page(page.url):
        raise ValueError("Unexpected BSE listing origin")
    return page.url


def native_pdf(page, listing, url, limit, error_type):
    if not public_page(listing) or page.url != listing or not attachment(url) or limit <= 0:
        raise ValueError("Invalid BSE attachment context")
    with page.expect_download(timeout=32000) as event:
        try:
            response = page.goto(url, referer=listing, wait_until="commit", timeout=30000)
        except error_type as exc:
            if "Download is starting" not in str(exc) and "ERR_ABORTED" not in str(exc):
                raise
        else:
            if response is not None:
                if response.status == 404 and response.url == url and page.url == listing:
                    # A redirect, challenge, or lost session must still stop the venue.
                    text = page.locator("body").inner_text(timeout=5000)
                    if (text.strip() and not page_blocked(text)
                            and page.get_by_role("button", name="Submit", exact=True).is_visible()):
                        raise MissingFiling("BSE HTTP 404 for this attachment")
                raise ValueError(f"Expected BSE download, received HTTP {response.status}")
    download = event.value
    if download.url != url or download.failure():
        raise ValueError("Unexpected BSE attachment source or transfer failure")
    path = download.path()
    if path is None or not 0 < path.stat().st_size <= limit:
        raise ValueError("BSE download outside byte allowance")
    raw = path.read_bytes()
    if not raw.startswith(b"%PDF-") or b"%%EOF" not in raw[-4096:]:
        raise ValueError("Invalid BSE PDF envelope")
    return raw


class FilingBrowser:
    """One lazy context. A transport error stops this venue for this scan."""
    def __init__(self):
        self.stack = ExitStack()
        self.page = None
        self.stopped = False
        self.attempts = 0

    def open(self):
        from playwright.sync_api import sync_playwright, Error
        self.error_type = Error
        where = self.stack.enter_context(TemporaryDirectory())
        prefs = Path(where) / "Default"
        prefs.mkdir()
        (prefs / "Preferences").write_text(json.dumps({"plugins": {"always_open_pdf_externally": True}}))
        pw = self.stack.enter_context(sync_playwright())
        allowed = {"PATH","LANG","HOME","TZ","PLAYWRIGHT_BROWSERS_PATH","DISPLAY","XAUTHORITY"}
        env = {k:v for k,v in os.environ.items() if k in allowed}
        ctx = pw.chromium.launch_persistent_context(
            where, headless=os.getenv("PLAYWRIGHT_HEADLESS", "false").lower()=="true",
            env=env, accept_downloads=True, args=["--no-sandbox","--disable-dev-shm-usage"])
        self.stack.callback(ctx.close)
        self.page = ctx.pages[0]
        self.listing = verify_listing(self.page)

    def fetch(self, url, limit):
        if not attachment(url) or self.stopped:
            raise ValueError("BSE browser unavailable for this attachment")
        try:
            if self.page is None:
                self.open()
            self.attempts += 1
            return native_pdf(self.page, self.listing, url, limit, self.error_type)
        except MissingFiling:
            raise
        except Exception:
            self.stopped = True
            raise

    def close(self):
        self.stack.close()
