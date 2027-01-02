"""A bounded, visible browser download of an exact link seen by the normal BSE collector."""
from contextlib import ExitStack
from contextvars import ContextVar
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from titan.ingest.bse_data import page_blocked
from titan.ingest.filing_archive import MAX_BYTES, attachment, new_stages

# The worker also accepts plain one-argument collectors. Never infer what an
# opaque collector did from its exception class, or carry over the last URL.
_trace = ContextVar("filing_acquisition", default=None)


def collect_once(collect, url, stages):
    stages.update(listing="UNKNOWN", request="UNKNOWN", response="UNKNOWN", download="UNKNOWN")
    token = _trace.set(stages)
    try:
        raw = collect(url)
        if not isinstance(raw, bytes):
            stages["download"] = "FAILED"
            raise ValueError("No attachment bytes")
        stages["download"] = "OK"
        return raw
    finally:
        _trace.reset(token)


def _status(response):
    status = getattr(response, "status", None)
    return status if type(status) is int and 100 <= status <= 599 else None


class Browser:
    def __enter__(self):
        self.stack = ExitStack()
        self.page = None
        self.stages = new_stages()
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
        self.stages["listing_http"] = _status(response)
        if self.stages["listing_http"] != 200 or page_blocked(page.locator("body").inner_text(timeout=5000)):
            raise PermissionError("Listing unavailable")
        self.page = page

    def download(self, url):
        stages = self.stages = _trace.get() or new_stages()
        stages.update(new_stages())
        if not attachment(url):
            raise ValueError("Untrusted link")
        if self.page is None:
            stages["listing"] = "FAILED"
            self.open()
            stages["listing"] = "OK"
        else:
            stages["listing"] = "REUSED"
        return self._attachment(url, stages)

    def _attachment(self, url, stages):
        from playwright.sync_api import Error
        page = self.page
        observed = []

        def requested(req):
            if req.url == url and req.method == "GET":
                observed.append(req)
                stages["request"] = "OK"
                if len(observed) > 1:
                    stages.update(response="UNKNOWN", attachment_http=None)

        def responded(resp):
            # A response for a listing, redirect, previous request or another
            # resource is never evidence about this attachment.
            if len(observed) == 1 and resp.url == url and resp.request is observed[0]:
                status = _status(resp)
                if status is not None:
                    stages.update(response="OK" if status == 200 else "FAILED", attachment_http=status)

        with ExitStack() as listeners:
            for name, handler in (("request", requested), ("response", responded)):
                page.on(name, handler)
                listeners.callback(page.remove_listener, name, handler)
            with page.expect_download(timeout=20000) as event:
                link = page.locator('a[href="' + url + '"]').filter(visible=True)
                visible = link.count() == 1
                # A click, a goto call or ERR_ABORTED alone proves neither
                # network dispatch nor the HTTP status. Observe passively.
                stages.update(request="UNKNOWN", response="UNKNOWN", download="FAILED")
                if visible:
                    link.click(timeout=10000)
                else:
                    # Older pages may no longer be visible. Use only the exact previously displayed URL.
                    try:
                        response = page.goto(url, wait_until="commit", timeout=15000)
                        if response and response.url == url:
                            if not observed and response.request.url == url:
                                requested(response.request)
                            responded(response)
                        if not response or response.url != url or _status(response) != 200:
                            raise PermissionError("File access denied")
                    except Error as exc:
                        if "ERR_ABORTED" not in str(exc) and "Download is starting" not in str(exc):
                            raise
            file = event.value
            try:
                if stages["response"] == "FAILED":
                    raise PermissionError("File access denied")
                if file.url != url or file.failure():
                    raise ValueError("Unverified download")
                path = file.path()
                if not path or path.stat().st_size > MAX_BYTES:
                    raise ValueError("Download size")
                raw = path.read_bytes()
                if stages["response"] == "FAILED" or len(observed) > 1 or len(raw) > MAX_BYTES:
                    raise ValueError("Ambiguous attachment transport")
                stages["download"] = "OK"
                return raw
            finally:
                file.delete()
