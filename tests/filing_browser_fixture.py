"""Headed Chromium integration test for isolated CI. Every page request is local synthetic data."""
from io import BytesIO
from unittest.mock import patch

from playwright.sync_api import BrowserType
from pypdf import PdfWriter
from titan.ingest.filing_browser import Browser

root = "https://www.bseindia.com/"
listed = root + "xml-data/corpfiling/AttachLive/example.pdf"
older = root + "xml-data/corpfiling/AttachLive/older.pdf"
doc = PdfWriter()
doc.add_blank_page(width=200, height=200)
stream = BytesIO()
doc.write(stream)
payload = stream.getvalue()
hits = []


def fixture(route):
    path = route.request.url
    if path == root + "corporates/ann":
        return route.fulfill(content_type="text/html", body=f'<a href="{listed}">Synthetic attachment</a>')
    if path in (listed, older):
        hits.append(path)
        return route.fulfill(content_type="application/pdf", body=payload)
    return route.abort()


real_launch = BrowserType.launch_persistent_context


def launch(engine, *args, **kwargs):
    ctx = real_launch(engine, *args, **kwargs)
    ctx.route("**/*", fixture)
    return ctx


with patch.object(BrowserType, "launch_persistent_context", launch), Browser() as browser:
    assert browser.download(listed) == payload
    assert browser.download(older) == payload
    assert hits == [listed, older]
    print("Two controlled browser downloads matched. No exchange requests.")
