"""Synthetic inputs only. No exchange, account or production Drive access."""
from __future__ import annotations

import base64
import hashlib
import json
import tempfile
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from titan.ingest.bse_data import export_rows
from titan.ingest.bse_details import fetch_details
from titan.ingest import weekly_ownership as weekly


class Response:
    def __init__(self, data):
        self.data = data

    def execute(self):
        return self.data


class SyntheticDrive:
    """Minimal v3 client double exercising folder, create, metadata and download."""
    root_folder_id = "private-root"

    def __init__(self):
        self.service = self
        self.meta = {}
        self.blobs = {}
        self.shared = False
        self.fault = ""
        self.reads = Counter()

    def files(self):
        return self

    def get(self, fileId, fields):
        if fileId in ("private-root", "folder"):
            return Response(dict(id=fileId, shared=self.shared, trashed=False))
        record = self.meta[fileId].copy()
        if self.fault == "checksum":
            record["sha256Checksum"] = "0" * 64
        return Response(record)

    def ensure_folder(self, name):
        assert name == "weekly_ownership"
        return "folder"

    def list(self, q, fields, pageSize, pageToken):
        assert "'folder' in parents" in q and "trashed = false" in q
        archives = [r for r in self.meta.values() if r["name"].startswith("ownership_")]
        start = int(pageToken or 0)
        end = start + min(pageSize, 10)
        return Response(dict(files=archives[start:end],
                             nextPageToken=str(end) if end < len(archives) else None))

    def create_bytes(self, folder, name, data, *, mimetype, description=None):
        assert folder == "folder" and name not in {r["name"] for r in self.meta.values()}
        if self.fault == "progress" and name.endswith(".json"):
            raise OSError("synthetic progress failure")
        fid = str(len(self.meta))
        self.blobs[fid] = data
        self.meta[fid] = dict(id=fid, parents=[folder], name=name, description=description,
                              size=str(len(data)), shared=False, trashed=False,
                              sha256Checksum=hashlib.sha256(data).hexdigest())
        if self.fault == "uncertain":
            raise OSError("synthetic connection loss after durable save")
        return fid, ""

    def download_bytes(self, file_id):
        self.reads[file_id] += 1
        return self.blobs[file_id]


def issuers(n):
    return [dict(scrip_code=str(i), issuer=f"Fixture {i}", quarter="Q2", index_end_date="2026-09-30",
                 publication_time="2026-10-08 09:00", url=f"https://www.bseindia.com/{i}_sample.html")
            for i in range(100000, 100000+n)]


class SyntheticPage:
    def __init__(self, stop=None, pad=0):
        self.urls = []
        self.stop = stop
        self.pad = pad
        self.deny = False
        self.bad = False

    def evaluate(self, script, args):
        assert "AbortSignal.timeout" in script and "reader.cancel" in script
        assert args["limit"] == weekly.MAX_FILE
        assert 0 < len(args["items"]) <= 8
        if self.stop is not None and len(self.urls) >= self.stop:
            raise SystemExit("synthetic process interruption")
        out = []
        for item in args["items"]:
            self.urls.append(item["url"])
            html = (f"<h1>Shareholding {item['scrip_code']}</h1>"
                    "<table><tr><td>Public</td><td>18</td></tr></table>").encode()
            if self.pad:
                html += b"<!--" + b"x" * self.pad + b"-->"
            if self.bad:
                html = b"Access Denied"
            out.append(dict(status=403 if self.deny else 200, url=item["url"],
                            b64=base64.b64encode(html).decode()))
        return out


def run(client, page, items, dest, target="2026-12-26", elapsed=0):
    dest.mkdir(exist_ok=True, parents=True)
    start = datetime.now(timezone.utc) - timedelta(seconds=elapsed)
    with weekly.weekly_session(client, start):
        return fetch_details(page, items, dest, "ownership", target)


def progress(dest):
    return json.loads((dest / "ownership_progress.json").read_bytes())


def test_archive_resume_and_identity(tmp_path):
    c = SyntheticDrive()
    data = issuers(74)
    first, errs = run(c, SyntheticPage(), data, tmp_path)
    assert not errs and len(first) == 74 and progress(tmp_path)["complete"]
    prior = dict(c.blobs)
    data[2]["publication_time"] = "2026-12-27 09:00"
    data[8]["quarter"] = "Q3"
    data[12]["url"] = data[12]["url"].replace("sample", "revised")
    page = SyntheticPage()
    second, errs = run(c, page, data, tmp_path / "new", "2027-01-02")
    assert not errs and len(second) == 74
    assert page.urls == [data[i]["url"] for i in (2, 8, 12)]
    assert progress(tmp_path / "new")["reused"] == 71
    assert second[0]["retrieved_at"] == first[0]["retrieved_at"]
    assert second[0]["archive_id"] == first[0]["archive_id"]
    assert all(c.blobs[k] == old for k, old in prior.items())
    assert not list(tmp_path.rglob("*.html"))
    assert weekly.current_session.get() is None


def test_uncertain_write_does_not_receive_credit_or_duplicate(tmp_path):
    c, page = SyntheticDrive(), SyntheticPage()
    c.fault = "uncertain"
    rows, errors = run(c, page, issuers(93), tmp_path)
    assert not rows and errors and not progress(tmp_path)["complete"]
    assert len(page.urls) == weekly.BATCH
    c.fault = ""
    rows, errors = run(c, page, issuers(93), tmp_path / "resumed")
    assert len(rows) == 93 and not errors and len(page.urls) == len(set(page.urls)) == 93


def test_corruption_and_privacy(tmp_path):
    for i in ("checksum", "progress", "changed", "shared", "index"):
        c, page = SyntheticDrive(), SyntheticPage()
        c.shared = i == "shared"
        c.fault = i
        folder = tmp_path / i
        rows, errors = run(c, page, issuers(4), folder)
        if i in ("changed", "index"):
            assert not errors
            if i == "changed":
                c.blobs["0"] += b"corruption"
            else:
                c.meta["0"]["description"] = "[]"
            rows, errors = run(c, page, issuers(4), folder)
        assert errors and not progress(folder)["complete"]
        if i != "progress":
            assert rows == []
        assert len(page.urls) == (0 if i == "shared" else 4)


def test_denial_invalid_body_and_time_budget(tmp_path):
    for label in ("deny", "bad", "expired"):
        c, page = SyntheticDrive(), SyntheticPage()
        page.deny, page.bad = label == "deny", label == "bad"
        rows, errors = run(c, page, issuers(20), tmp_path / label,
                           elapsed=weekly.COLLECT_SECONDS if label == "expired" else 0)
        assert not rows and errors and len(progress(tmp_path / label)["remaining"]) == 20
        assert len(page.urls) == {"deny": 8, "bad": 8, "expired": 0}[label]


def test_reserve_stops_new_work_and_keeps_partial_batch(tmp_path):
    c, page = SyntheticDrive(), SyntheticPage()
    with patch.object(weekly, "_reserve_expired", side_effect=[False, True]):
        rows, errors = run(c, page, issuers(33), tmp_path)
    assert len(rows) == 8 and errors and len(progress(tmp_path)["remaining"]) == 25
    recovered, errors = run(c, page, issuers(33), tmp_path / "next")
    assert len(recovered) == len(set(page.urls)) == len(page.urls) == 33 and not errors


def test_wrong_source_and_future_checkpoint(tmp_path):
    c, page = SyntheticDrive(), SyntheticPage()
    rows, errors = run(c, page, issuers(3), tmp_path, "2027-01-09")
    assert not errors
    rows, errors = run(c, page, issuers(3), tmp_path / "early")
    assert not errors and not progress(tmp_path / "early")["reused"] and len(page.urls) == 6
    bad = issuers(1)
    bad[0]["url"] = "https://example.invalid/100000_sample.html"
    rows, errors = run(c, page, bad, tmp_path / "invalid")
    assert errors and not rows and len(page.urls) == 6


def test_missing_weekly_storage_fails_closed(tmp_path):
    with patch.dict("os.environ", {"CLOUD_RUN_JOB": "titan-run-weekly"}):
        rows, errors = fetch_details(None, issuers(2), tmp_path, "ownership", "2026-12-26")
        assert not rows and errors[0]["remaining"] == 2


def test_memory_guard_commits_partial_and_stops(tmp_path):
    c, page = SyntheticDrive(), SyntheticPage()
    with patch.object(weekly, "_memory_pressure", side_effect=[False, True]):
        rows, errors = run(c, page, issuers(33), tmp_path)
    assert len(rows) == 8 and errors[0]["error"] == "WEEKLY_MEMORY_RESERVE"
    assert not progress(tmp_path)["complete"] and len(c.meta) == 2


def test_changed_checkpoint_contents_never_reused(tmp_path):
    c = SyntheticDrive()
    run(c, SyntheticPage(), issuers(3), tmp_path)
    record = c.meta["0"]
    payload = c.blobs["0"] + b"tampered"
    c.blobs["0"] = payload
    record.update(size=str(len(payload)), sha256Checksum=hashlib.sha256(payload).hexdigest())
    rows, errors = run(c, SyntheticPage(), issuers(3), tmp_path / "changed")
    assert not rows and errors and not progress(tmp_path / "changed")["complete"]


def isolated_acceptance():
    """One offline image check. All pages are fixtures and all Drive calls use a double."""
    from playwright.sync_api import sync_playwright

    count, interrupted_at = 5157, 1360
    data = issuers(count)
    client = SyntheticDrive()
    urls = []
    root = "https://www.bseindia.com/fixture-index"
    allowed = {x["url"] for x in data}

    def serve(route):
        url = route.request.url
        if url == root:
            route.fulfill(status=200, content_type="text/html", body="<title>Fixture</title>")
        elif url in allowed:
            urls.append(url)
            body = ("<h1>Shareholding</h1><table><tr><td>" + url.split("/")[-1]
                    + "</td><td>42</td></tr></table><!--" + "x" * 65536 + "-->")
            route.fulfill(status=200, content_type="text/html", body=body)
        else:
            route.abort()

    class SessionPage:
        def __init__(self, browser, interrupt):
            self.context = browser.new_context(service_workers="block")
            self.context.route("**/*", serve)
            self.page = self.context.new_page()
            self.page.goto(root)
            self.interrupt = interrupt

        def evaluate(self, script, args):
            if self.interrupt and len(urls) >= interrupted_at:
                raise SystemExit("synthetic interruption")
            return self.page.evaluate(script, args)

    with tempfile.TemporaryDirectory() as folder, sync_playwright() as pw:
        browser = pw.chromium.launch(headless=False, args=["--no-sandbox", "--disable-dev-shm-usage"])
        try:
            first = SessionPage(browser, True)
            try:
                run(client, first, data, Path(folder) / "first")
            except SystemExit as exc:
                assert str(exc) == "synthetic interruption"
            else:
                raise AssertionError("interruption did not occur")
            first.context.close()
            assert len(urls) == interrupted_at and len(client.meta) == interrupted_at // weekly.BATCH
            print("R90_INTERRUPTED", len(urls), len(client.meta), flush=True)
            original = dict(client.blobs)
            second = SessionPage(browser, False)
            dest = Path(folder) / "resumed"
            rows, errors = run(client, second, data, dest)
            second.context.close()
            assert all(client.blobs[k] == val for k, val in original.items())
            assert len(rows) == count and not errors, (len(rows), str(errors[:1])[:120])
            assert len(urls) == len(set(urls)) == count and set(urls) == allowed
            assert len(client.reads) == len(original) and set(client.reads.values()) == {1}
            assert progress(dest)["complete"] and progress(dest)["reused"] == interrupted_at
            assert not progress(dest)["remaining"]
            assert [item["scrip_code"] for item in rows] == [item["scrip_code"] for item in data]
            assert all(r["archive_id"] in client.meta and r["tables"] == 1 for r in rows)
            assert not list(Path(folder).rglob("*.html"))
            report = export_rows(dest, "latest_original_ownership", rows,
                                 ["scrip_code", "url", "quarter", "tables"], root, "Synthetic")
            assert report["rows"] == count
            print("R90_ACCEPTED", count, interrupted_at, count - interrupted_at,
                  len(urls) - len(set(urls)), len(errors), len(client.meta) - 1, flush=True)
        finally:
            browser.close()
