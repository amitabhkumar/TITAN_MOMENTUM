"""Offline and synthetic. No Drive, browser, credential or exchange service required."""
from datetime import datetime
from io import BytesIO
import json
import subprocess
import time
from unittest.mock import MagicMock
from zipfile import ZipFile

from pypdf import PdfWriter
import pytest

from titan.ingest import filing_archive as ar
from titan.ingest.filing_browser import Browser

DAY = "2025-07-10"
START = datetime.fromisoformat(DAY+"T07:00:00+05:30")
URL = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/"


def pdf():
    doc = PdfWriter()
    doc.add_blank_page(width=100, height=180)
    buf = BytesIO()
    doc.write(buf)
    return buf.getvalue()


class Memory:
    def __init__(self):
        self.meta, self.objects = [], {}
        self.interrupt = False

    def ensure_path(self, path):
        assert path == ["filing_evidence", "bse_v1"]
        return "private"

    def list_files(self, folder):
        return self.meta

    def download_bytes(self, identifier):
        return self.objects[identifier]

    def create_bytes(self, folder, name, data, *, mimetype, description):
        assert folder == "private" and name not in self.objects
        self.meta.append(dict(name=name, id=name, description=description))
        self.objects[name] = data
        if self.interrupt and name.endswith(".zip"):
            raise BrokenPipeError()
        return name, ""


def row(key="x", code="123456"):
    return dict(NEWSID=key, SCRIP_CD=code, ATTACHMENTNAME=key+".pdf",
                NEWS_DT=DAY+"T06:20:00", NEWSSUB="Regulatory announcement")


def capture(folder, rows=None, links=None, *, status=200):
    name = DAY+"_ann_page_001.json"
    data = ar.pack({"Table": rows if rows is not None else [row()]})
    (folder/name).write_bytes(data)
    request = dict(http_status=status, file=name, retrieved_at=DAY+"T07:02:00+05:30", sha256=ar.checksum(data))
    dom = {"links": [{"url": url} for url in ([URL+"x.pdf"] if links is None else links)]}
    (folder/(name[:-5]+"_after_dom.json")).write_bytes(ar.pack(dom))
    manifest = dict(dataset="announcements", requested_report_date=DAY, started_at=DAY+"T07:01:00+05:30",
                    status="VALIDATED_DATED_RECORDS", daily_reconciliation=[
                        dict(date=DAY, requests=[request], status="VALIDATED_DATED_RECORDS")])
    (folder/"manifest.json").write_bytes(ar.pack(manifest))
    return ar.read_capture(folder, DAY, START)[0]


def run(store, rows, collect=lambda url: pdf(), budget=200):
    return ar.process(rows, {}, DAY, ar.Archive(store), collect, time.monotonic()+budget)


def two(folder):
    return capture(folder, [row(), row("y")], [URL+"x.pdf", URL+"y.pdf"])


def test_observed_link_and_verified_readback(tmp_path):
    store = Memory()
    rows = capture(tmp_path)
    assert rows[0]["url"] == URL+"x.pdf"
    result = run(store, rows)
    assert not result["forecast_credit"] and result["remaining"] == 0
    with ZipFile(BytesIO(store.objects[ar.request_key(rows[0])+".zip"])) as z:
        note = json.loads(z.read("receipt.json"))
        assert not note["assessed"] and note["pages"] == 1 and note["sparse_pages"] == [1]
        assert ar.checksum(z.read("original.pdf")) == note["sha256"]
    assert run(store, rows, lambda _: pytest.fail())["counts"]["reused"] == 1


@pytest.mark.parametrize("url", [
    "https://invalid.example/a.pdf", URL+"../x.pdf", URL+"x.pdf?redirect=1",
    URL.replace("https:", "http:")+"x.pdf", URL+"wrong.pdf",
    URL.replace(".com/", ".com.invalid/")+"x.pdf",
])
def test_never_invent_or_follow_unobserved_links(tmp_path, url):
    rows = capture(tmp_path, links=[url])
    assert rows[0]["state"] == "Missing link"
    assert run(Memory(), rows, lambda _: pytest.fail())["counts"]["Missing link"] == 1


def test_no_pdf(tmp_path):
    rows = capture(tmp_path, [dict(row(), ATTACHMENTNAME=None)])
    assert rows[0]["state"] == "No attachment shown"


def test_duplicate_and_conflict(tmp_path):
    assert len(capture(tmp_path, [row(), row()])) == 1
    rows = capture(tmp_path, [row(), row(code="111111")])
    assert rows[0]["state"] == "Conflict"
    assert run(Memory(), rows, lambda _: pytest.fail())["counts"]["Conflict"] == 1


def test_deny_without_retry(tmp_path):
    with pytest.raises(PermissionError):
        capture(tmp_path, status=403)
    blocked = MagicMock(side_effect=PermissionError())
    result = run(Memory(), two(tmp_path), blocked)
    assert result["remaining"] == 2 and blocked.call_count == 1


def test_html_stops(tmp_path):
    response = MagicMock(return_value=b"<html>not a filing</html>")
    result = run(Memory(), two(tmp_path), response)
    assert result["remaining"] == 2 and result["stopped"] == "NonPDF" and response.call_count == 1


def test_partial_upload_is_reconciled_on_next_job(tmp_path):
    store = Memory()
    store.interrupt = True
    collect = MagicMock(return_value=pdf())
    with pytest.raises(BrokenPipeError):
        run(store, two(tmp_path), collect)
    assert collect.call_count == 1
    store.interrupt = False
    result = run(store, [], collect)
    assert result["counts"] == {"reused": 1, "saved": 1}
    assert [x.args[0] for x in collect.call_args_list] == [URL+"x.pdf", URL+"y.pdf"]


def test_timeout_persists_work_before_calls(tmp_path):
    store = Memory()
    result = run(store, two(tmp_path), lambda _: pytest.fail(), budget=2)
    assert result["remaining"] == 2 and result["stopped"] == "Budget"
    assert run(store, [])["counts"]["saved"] == 2


def test_corrupt_held_independently(tmp_path):
    store = Memory()
    res = run(store, two(tmp_path), lambda url: pdf() if url.endswith("y.pdf") else b"%PDF-1")
    assert res["counts"] == {"document_held": 1, "saved": 1}
    second = run(store, two(tmp_path), lambda _: pytest.fail())
    assert second["counts"] == {"document_held": 1, "reused": 1}


def test_stale_or_changed_file(tmp_path):
    capture(tmp_path)
    with pytest.raises(ValueError, match="Stale"):
        ar.read_capture(tmp_path, DAY, START.replace(hour=8))
    (tmp_path/(DAY+"_ann_page_001.json")).write_bytes(b"[]")
    with pytest.raises(ValueError, match="receipt"):
        ar.read_capture(tmp_path, DAY, START)


def test_bad_prior_copy_is_not_trusted(tmp_path):
    store = Memory()
    rows = capture(tmp_path)
    run(store, rows)
    store.objects[ar.request_key(rows[0])+".zip"] = b"bad"
    with pytest.raises(ValueError, match="hash"):
        run(store, rows, lambda _: pytest.fail())


def test_retrieval_is_isolated_and_bounded(monkeypatch, tmp_path):
    task = MagicMock(side_effect=subprocess.TimeoutExpired("worker", 5))
    monkeypatch.setattr(ar.subprocess, "run", task)
    class FixedStart(datetime):
        @classmethod
        def now(cls, tz=None):
            return START
    monkeypatch.setattr(ar, "datetime", FixedStart)
    now = START
    ar.after_sync("run-postmarket", tmp_path, now.date().isoformat(), now)
    task.assert_not_called()
    ar.after_sync("run-morning", tmp_path, now.date().isoformat(), now)
    assert task.call_count == 1 and task.call_args.kwargs["timeout"] == 3570
    assert "ingest-morning" in str(task.call_args.args)


def test_no_archive_on_direct_untrusted_url():
    with Browser() as browser, pytest.raises(ValueError):
        browser.download("https://invalid.example/x.pdf")


def test_visible_control_is_clicked_once(tmp_path):
    data = pdf()
    path = tmp_path/"example.pdf"
    path.write_bytes(data)
    page = MagicMock()
    link = page.locator.return_value.filter.return_value
    link.count.return_value = 1
    download = page.expect_download.return_value.__enter__.return_value.value
    download.url = URL+"x.pdf"
    download.failure.return_value = None
    download.path.return_value = path
    with Browser() as browser:
        browser.page = page
        assert browser.download(download.url) == data
    link.click.assert_called_once()
    page.goto.assert_not_called()
    download.delete.assert_called_once()


def test_shared_link_downloaded_only_once(tmp_path):
    rows = capture(tmp_path, [row(), dict(row("y"), ATTACHMENTNAME="x.pdf")])
    collect = MagicMock(return_value=pdf())
    status = run(Memory(), rows, collect)
    assert collect.call_count == 1 and status["counts"]["saved"] == 2


def test_missing_links_remain_and_resolve(tmp_path):
    store = Memory()
    rows = capture(tmp_path, links=[])
    assert run(store, rows)["remaining"] == 1
    assert run(store, [])["remaining"] == 1
    assert run(store, capture(tmp_path))["remaining"] == 0


def test_http_failure_in_capture_does_not_reopen_site(tmp_path):
    capture(tmp_path)
    path = tmp_path/"manifest.json"
    data = json.loads(path.read_bytes())
    data.update(status="FAILED", error="Announcement UI response HTTP 403")
    path.write_bytes(ar.pack(data))
    with pytest.raises(PermissionError):
        ar.read_capture(tmp_path, DAY, START)


def test_partial_count_receipt_kept_partial(tmp_path):
    capture(tmp_path)
    path = tmp_path/"manifest.json"
    data = json.loads(path.read_bytes())
    data.update(status="FAILED", error="Announcement ROWCNT changed")
    path.write_bytes(ar.pack(data))
    items, issues = ar.read_capture(tmp_path, DAY, START)
    assert len(items) == 1 and issues["unverified_capture"] == 1


def test_unrelated_earlier_rows_not_recollected(tmp_path):
    rows = capture(tmp_path)
    rows[0]["public"] = "2025-07-09T21:00:00+05:30"
    assert run(Memory(), rows, lambda _: pytest.fail())["counts"] == {"before_activation": 1}


def test_metadata_cache_is_bound_to_object(tmp_path):
    store = Memory()
    rows = capture(tmp_path)
    run(store, rows)
    key = ar.request_key(rows[0])+".zip"
    entry, = (t for t in store.meta if t["name"] == key)
    entry.update(version="1", md5Checksum=entry["description"].split(":")[-1])
    real = store.download_bytes
    store.download_bytes = MagicMock(side_effect=real)
    assert run(store, rows, lambda _: pytest.fail())["counts"]["reused"] == 1
    assert all(c.args != (key,) for c in store.download_bytes.call_args_list)


def test_large_original_survives_interrupted_extraction(tmp_path, monkeypatch):
    monkeypatch.setattr(ar, "DEFER_TEXT_BYTES", 1)
    store = Memory()
    items = capture(tmp_path, [row()])
    key = ar.request_key(items[0])
    original = pdf()
    process_text = ar.sample

    def stop(reader, document):
        assert document == ar.checksum(original)
        assert key + ".source.zip" in store.objects
        raise TimeoutError

    monkeypatch.setattr(ar, "sample", stop)
    with pytest.raises(TimeoutError):
        run(store, items, lambda _: original)
    saved = store.objects[key + ".source.zip"]
    with ZipFile(BytesIO(saved)) as bundle:
        assert bundle.read("original.pdf") == original
        assert json.loads(bundle.read("receipt.json"))["text_deferred"]
    monkeypatch.setattr(ar, "sample", process_text)
    result = run(store, [], lambda _: pytest.fail())
    assert result["counts"] == {"reused": 1}
    assert result["deferred_text"] == {"saved": 1, "remaining": 0}
    assert saved == store.objects[key + ".source.zip"]
    sidecar = json.loads(store.objects[key + ".text.json"])
    assert sidecar["sha256"] == ar.checksum(original)
    assert sidecar["sparse_pages"] == [1] and not sidecar["assessed"]
    assert not sidecar["forecast_credit"] and sidecar["text_sample_only"]
    assert run(store, items, lambda _: pytest.fail())["deferred_text"]["saved"] == 0


def test_capture_precedes_large_file_text(tmp_path, monkeypatch):
    monkeypatch.setattr(ar, "DEFER_TEXT_BYTES", 1)
    store = Memory()
    items = two(tmp_path)
    result = run(store, items, budget=40)
    assert result["counts"]["saved"] == 2
    assert result["deferred_text"] == {"saved": 0, "remaining": 2}
    assert result["pending_review"] and not result["forecast_credit"]
    result = run(store, [], lambda _: pytest.fail())
    assert result["deferred_text"] == {"saved": 2, "remaining": 0}


def test_large_original_hash_before_text(tmp_path, monkeypatch):
    monkeypatch.setattr(ar, "DEFER_TEXT_BYTES", 1)
    store = Memory()
    items = capture(tmp_path, [row()])
    run(store, items, budget=40)
    key = ar.request_key(items[0])
    store.objects[key + ".source.zip"] += b"changed"
    with pytest.raises(ValueError, match="hash"):
        run(store, [], lambda _: pytest.fail())
    assert key + ".text.json" not in store.objects


def test_deferred_source_for_shared_link(tmp_path, monkeypatch):
    monkeypatch.setattr(ar, "DEFER_TEXT_BYTES", 1)
    store = Memory()
    rows = capture(tmp_path, [row(), dict(row("y"), ATTACHMENTNAME="x.pdf")])
    collect = MagicMock(return_value=pdf())
    result = run(store, rows, collect)
    assert result["counts"] == {"saved": 2, "shared_url": 1}
    assert collect.call_count == 1 and result["deferred_text"]["saved"] == 2


def test_resume_skips_shared_source_and_reports_actual_download_work(tmp_path):
    rows = capture(tmp_path, [row(), dict(row("y"), ATTACHMENTNAME="x.pdf")])
    store = Memory()
    first = run(store, rows[:1])
    assert first["pending_downloads"] == 0
    stopped = run(store, rows, lambda _: pytest.fail(), budget=0)
    assert stopped["pending_downloads"] == 1 and stopped["stopped"] == "Budget"
    final = run(store, [], lambda _: pytest.fail())
    assert final["counts"]["shared_url"] == 1
    assert final["pending_downloads"] == final["held_or_retained"] == 0


def test_match_versioned_file_by_both_content_hashes(tmp_path):
    store = Memory()
    items = capture(tmp_path)
    run(store, items)
    key = ar.request_key(items[0]) + ".zip"
    info, = (t for t in store.meta if t["name"] == key)
    digest, md5 = info["description"].split(":")[-2:]
    info.update(version="2", md5Checksum=md5, sha256Checksum=digest)
    store.download_bytes = MagicMock(side_effect=store.download_bytes)
    assert ar.Archive(store).recorded(items[0])
    store.download_bytes.assert_not_called()
    info.update(sha256Checksum="0" * 64)
    assert ar.Archive(store).recorded(items[0])
    store.download_bytes.assert_called_once_with(key)


@pytest.mark.parametrize("job", ["run-morning", "run-evening"])
def test_worker_receives_only_remaining_time_after_a_long_sync(job, tmp_path, monkeypatch):
    from datetime import timedelta
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return START + timedelta(seconds=900)
    task = MagicMock()
    task.return_value.returncode = 0
    monkeypatch.setattr(ar, "datetime", Clock)
    monkeypatch.setattr(ar.subprocess, "run", task)
    ar.after_sync(job, tmp_path, DAY, START)
    task.assert_called_once()
    assert task.call_args.kwargs["timeout"] == 2670
    assert task.call_args.args[0][-1] == "2660"
