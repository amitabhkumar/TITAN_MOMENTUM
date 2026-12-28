"""Only synthetic clocks, pages, credentials and folders. No external calls."""
from datetime import datetime, timedelta, timezone
import logging
from types import SimpleNamespace as NS
from unittest.mock import Mock
import pytest

from titan.common import calendar_gate as cal
from titan.ingest import filing_archive as ar
from titan.ingest.pdf_guard import page_text
from titan.pipeline import research_updates as upd
from titan.storage import gdrive as gd


def clock(h, m, s=0):
    return datetime(2025, 7, 7, h, m, s, tzinfo=ar.IST)


@pytest.mark.parametrize("job,start,at,seconds", [
    ("run-morning", clock(7,20), clock(7,50), 1770),
    ("run-morning", clock(7,25), clock(8,5), 870),
    ("run-evening", clock(20,45), clock(21,35), 570),
    ("run-evening", clock(21,0), clock(21,35), 870),
    ("run-morning", clock(7,20), clock(8,20), 0),
    ("run-morning", clock(7,20), clock(7,19), 0),
    ("run-evening", clock(21,0), clock(21,49,31), 0),
    ("run-weekly", clock(7,20), clock(7,35), 0),
    ("run-morning", clock(7,20), clock(7,24) + timedelta(days=1), 0),
    ("run-morning", clock(7,20), clock(7,21).astimezone(timezone.utc), 3510),
])
def test_both_deadlines(job, start, at, seconds):
    assert ar.filing_limit(start, at, job) == seconds


def test_no_worker_after_deadline(monkeypatch, tmp_path):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock(8,19,15)
    monkeypatch.setattr(ar, "datetime", Clock)
    proc = Mock()
    monkeypatch.setattr(ar.subprocess, "run", proc)
    assert ar.after_sync("run-morning", tmp_path, "2025-07-07", clock(7,46)) is False
    proc.assert_not_called()


def test_page_warning_never_admits_text(caplog):
    messages = logging.getLogger("pypdf._cmap")
    original = list(messages.handlers)
    def faulty():
        messages.warning("Unsupported font encoding in test")
        return "Misleading" * 60
    page = NS(extract_text=faulty)
    clear = NS(extract_text=lambda: "Clear" * 60)
    with pytest.raises(ValueError):
        page_text(page, "a" * 64, 2)
    assert "page=2" in caplog.text and "a" * 64 in caplog.text
    assert ar.sample(NS(pages=[clear, page]), "a" * 64) == (["Clear" * 60, ""], [2])
    assert page_text(clear, "b"*64, 1) == "Clear" * 60
    assert messages.handlers == original


def test_verified_holiday_parent_preserves_open_only(monkeypatch):
    monkeypatch.setattr(cal, "previous_trading_day", lambda target: "2025-07-04")
    monkeypatch.setattr(upd, "parent_frozen_by_cutoff", lambda *args: True)
    item = NS(pending_id="ONE", model_dump=lambda **kw: {"pending_id":"ONE"})
    parent = NS(mode=upd.RunMode.EVENING_DISCOVERY, calendar_gate=NS(session_date="2025-07-05"),
                accounting=NS(pending_items=1), pending_items=[item], run_id="TEST")
    drive = Mock()
    def call():
        return upd.load_parent_research(client=drive, parent=parent, raw=b"example",
            receipt=NS(json_file_id="FILE", json_sha256="0"*64), cutoff=clock(8,30),
            target="2025-07-07", current=None, staged=None)
    result = call()
    assert result["status"] == "NO_REVIEW" and result["retain_all_pending"]
    assert result["carried_open"] == [{"pending_id":"ONE"}]
    assert not result["access_clearance"] and not result["forecast_credit"]
    drive.list_files.assert_not_called()
    for day in ["2025-07-03", "2025-07-07"]:
        parent.calendar_gate.session_date = day
        assert call()["status"] == "REJECTED"
    parent.calendar_gate.session_date = "2025-07-06"
    monkeypatch.setattr(upd, "parent_frozen_by_cutoff", lambda *args: False)
    assert call()["status"] == "REJECTED"


@pytest.mark.parametrize("fail", [True, False])
def test_manifests_never_outrun_staging(tmp_path, monkeypatch, fail):
    calls = []
    class Client:
        def __init__(self, service, root):
            self.root_folder_id = root
        def upsert_bytes(self, folder, name, data, mimetype):
            if fail and name == "7.txt":
                raise ValueError("synthetic")
            calls.append(name)
    monkeypatch.setattr(gd, "GoogleDriveClient", Client)
    monkeypatch.setattr(gd, "build_drive_service", lambda cfg: None)
    monkeypatch.setattr(gd.GDriveConfig, "from_env", lambda: NS(root_folder_id="R"))
    sync = gd.GoogleDriveStateSync(Client(None, "R"))
    sync._job = "run-morning"
    batch = []
    for name in ["ingest_summary.json","manifest.json"] + [f"{i}.txt" for i in range(17)]:
        path = tmp_path/name
        path.write_bytes(b"x" * (1100000 if name=="4.txt" else 1))
        batch.append(("F",path))
    if fail:
        with pytest.raises(ValueError):
            sync._push_staging(batch)
        assert not any(name.endswith(".json") for name in calls)
    else:
        sync._push_staging(batch)
        assert calls[-2:] == ["manifest.json","ingest_summary.json"]
        assert len(set(calls)) == len(calls) == len(batch)
    with pytest.raises(ValueError):
        sync._push_staging(batch+[batch[0]])

