import hashlib
from datetime import datetime

import pytest

from tests.test_frozen_history import Drive, seed
from titan.render.pdf_delivery import render_titan_report_pdf_bytes
from titan.render.pdf_recovery import recover_cached_pdfs
from titan.schemas.sop_v3_models import JsonFreezeState, PdfDeliveryState


class Archive(Drive):
    def find_file(self, folder, name, *, require_unique=False):
        return super().find_file(folder, name)


class Pdfs:
    def __init__(self):
        self.raw = None
        self.link = "https://drive.google.com/file/d/pdfid/view"
        self.writes = 0

    def find_pdf(self, filename):
        return ("pdfid", self.link) if self.raw is not None else None

    def write_pdf_bytes(self, filename, data):
        assert self.raw is None, "An existing historical PDF must remain intact"
        self.writes += 1
        self.raw = data
        return "pdfid", self.link

    def read_pdf_bytes(self, file_id):
        assert file_id == "pdfid"
        return self.raw


def original(drive, folder, run="ORIGINAL"):
    report = seed(drive, "2026-12-08", run)
    frozen = report.freeze_record
    frozen.issued_at_ist = "2026-12-08T20:00:00+05:30"
    name = frozen.artifact_basename
    raw = report.model_dump_json().encode()
    drive.upsert_bytes("frozen", name + ".json", raw)
    (folder / (name + ".json")).write_bytes(raw)
    record = frozen.model_copy(update={
        "json_state": JsonFreezeState.VERIFIED, "durably_frozen": True,
        "json_file_id": "frozen/" + name + ".json", "json_sha256": hashlib.sha256(raw).hexdigest(),
        "verified_at_ist": "2026-12-08T20:00:03+05:30",
    })
    drive.upsert_bytes("frozen", name + ".freeze_receipt.json", record.model_dump_json().encode())
    return report.model_copy(update={"freeze_record": record})


@pytest.mark.parametrize("legacy", [True, False])
def test_verified_existing_pdf_reused_without_changing_historical_bytes(tmp_path, legacy):
    drive, pdfs = Archive(), Pdfs()
    report = original(drive, tmp_path)
    record = report.freeze_record
    name = record.artifact_basename
    pdfs.raw = before = render_titan_report_pdf_bytes(report, _legacy_template=legacy)
    # Legacy projected reports lack final IDs. Resolve against the original's own Drive sidecar.
    [saved], notes = recover_cached_pdfs(drive, tmp_path, pdfs, [name])
    assert notes == {} and saved.pdf_state == PdfDeliveryState.SAVED
    assert saved.json_sha256 == record.json_sha256 and saved.json_file_id == record.json_file_id
    assert saved.issued_at_ist == record.issued_at_ist and saved.verified_at_ist == record.verified_at_ist
    assert saved.pdf_file_id == "pdfid" and saved.pdf_link == pdfs.link
    assert datetime.fromisoformat(saved.pdf_recovered_at_ist).utcoffset() is not None
    assert pdfs.raw == before and not pdfs.writes
    assert drive.reads == ["frozen/" + name + ".freeze_receipt.json"]
    assert len(drive.list_files("frozen_index")) == 1


def test_missing_pdf_uses_original_once_and_preserves_archive_cap(tmp_path):
    drive, pdfs = Archive(), Pdfs()
    first = original(drive, tmp_path).freeze_record
    second = original(drive, tmp_path, "NEXT").freeze_record
    [saved], notes = recover_cached_pdfs(drive, tmp_path, pdfs, [first, second], limit=1)
    assert saved.artifact_basename == first.artifact_basename and saved.pdf_state == PdfDeliveryState.SAVED
    assert notes == {} and pdfs.writes == 1 and drive.reads == []
    assert set(drive.folders["frozen"]) == {r.artifact_basename + ext for r in (first, second)
                                             for ext in (".json", ".freeze_receipt.json")}


@pytest.mark.parametrize("problem", ["wrong original", "wrong receipt", "wrong index", "missing cache"])
def test_unverified_source_never_writes_pdf_or_index(tmp_path, problem):
    drive, pdfs = Archive(), Pdfs()
    record = original(drive, tmp_path).freeze_record
    name = record.artifact_basename
    candidate = name
    if problem == "wrong original":
        (tmp_path / (name + ".json")).write_bytes(b"stale")
    elif problem == "wrong receipt":
        borrowed = record.model_copy(update={"json_file_id": "other-source"})
        drive.upsert_bytes("frozen", name + ".freeze_receipt.json", borrowed.model_dump_json().encode())
    elif problem == "wrong index":
        candidate = record.model_copy(update={"json_sha256": "0" * 64})
    else:
        (tmp_path / (name + ".json")).unlink()
    updated, notes = recover_cached_pdfs(drive, tmp_path, pdfs, [candidate])
    assert not updated and "Original verification failed" in notes[name]
    assert not drive.list_files("frozen_index") and not pdfs.writes


@pytest.mark.parametrize("issue", ["borrowed pdf", "ambiguous pdf", "unreadable pdf", "missing link"])
def test_existing_pdf_is_preserved_when_handoff_is_incomplete(tmp_path, issue, monkeypatch):
    drive, pdfs = Archive(), Pdfs()
    report = original(drive, tmp_path)
    record = report.freeze_record
    other = original(drive, tmp_path, "OTHER") if issue == "borrowed pdf" else report
    pdfs.raw = before = render_titan_report_pdf_bytes(other)
    if issue == "ambiguous pdf":
        def ambiguous(_):
            raise ValueError("ambiguous filename")
        monkeypatch.setattr(pdfs, "find_pdf", ambiguous)
    elif issue == "unreadable pdf":
        def unreadable(_):
            raise OSError("PDF inaccessible")
        monkeypatch.setattr(pdfs, "read_pdf_bytes", unreadable)
    elif issue == "missing link":
        pdfs.link = ""
    [result], notes = recover_cached_pdfs(drive, tmp_path, pdfs, [record])
    assert result.pdf_state == (PdfDeliveryState.SAVED if issue == "missing link" else PdfDeliveryState.FAILED)
    assert notes[record.artifact_basename] and not result.pdf_link
    assert not pdfs.writes and pdfs.raw == before


def test_index_failure_never_reports_recovery_as_persisted_and_next_run_reuses_pdf(tmp_path, monkeypatch):
    drive, pdfs = Archive(), Pdfs()
    record = original(drive, tmp_path).freeze_record
    with monkeypatch.context() as m:
        m.setattr("titan.render.pdf_recovery.save_final_frozen_summary", lambda *_: False)
        records, notes = recover_cached_pdfs(drive, tmp_path, pdfs, [record])
    assert records == [] and "index persistence failed" in notes[record.artifact_basename]
    assert pdfs.writes == 1 and not drive.list_files("frozen_index")
    [saved], notes = recover_cached_pdfs(drive, tmp_path, pdfs, [record])
    assert saved.pdf_file_id == "pdfid" and not notes and pdfs.writes == 1
