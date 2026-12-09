from unittest.mock import Mock

import pytest

from test_pdf_render_regressions import _report
from titan.render import pdf_delivery
from titan.schemas.sop_v3_models import PdfDeliveryState

FILE_ID = "native-id"
URL = f"https://drive.google.com/file/d/{FILE_ID}/view"


@pytest.fixture
def storage():
    backend = Mock()
    backend.write_pdf_bytes.return_value = backend.find_pdf.return_value = (FILE_ID, URL)
    backend.read_pdf_bytes.side_effect = lambda fid: backend.write_pdf_bytes.call_args.args[1]
    return backend


def test_ready_link_remains_saved_until_user_response(storage):
    report = _report()
    updated, result = pdf_delivery.deliver_and_verify_pdf(report, storage=storage)
    assert result.pdf_state == updated.freeze_record.pdf_state == PdfDeliveryState.SAVED
    assert result.pdf_link == URL and URL in result.final_response_footer
    assert result.carry_forward_record_id == report.freeze_record.artifact_basename
    assert updated.freeze_record.durably_frozen == report.freeze_record.durably_frozen
    assert not result.errors and "LINKED" not in result.status_banner


@pytest.mark.parametrize("url", [
    "", "file:///home/me/report.pdf", "https://drive.google.com/file/d/other/view",
    "https://drive.google.com.evil.example/file/d/native-id/view", "https://[",
])
def test_bad_sharing_link_preserves_saved_file(storage, url):
    storage.write_pdf_bytes.return_value = (FILE_ID, url)
    storage.find_pdf.return_value = (FILE_ID, url)
    _, result = pdf_delivery.deliver_and_verify_pdf(_report(), storage=storage)
    assert result.pdf_state == PdfDeliveryState.SAVED
    assert result.pdf_file_id == FILE_ID and result.pdf_link == ""
    assert "PDF NOT DELIVERED" in result.final_response_footer


def test_ambiguous_name_after_save_withholds_handoff(storage):
    storage.find_pdf.side_effect = ValueError("duplicate filename after save")
    _, result = pdf_delivery.deliver_and_verify_pdf(_report(), storage=storage)
    assert result.pdf_state == PdfDeliveryState.SAVED and result.pdf_file_id == FILE_ID
    assert not result.pdf_link and "duplicate filename" in result.failure_reason
    assert storage.write_pdf_bytes.call_count == 1


def test_lost_save_response_recovers_existing_bytes_without_second_write(storage):
    storage.write_pdf_bytes.side_effect = TimeoutError("timeout after commit")
    storage.find_pdf.return_value = (FILE_ID, URL)
    _, result = pdf_delivery.deliver_and_verify_pdf(_report(), storage=storage)
    assert result.pdf_state == PdfDeliveryState.SAVED and result.pdf_link == URL
    assert storage.write_pdf_bytes.call_count == storage.find_pdf.call_count == 1


def test_uncertain_save_with_no_receipt_is_carried_forward_without_retry(storage):
    storage.write_pdf_bytes.side_effect = TimeoutError("no save receipt")
    storage.find_pdf.return_value = None
    _, result = pdf_delivery.deliver_and_verify_pdf(_report(), storage=storage)
    assert result.pdf_state == PdfDeliveryState.FAILED and not result.pdf_link
    assert result.carry_forward_record_id and "no save receipt" in result.failure_reason
    assert storage.find_pdf.call_count == storage.write_pdf_bytes.call_count == 1


def test_uncertain_save_and_lookup_never_repeat_upload(storage):
    storage.write_pdf_bytes.side_effect = TimeoutError("write timed out")
    storage.find_pdf.side_effect = ConnectionError("lookup offline")
    _, result = pdf_delivery.deliver_and_verify_pdf(_report(), storage=storage)
    assert result.pdf_state == PdfDeliveryState.FAILED
    assert "write timed out" in result.failure_reason and "lookup offline" in result.failure_reason
    assert storage.write_pdf_bytes.call_count == 1


@pytest.mark.parametrize("failure", ["generation", "readback", "verification", "byte mismatch"])
def test_pdf_failure_keeps_original_freeze_intact(storage, monkeypatch, failure):
    if failure == "generation":
        monkeypatch.setattr(pdf_delivery, "render_titan_report_pdf_bytes", Mock(side_effect=ValueError("bad text")))
    elif failure == "readback":
        storage.read_pdf_bytes.side_effect = OSError("offline")
    elif failure == "verification":
        monkeypatch.setattr(pdf_delivery, "verify_persisted_pdf", Mock(side_effect=ValueError("bad page")))
    else:
        storage.read_pdf_bytes.side_effect = lambda fid: storage.write_pdf_bytes.call_args.args[1] + b"trailer"
    report = _report()
    updated, result = pdf_delivery.deliver_and_verify_pdf(report, storage=storage)
    assert result.pdf_state == PdfDeliveryState.FAILED
    assert updated.freeze_record.durably_frozen and updated.freeze_record.json_state == report.freeze_record.json_state
    assert result.pdf_file_id == ("" if failure == "generation" else FILE_ID)
    assert result.failure_reason and not result.pdf_link
    assert "PDF NOT DELIVERED" in result.final_response_footer


def test_refreshes_missing_link_for_exact_saved_id(storage):
    storage.write_pdf_bytes.return_value = (FILE_ID, "")
    storage.find_pdf.return_value = (FILE_ID, URL)
    _, result = pdf_delivery.deliver_and_verify_pdf(_report(), storage=storage)
    assert result.pdf_state == PdfDeliveryState.SAVED and result.pdf_link == URL
    assert storage.write_pdf_bytes.call_count == 1


def test_ambiguous_drive_pdf_name_is_never_overwritten(tmp_path, monkeypatch):
    import io
    from types import SimpleNamespace
    from test_gdrive_storage import _FakeDriveService
    from titan.storage.gdrive import GoogleDriveClient, GoogleDrivePdfStorage

    client = GoogleDriveClient(_FakeDriveService(), "root")
    monkeypatch.setattr(client, "_make_media_upload", lambda data, mimetype: SimpleNamespace(_fd=io.BytesIO(data)))
    backend = GoogleDrivePdfStorage(client, local_cache_dir=tmp_path)
    fid, _ = backend.write_pdf_bytes("report.pdf", b"original")
    copies = client.service._files.items
    assert backend.write_pdf_bytes("report.pdf", b"overwrite")[0] == fid
    assert copies[fid]["data"] == b"original"
    copies["duplicate"] = dict(copies[fid])
    with pytest.raises(ValueError, match="unique Drive file"):
        backend.find_pdf("report.pdf")
    with pytest.raises(ValueError, match="unique Drive file"):
        backend.write_pdf_bytes("report.pdf", b"overwrite")
    assert copies[fid]["data"] == copies["duplicate"]["data"] == b"original"


def test_repeated_delivery_reuses_verified_original_without_changing_pdf(tmp_path, monkeypatch):
    from titan.freeze.freezer import LocalFilesystemStorage, freeze_and_verify_report

    report, _ = freeze_and_verify_report(_report(), storage=LocalFilesystemStorage(tmp_path / "json"))
    backend = pdf_delivery.LocalPdfStorage(tmp_path / "pdf")
    monkeypatch.setenv("SOURCE_DATE_EPOCH", "1700000000")
    _, first = pdf_delivery.deliver_and_verify_pdf(report, storage=backend, carry_forward_ids=["PRIOR-1"])
    original = backend.read_pdf_bytes(first.pdf_file_id)
    monkeypatch.setenv("SOURCE_DATE_EPOCH", "1800000000")
    assert pdf_delivery.render_titan_report_pdf_bytes(report, carry_forward_ids=["PRIOR-1"]) != original
    _, second = pdf_delivery.deliver_and_verify_pdf(report, storage=backend, carry_forward_ids=["PRIOR-1"])
    assert first.pdf_file_id == second.pdf_file_id and second.pdf_state == PdfDeliveryState.SAVED
    assert backend.read_pdf_bytes(second.pdf_file_id) == original
    _, changed = pdf_delivery.deliver_and_verify_pdf(report, storage=backend, carry_forward_ids=["PRIOR-2"])
    assert changed.pdf_state == PdfDeliveryState.FAILED
    report.freeze_record.json_sha256 = "0" * 64
    _, wrong_source = pdf_delivery.deliver_and_verify_pdf(report, storage=backend, carry_forward_ids=["PRIOR-1"])
    assert wrong_source.pdf_state == PdfDeliveryState.FAILED and "SHA-256" in wrong_source.failure_reason
