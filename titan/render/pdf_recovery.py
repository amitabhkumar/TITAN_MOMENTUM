"""Recover a bounded set of historical PDF handoffs from their frozen originals."""
from __future__ import annotations

import hashlib
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from titan.freeze.freezer import IST, build_artifact_basename
from titan.render.pdf_delivery import (
    PdfStorageBackend, deliver_and_verify_pdf, is_delivery_link, verify_persisted_pdf,
)
from titan.schemas.sop_v3_models import (
    ARTIFACT_NAME_PATTERN, FreezeRecord, JsonFreezeState, PdfDeliveryState, TitanRunReport,
)
from titan.storage.frozen_history import save_final_frozen_summary

if TYPE_CHECKING:
    from titan.storage.gdrive import GoogleDriveClient


def _verified_original(client: GoogleDriveClient, path: Path, record: FreezeRecord | None) -> TitanRunReport:
    raw = path.read_bytes()
    folder = client.ensure_folder("frozen")
    source = client.find_file(folder, path.name, require_unique=True)
    if not source or source.get("md5Checksum") != hashlib.md5(raw).hexdigest():
        raise ValueError("Cached original differs from the current frozen Drive revision or lacks a checksum.")
    report = TitanRunReport.model_validate_json(raw)
    name = path.stem
    if (report.freeze_record.artifact_basename != name
            or build_artifact_basename(report.calendar_gate.session_date, report.mode, report.run_id) != name):
        raise ValueError("Frozen report identity differs from its filename.")
    if record is None or not record.durably_frozen:
        receipt = client.find_file(folder, name + ".freeze_receipt.json", require_unique=True)
        if not receipt:
            raise ValueError("No verified index record or durable freeze sidecar for the original.")
        receipt_raw = client.download_bytes(str(receipt["id"]))
        if receipt.get("md5Checksum") != hashlib.md5(receipt_raw).hexdigest():
            raise ValueError("Freeze sidecar readback differs from its live Drive revision.")
        record = FreezeRecord.model_validate_json(receipt_raw)
    if (record.artifact_basename != name or not record.durably_frozen
            or record.json_state != JsonFreezeState.VERIFIED
            or record.json_file_id != str(source["id"]) or record.json_sha256 != hashlib.sha256(raw).hexdigest()
            or (report.freeze_record.issued_at_ist and record.issued_at_ist != report.freeze_record.issued_at_ist)
            or (not report.freeze_record.issued_at_ist and record.issued_at_ist != record.verified_at_ist)):
        raise ValueError("Freeze evidence does not verify the original name, issue time, Drive ID and SHA-256.")
    return report.model_copy(update={"freeze_record": record})


def _recover_pdf(report: TitanRunReport, storage: PdfStorageBackend) -> FreezeRecord:
    record = report.freeze_record
    name = record.artifact_basename
    existing = storage.find_pdf(name + ".pdf")
    if existing is None:
        delivered, _ = deliver_and_verify_pdf(report, storage=storage)
        return delivered.freeze_record

    file_id, _ = existing
    if record.pdf_file_id and record.pdf_file_id != file_id:
        raise ValueError("Existing PDF has a different Drive ID from the recorded PDF.")
    raw = storage.read_pdf_bytes(file_id)
    # Old-template PDFs require a full visible-content comparison; current PDFs also carry the source hash.
    errors = verify_persisted_pdf(raw, report, legacy=True)
    if errors:
        raise ValueError(f"Existing PDF preserved: {errors[0]}")
    current = storage.find_pdf(name + ".pdf")
    if not current or current[0] != file_id:
        raise ValueError("Existing PDF identity changed during readback.")
    verified_link = current[1] if is_delivery_link(current[1], file_id) else ""
    return record.model_copy(update={
        "pdf_state": PdfDeliveryState.SAVED, "pdf_file_id": file_id, "pdf_link": verified_link,
        "pdf_md5": hashlib.md5(raw).hexdigest(),
        "pdf_failure_reason": "" if verified_link else "Saved PDF lacks a verified Drive link.",
        "carry_forward_record_id": name,
    })


def recover_cached_pdfs(
    client: GoogleDriveClient, frozen_dir: Path, pdf_storage: PdfStorageBackend,
    candidates: Iterable[FreezeRecord | str], *, limit: int = 1,
) -> tuple[list[FreezeRecord], dict[str, str]]:
    """Verify cached originals, repair their PDF handoff, and persist the result in the compact index."""
    if limit < 0:
        raise ValueError("PDF recovery limit must be non-negative.")
    updated: list[FreezeRecord] = []
    notes: dict[str, str] = {}
    attempted: set[str] = set()
    for candidate in candidates:
        if len(attempted) >= limit:
            break
        record = candidate if isinstance(candidate, FreezeRecord) else None
        name = record.artifact_basename if record else candidate
        if name in attempted:
            continue
        if record and record.pdf_state in (PdfDeliveryState.SAVED, PdfDeliveryState.LINKED):
            if is_delivery_link(record.pdf_link, record.pdf_file_id):
                continue
        attempted.add(name)
        try:
            if not ARTIFACT_NAME_PATTERN.fullmatch(name):
                raise ValueError("Invalid frozen artifact basename.")
            report = _verified_original(client, frozen_dir / (name + ".json"), record)
        except Exception as exc:
            notes[name] = f"Original verification failed: {exc}"
            continue
        try:
            recovered = _recover_pdf(report, pdf_storage)
        except Exception as exc:
            recovered = report.freeze_record.model_copy(update={
                "pdf_state": PdfDeliveryState.FAILED, "pdf_link": "", "pdf_failure_reason": str(exc),
                "carry_forward_record_id": name, "pdf_recovered_at_ist": "",
            })
        if recovered.pdf_state == PdfDeliveryState.SAVED:
            recovered = recovered.model_copy(update={"pdf_recovered_at_ist": datetime.now(IST).isoformat()})
        try:
            if not save_final_frozen_summary(client, frozen_dir, report.model_copy(update={"freeze_record": recovered})):
                raise ValueError("Original no longer matches its frozen Drive revision.")
        except Exception as exc:
            notes[name] = f"PDF recovery index persistence failed: {exc}"
            continue
        updated.append(recovered)
        if recovered.pdf_failure_reason:
            notes[name] = recovered.pdf_failure_reason
    return updated, notes
