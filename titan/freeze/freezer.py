from __future__ import annotations

import hashlib
from datetime import datetime
from pathlib import Path
from typing import Protocol
from zoneinfo import ZoneInfo
from pydantic import BaseModel, Field

from titan.schemas.sop_v3_models import (
    ARTIFACT_NAME_PATTERN,
    FreezeRecord,
    JsonFreezeState,
    PdfDeliveryState,
    RunMode,
    TitanRunReport,
)

IST = ZoneInfo("Asia/Kolkata")
NOT_DURABLY_FROZEN_LABEL = "NOT DURABLY FROZEN"
HASH_INTEGRITY_NOTE = (
    "SOP-14: SHA-256 verifies byte-level artifact integrity; it never proves publication time."
)


class ArtifactStorageBackend(Protocol):
    """Storage abstraction supporting local filesystem now and Google Drive in production."""

    def write_bytes(self, filename: str, data: bytes) -> str:
        """Persist bytes and return durable storage file_id."""
        ...

    def read_bytes(self, file_id: str) -> bytes:
        """Read persisted bytes back using file_id."""
        ...


class LocalFilesystemStorage:
    """Local disk storage backend for development, tests, and Cloud Run staging."""

    def __init__(self, base_dir: Path = Path("output_local/frozen")) -> None:
        self.base_dir = base_dir
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def write_bytes(self, filename: str, data: bytes) -> str:
        target = self.base_dir / filename
        target.write_bytes(data)
        return str(target.resolve())

    def read_bytes(self, file_id: str) -> bytes:
        return Path(file_id).read_bytes()


def build_artifact_basename(session_date: str, mode: RunMode, run_id: str) -> str:
    """Construct and validate TITAN_V3.0_YYYY-MM-DD_MODE_RUNID basename (SOP-14)."""
    basename = f"TITAN_V3.0_{session_date}_{mode.value}_{run_id}"
    if not ARTIFACT_NAME_PATTERN.match(basename):
        raise ValueError(
            f"SOP-14: Constructed basename '{basename}' violates TITAN_V3.0_YYYY-MM-DD_MODE_RUNID."
        )
    return basename


def compute_sha256_hex(raw_bytes: bytes) -> str:
    return hashlib.sha256(raw_bytes).hexdigest()


def verify_persisted_json_payload(
    original_report: TitanRunReport,
    persisted_bytes: bytes,
    expected_sha256: str,
) -> list[str]:
    """
    SOP-14: Read back persisted JSON bytes and verify SHA-256 + IDs, target, cutoff,
    ranks, directions, warnings, and pending work.
    Returns a list of discrepancies (empty list == verified).
    """
    errors: list[str] = []

    actual_sha256 = compute_sha256_hex(persisted_bytes)
    if actual_sha256 != expected_sha256:
        errors.append(
            f"SHA-256 mismatch: expected {expected_sha256}, read back {actual_sha256}"
        )

    try:
        reloaded = TitanRunReport.model_validate_json(persisted_bytes.decode("utf-8"))
    except Exception as exc:
        errors.append(f"JSON schema readback parse failure: {exc}")
        return errors

    # 1. Run ID & SOP version
    if reloaded.run_id != original_report.run_id:
        errors.append(f"run_id mismatch: {reloaded.run_id} != {original_report.run_id}")
    if reloaded.sop_version != original_report.sop_version:
        errors.append(f"sop_version mismatch: {reloaded.sop_version} != {original_report.sop_version}")

    # 2. Target (mode & session_date)
    if reloaded.mode != original_report.mode:
        errors.append(f"mode mismatch: {reloaded.mode} != {original_report.mode}")
    if reloaded.calendar_gate.session_date != original_report.calendar_gate.session_date:
        errors.append(
            f"session_date mismatch: {reloaded.calendar_gate.session_date} != {original_report.calendar_gate.session_date}"
        )

    # 3. Cutoff timestamp
    if reloaded.calendar_gate.cutoff_time_ist != original_report.calendar_gate.cutoff_time_ist:
        errors.append(
            f"cutoff_time_ist mismatch: {reloaded.calendar_gate.cutoff_time_ist} != {original_report.calendar_gate.cutoff_time_ist}"
        )

    # 4 & 5. Ranks, IDs, directions, and warnings across Headline & Flagged cards
    orig_headline = [
        (c.decision_id, c.event_id, c.direction, tuple(c.inherited_open_warnings))
        for c in original_report.headline_decisions
    ]
    rel_headline = [
        (c.decision_id, c.event_id, c.direction, tuple(c.inherited_open_warnings))
        for c in reloaded.headline_decisions
    ]
    if rel_headline != orig_headline:
        errors.append("Headline decisions (ranks/IDs/directions/warnings) mismatch on readback")

    orig_flagged = [
        (c.decision_id, c.event_id, c.direction, tuple(c.inherited_open_warnings))
        for c in original_report.flagged_decisions
    ]
    rel_flagged = [
        (c.decision_id, c.event_id, c.direction, tuple(c.inherited_open_warnings))
        for c in reloaded.flagged_decisions
    ]
    if rel_flagged != orig_flagged:
        errors.append("Flagged decisions (ranks/IDs/directions/warnings) mismatch on readback")

    # 6. Evening continuity warnings
    orig_ev = [
        (e.decision_id, e.event_id, e.thesis_status, e.action_status, tuple(e.inherited_open_warnings))
        for e in original_report.evening_parent_statuses
    ]
    rel_ev = [
        (e.decision_id, e.event_id, e.thesis_status, e.action_status, tuple(e.inherited_open_warnings))
        for e in reloaded.evening_parent_statuses
    ]
    if rel_ev != orig_ev:
        errors.append("Evening parent statuses / inherited warnings mismatch on readback")

    # 7. Pending work
    orig_pending = [
        (p.pending_id, p.event_id, p.exact_unanswered_question, p.is_consequential)
        for p in original_report.pending_items
    ]
    rel_pending = [
        (p.pending_id, p.event_id, p.exact_unanswered_question, p.is_consequential)
        for p in reloaded.pending_items
    ]
    if rel_pending != orig_pending:
        errors.append("Pending items mismatch on readback")

    return errors


class FreezeVerificationResult(BaseModel):
    """Outcome summary of SOP-14 JSON freeze + readback verification."""

    artifact_basename: str
    status_label: str
    durably_frozen: bool
    json_state: JsonFreezeState
    json_file_id: str = ""
    json_sha256: str = ""
    issued_at_ist: str = ""
    verified_at_ist: str = ""
    hash_note: str = HASH_INTEGRITY_NOTE
    errors: list[str] = Field(default_factory=list)


def freeze_and_verify_report(
    report: TitanRunReport,
    *,
    storage: ArtifactStorageBackend,
) -> tuple[TitanRunReport, FreezeVerificationResult]:
    """
    SOP-14: Persist report JSON as TITAN_V3.0_YYYY-MM-DD_MODE_RUNID.json, read it back,
    verify integrity + core SOP fields, and write a freeze receipt.
    Any write/readback failure marks json_state=Unverified and durably_frozen=False (NOT DURABLY FROZEN).
    """
    from titan.schemas.research import check_rejection
    from titan.schemas.sop_v3_models import AccessStatus, AccessLabel

    # Apply new checks only on write. Original receipts and frozen bytes remain readable.
    for card in report.rejected_thesis_items:
        check_rejection(card.rejection_reason, card.invalidated_premise, card.rejection_evidence_ids)
    for card in report.headline_decisions + report.flagged_decisions:
        access = AccessStatus.model_validate(card.access_status.model_dump())
        if access != card.access_status or access.label == AccessLabel.UNAVAILABLE:
            raise ValueError("Invalid access for ranked security")
        if access.label == AccessLabel.UNKNOWN and not any(
            "Access Unknown" in w for w in card.inherited_open_warnings
        ):
            raise ValueError("Ranked Unknown must include the access warning")
    issued_ts = ""  # Only a verified storage receipt can establish issuance.
    basename = build_artifact_basename(
        session_date=report.calendar_gate.session_date,
        mode=report.mode,
        run_id=report.run_id,
    )
    json_filename = f"{basename}.json"

    # The immutable payload precedes publication. Never stamp it with a prediction.
    base_freeze = report.freeze_record.model_copy(
        update={
            "artifact_basename": basename,
            "issued_at_ist": "", "verified_at_ist": "", "durably_frozen": False,
            "json_state": JsonFreezeState.UNVERIFIED, "json_sha256": "", "json_file_id": "",
        }
    )
    report_to_freeze = report.model_copy(update={"freeze_record": base_freeze})
    payload_bytes = report_to_freeze.model_dump_json(indent=2).encode("utf-8")
    expected_sha256 = compute_sha256_hex(payload_bytes)

    try:
        file_id = storage.write_bytes(json_filename, payload_bytes)
        persisted_bytes = storage.read_bytes(file_id)
    except Exception as exc:
        failed_freeze = base_freeze.model_copy(
            update={
                "json_state": JsonFreezeState.UNVERIFIED,
                "durably_frozen": False,
                "json_file_id": "",
                "json_sha256": expected_sha256,
                "issued_at_ist": issued_ts,
                "verified_at_ist": "",
            }
        )
        updated_report = report_to_freeze.model_copy(update={"freeze_record": failed_freeze})
        return updated_report, FreezeVerificationResult(
            artifact_basename=basename,
            status_label=NOT_DURABLY_FROZEN_LABEL,
            durably_frozen=False,
            json_state=JsonFreezeState.UNVERIFIED,
            json_sha256=expected_sha256,
            issued_at_ist=issued_ts,
            errors=[f"Storage write/readback exception: {exc}"],
        )

    discrepancies = verify_persisted_json_payload(
        report_to_freeze,
        persisted_bytes=persisted_bytes,
        expected_sha256=expected_sha256,
    )

    if discrepancies:
        failed_freeze = base_freeze.model_copy(
            update={
                "json_state": JsonFreezeState.UNVERIFIED,
                "durably_frozen": False,
                "json_file_id": file_id,
                "json_sha256": expected_sha256,
                "issued_at_ist": issued_ts,
                "verified_at_ist": "",
            }
        )
        updated_report = report_to_freeze.model_copy(update={"freeze_record": failed_freeze})
        return updated_report, FreezeVerificationResult(
            artifact_basename=basename,
            status_label=NOT_DURABLY_FROZEN_LABEL,
            durably_frozen=False,
            json_state=JsonFreezeState.UNVERIFIED,
            json_file_id=file_id,
            json_sha256=expected_sha256,
            issued_at_ist=issued_ts,
            errors=discrepancies,
        )

    verified_ts = datetime.now(IST).isoformat()
    issued_ts = verified_ts
    verified_freeze = base_freeze.model_copy(
        update={
            "json_state": JsonFreezeState.VERIFIED,
            "durably_frozen": True,
            "json_file_id": file_id,
            "json_sha256": expected_sha256,
            "issued_at_ist": issued_ts,
            "verified_at_ist": verified_ts,
        }
    )
    updated_report = report_to_freeze.model_copy(update={"freeze_record": verified_freeze})

    # Persist companion freeze receipt without mutating the hashed JSON artifact bytes
    receipt_filename = f"{basename}.freeze_receipt.json"
    storage.write_bytes(receipt_filename, verified_freeze.model_dump_json(indent=2).encode("utf-8"))

    return updated_report, FreezeVerificationResult(
        artifact_basename=basename,
        status_label="DURABLY FROZEN (JSON VERIFIED)",
        durably_frozen=True,
        json_state=JsonFreezeState.VERIFIED,
        json_file_id=file_id,
        json_sha256=expected_sha256,
        issued_at_ist=issued_ts,
        verified_at_ist=verified_ts,
    )
