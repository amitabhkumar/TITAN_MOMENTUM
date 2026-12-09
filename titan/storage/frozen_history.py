"""Bounded restoration of full reports, with a revision-bound archive inventory."""
from __future__ import annotations

from datetime import date
import hashlib
import json
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING

from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from titan.common.calendar_gate import previous_trading_day
from titan.schemas.sop_v3_models import (
    ARTIFACT_NAME_PATTERN, AssessedDecision, FreezeRecord, JsonFreezeState, PdfDeliveryState, TitanRunReport,
)

if TYPE_CHECKING:
    from titan.storage.gdrive import GoogleDriveClient

try:
    from googleapiclient.errors import HttpError
except ImportError:  # Local-only processing does not need the Drive SDK.
    _MEDIA_ERRORS = (OSError,)
else:
    _MEDIA_ERRORS = (OSError, HttpError)

logger = logging.getLogger(__name__)

_LOCAL = ".frozen_history.json"
_INDEX = "frozen_index"
_CARDS = TypeAdapter(list[AssessedDecision])


class FrozenHistory(BaseModel):
    target_date: str
    parent_filename: str | None = None
    freeze_records: list[FreezeRecord] = Field(default_factory=list)
    target_decisions: list[AssessedDecision] = Field(default_factory=list)
    missing_target: list[str] = Field(default_factory=list)
    unindexed: list[str] = Field(default_factory=list)
    unknown_pdf: list[str] = Field(default_factory=list)
    unknown_json: list[str] = Field(default_factory=list)


class _Header(BaseModel):
    source_id: str
    revision: str
    basename: str
    final: bool = False
    record: FreezeRecord | None = None
    decision_count: int | None = Field(default=None, ge=0)


def _atomic_write(path: Path, raw: bytes) -> None:
    with NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(raw)
    try:
        os.replace(tmp.name, path)
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def load_frozen_history(frozen_dir: Path) -> FrozenHistory | None:
    path = frozen_dir / _LOCAL
    return FrozenHistory.model_validate_json(path.read_bytes()) if path.exists() else None


def _revision(item: dict) -> str:
    for field in ("md5Checksum", "version", "modifiedTime"):
        if item.get(field):
            return f"{field}:{item[field]}"
    return ""


def _index_key(header: _Header) -> str:
    key = json.dumps([header.source_id, header.revision, header.basename], separators=(",", ":")).encode()
    suffix = f"final-{header.record.pdf_state.value}" if header.final and header.record else "legacy"
    return f"v1-{hashlib.sha256(key).hexdigest()}-{suffix}.json"


def _status_order(header: _Header) -> tuple[bool, int]:
    # Replays can race or fail after an earlier success. A late, less complete
    # write must never replace stronger evidence for the same source bytes.
    states = [PdfDeliveryState.PENDING, PdfDeliveryState.FAILED, PdfDeliveryState.SAVED, PdfDeliveryState.LINKED]
    return header.final, states.index(header.record.pdf_state) if header.record else -1


def _save(client, folder, header: _Header, cards: list[AssessedDecision]) -> None:
    # Metadata-only folder listing supplies all cumulative state. Only same-day recall
    # consumes the small media payload containing up to five headline and five flagged cards.
    client.upsert_bytes(folder, _index_key(header), _CARDS.dump_json(cards),
                        mimetype="application/json", description=header.model_dump_json())


def save_final_frozen_summary(client: GoogleDriveClient, frozen_dir: Path, report: TitanRunReport) -> bool:
    record = report.freeze_record
    if not record.durably_frozen or not record.json_file_id or not record.json_sha256:
        return False
    name = record.artifact_basename + ".json"
    item = client.find_file(client.ensure_folder("frozen"), name)
    path = frozen_dir / name
    if not item or str(item["id"]) != record.json_file_id or not path.is_file():
        return False
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != record.json_sha256:
        return False
    # SHA verified at freeze time, MD5 ties these same bytes to the live source revision.
    if item.get("md5Checksum") != hashlib.md5(raw).hexdigest():
        return False
    original = FreezeRecord.model_validate(json.loads(raw)["freeze_record"])
    if original.pdf_state == PdfDeliveryState.LINKED:
        record = record.model_copy(update={
            "pdf_state": original.pdf_state, "pdf_link": original.pdf_link, "pdf_file_id": original.pdf_file_id,
            "pdf_failure_reason": "", "carry_forward_record_id": "",
        })
    elif record.pdf_state == PdfDeliveryState.LINKED:
        # The renderer verified a link and generated a footer. Chat publication
        # has no persistent acknowledgement in this revision.
        record = record.model_copy(update={
            "pdf_state": PdfDeliveryState.SAVED, "carry_forward_record_id": record.artifact_basename,
        })
    cards = report.headline_decisions + report.flagged_decisions
    header = _Header(source_id=str(item["id"]), revision=_revision(item), basename=record.artifact_basename,
                     record=record, final=True, decision_count=len(cards))
    _save(client, client.ensure_folder(_INDEX), header, cards)
    return True


def _project(raw: bytes, header: _Header) -> list[AssessedDecision]:
    # Old report schemas may contain unrelated fields we no longer support. Validate
    # the two projections actually consumed, independently, and preserve explicit gaps.
    try:
        obj = json.loads(raw)
        record = FreezeRecord.model_validate(obj["freeze_record"])
        if record.artifact_basename != header.basename or obj["calendar_gate"]["session_date"] != header.basename[11:21]:
            return []
        header.record = record
        cards = _CARDS.validate_python(obj["headline_decisions"] + obj["flagged_decisions"])
    except (ValueError, KeyError, TypeError):
        return []
    header.decision_count = len(cards)
    return cards


def sync_frozen_history(client: GoogleDriveClient, *, frozen_folder_id: str,
                        frozen_dir: Path, as_of_date: date, limit: int = 12) -> int:
    """Download at most limit full reports, preserving target-day recall and cumulative inventory."""
    if limit < 0:
        raise ValueError("frozen report download cap must be non-negative")
    target = as_of_date.isoformat()
    result = FrozenHistory(target_date=target)
    frozen_dir.mkdir(parents=True, exist_ok=True)
    # Basenames, not modified timestamps, select the market session on historical reruns.
    by_name = {}
    ambiguous = set()
    for item in client.list_files(frozen_folder_id):
        name = str(item.get("name", ""))
        stem = name.removesuffix(".json")
        if name == stem or not ARTIFACT_NAME_PATTERN.fullmatch(stem) or stem[11:21] > target:
            continue
        if stem in by_name and item["id"] != by_name[stem]["id"]:
            ambiguous.add(stem)
        by_name[stem] = item

    index_dir = client.ensure_folder(_INDEX) if by_name else None
    index_files = {}
    # The entire cumulative history is read with paginated Drive metadata listings.
    for item in client.list_files(index_dir) if index_dir else []:
        try:
            header = _Header.model_validate_json(item.get("description") or "")
        except ValidationError:
            continue
        if _index_key(header) != item.get("name") or (header.record and header.record.artifact_basename != header.basename):
            continue
        identity = (header.source_id, header.revision, header.basename)
        if identity not in index_files or _status_order(header) > _status_order(index_files[identity][0]):
            index_files[identity] = (header, item["id"])

    headers = {}
    cards_by_name = {}
    indexed = set()
    missing_cards = set()
    for stem, item in by_name.items():
        header = _Header(source_id=str(item["id"]), revision=_revision(item), basename=stem)
        headers[stem] = header
        if not header.revision or stem in ambiguous:
            continue
        found = index_files.get((header.source_id, header.revision, stem))
        if found:
            known, file_id = found
            headers[stem] = known
            indexed.add(stem)
            if stem[11:21] == target and known.decision_count:
                try:
                    cards = _CARDS.validate_json(client.download_bytes(file_id))
                    if len(cards) != known.decision_count:
                        raise ValueError("inconsistent decision count")
                    cards_by_name[stem] = cards
                except (TypeError, ValueError, *_MEDIA_ERRORS) as exc:
                    logger.warning("Frozen decisions unavailable for %s: %s", stem, exc)
                    missing_cards.add(stem)

    previous = previous_trading_day(target)
    newest = sorted(by_name, reverse=True)
    parent = next((s for s in newest if s.startswith(f"TITAN_V3.0_{previous}_EVENING_DISCOVERY_")), None)
    # One bound covers mandatory restores and legacy migration. Already-indexed
    # history never consumes a full-report download, except for the precise parent.
    plan = dict.fromkeys(
        ([parent] if parent else []) + [s for s in newest if s[11:21] == target and s not in indexed]
        + [s for s in newest if s not in indexed]
    )
    attempts = pulled = 0
    for stem in plan:
        if stem in ambiguous:
            continue
        item = by_name[stem]
        path = frozen_dir / (stem + ".json")
        md5 = item.get("md5Checksum")
        raw = path.read_bytes() if md5 and path.is_file() else None
        if raw is None or hashlib.md5(raw).hexdigest() != md5:
            if attempts >= limit:
                continue
            attempts += 1
            try:
                raw = client.download_bytes(str(item["id"]))
            except _MEDIA_ERRORS as exc:
                logger.warning("Frozen report unavailable for %s: %s", stem, exc)
                continue
            if md5 and hashlib.md5(raw).hexdigest() != md5:
                continue
            if not md5 and _revision(item):
                current = client.find_file(frozen_folder_id, stem + ".json")
                if not current or current["id"] != item["id"] or _revision(current) != _revision(item):
                    continue
            _atomic_write(path, raw)
            pulled += 1
        if stem == parent:
            try:
                report = TitanRunReport.model_validate_json(raw)
                if report.mode.value == "EVENING_DISCOVERY" and report.calendar_gate.session_date == previous:
                    result.parent_filename = path.name
            except ValueError:
                pass
        if stem not in indexed:
            header = headers[stem]
            cards_by_name[stem] = _project(raw, header)
            if header.revision:
                _save(client, index_dir, header, cards_by_name[stem])

    for stem in sorted(by_name):
        header = headers[stem]
        record = header.record if stem not in ambiguous else None
        if record:
            result.freeze_records.append(record)
        else:
            result.unindexed.append(stem)
        if not record or (not header.final and record.pdf_state == PdfDeliveryState.PENDING):
            result.unknown_pdf.append(stem)
        if not record or (not header.final and record.json_state == JsonFreezeState.UNVERIFIED):
            result.unknown_json.append(stem)
        if stem[11:21] == target:
            if not record or header.decision_count is None or stem in missing_cards:
                result.missing_target.append(stem)
            else:
                result.target_decisions.extend(cards_by_name.get(stem, []))
    _atomic_write(frozen_dir / _LOCAL, result.model_dump_json().encode())
    return pulled
