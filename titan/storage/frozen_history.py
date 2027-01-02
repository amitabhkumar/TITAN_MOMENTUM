"""Bounded restoration of full reports, with a revision-bound archive inventory."""
from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import logging
import os
import re
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Literal

from pydantic import AwareDatetime, BaseModel, Field, TypeAdapter, ValidationError

from titan.common.calendar_gate import previous_trading_day
from titan.pipeline.morning import evening_report_matches, latest_evening_basename, parent_frozen_by_cutoff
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


class PublishedResponse(BaseModel):
    """Read back by the publisher adapter from the selected, posted assistant response."""
    response_id: str = Field(min_length=1, max_length=256)
    published_at: AwareDatetime
    visible_urls: list[str]
    evidence_source: Literal["chatgpt_export"]
    evidence_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class PdfPublicationReceipt(BaseModel):
    response_id: str = Field(min_length=1, max_length=256)
    published_at: AwareDatetime
    evidence_source: Literal["chatgpt_export"]
    evidence_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    pdf_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    pdf_link: str


class ScanCounts(BaseModel):
    """Small same-mode coverage baseline in the existing, revision-bound index."""
    mode: Literal["MORNING_SCAN", "EVENING_DISCOVERY"]
    signal_session: date
    listings: int = Field(ge=0)
    ma50: int = Field(ge=0)
    rvol20: int = Field(ge=0)
    delivery_pct: int = Field(ge=0)


class FrozenHistory(BaseModel):
    target_date: str
    scan_counts: dict[str, ScanCounts] = Field(default_factory=dict)
    parent_filename: str | None = None
    parent_freeze: FreezeRecord | None = None
    recovery_basename: str | None = None
    pdf_recovery: dict[str, str] = Field(default_factory=dict)
    freeze_records: list[FreezeRecord] = Field(default_factory=list)
    target_decisions: list[AssessedDecision] = Field(default_factory=list)
    missing_target: list[str] = Field(default_factory=list)
    unindexed: list[str] = Field(default_factory=list)
    unknown_pdf: list[str] = Field(default_factory=list)
    unverified_link_claims: list[str] = Field(default_factory=list)
    unknown_json: list[str] = Field(default_factory=list)
    publications: dict[str, PdfPublicationReceipt] = Field(default_factory=dict)


class _Header(BaseModel):
    source_id: str
    counts: ScanCounts | None = None
    revision: str
    basename: str
    final: bool = False
    record: FreezeRecord | None = None
    decision_count: int | None = Field(default=None, ge=0)
    unverified_link_claim: bool = False
    publication: PdfPublicationReceipt | None = None


def _atomic_write(path: Path, raw: bytes) -> None:
    with NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(raw)
    try:
        os.replace(tmp.name, path)
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def unverified_legacy_link(record: FreezeRecord) -> FreezeRecord:
    """Operational view for a historic Link claim without evidence of posting."""
    if record.pdf_state != PdfDeliveryState.LINKED:
        return record
    return record.model_copy(update={
        "pdf_state": PdfDeliveryState.PENDING,
        "pdf_failure_reason": "Historical link claim has no verified posted-response receipt.",
        "carry_forward_record_id": record.carry_forward_record_id or record.artifact_basename,
    })


def load_frozen_history(frozen_dir: Path) -> FrozenHistory | None:
    path = frozen_dir / _LOCAL
    if not path.exists():
        return None
    history = FrozenHistory.model_validate_json(path.read_bytes())
    # A warm local cache can predate publication receipts.
    for i, record in enumerate(history.freeze_records):
        stem = record.artifact_basename
        if record.pdf_state == PdfDeliveryState.LINKED and stem not in history.publications:
            history.freeze_records[i] = unverified_legacy_link(record)
            if stem not in history.unknown_pdf:
                history.unknown_pdf.append(stem)
            if stem not in history.unverified_link_claims:
                history.unverified_link_claims.append(stem)
    return history


def _revision(item: dict) -> str:
    for field in ("md5Checksum", "version", "modifiedTime"):
        if item.get(field):
            return f"{field}:{item[field]}"
    return ""


def _index_key(header: _Header) -> str:
    key = json.dumps([header.source_id, header.revision, header.basename], separators=(",", ":")).encode()
    if header.record and header.record.weekly_evidence is not None:
        # Retain legacy names, bind new projections to the exact receipt and source bytes.
        key += json.dumps([header.record.json_sha256, header.record.verified_at_ist,
                          header.record.weekly_evidence,
                          header.publication.model_dump(mode="json") if header.publication else None],
                          sort_keys=True, separators=(",", ":")).encode()
    suffix = f"final-{header.record.pdf_state.value}" if header.final and header.record else "legacy"
    if header.publication:
        suffix = "published-" + hashlib.sha256(header.publication.response_id.encode()).hexdigest()
    return f"v1-{hashlib.sha256(key).hexdigest()}-{suffix}.json"


def _status_order(header: _Header) -> tuple[bool, int, bool, float, str]:
    # Replays can race or fail after an earlier success. A late, less complete
    # write must never replace stronger evidence for the same source bytes.
    states = [PdfDeliveryState.PENDING, PdfDeliveryState.FAILED, PdfDeliveryState.SAVED, PdfDeliveryState.LINKED]
    publication = header.publication
    return (header.final, states.index(header.record.pdf_state) if header.record else -1,
            bool(publication), -publication.published_at.timestamp() if publication else 0,
            publication.response_id if publication else "")


def _save(client, folder, header: _Header, cards: list[AssessedDecision]) -> None:
    # Metadata-only folder listing supplies all cumulative state. Only same-day recall
    # consumes the small media payload containing up to five headline and five flagged cards.
    client.upsert_bytes(folder, _index_key(header), _CARDS.dump_json(cards),
                        mimetype="application/json", description=header.model_dump_json())


def _index_header(item: dict) -> _Header | None:
    try:
        header = _Header.model_validate_json(item.get("description") or "")
    except ValidationError:
        return None
    if _index_key(header) != item.get("name") or (header.record and header.record.artifact_basename != header.basename):
        return None
    if header.publication:
        if (not header.final or not header.record or header.record.pdf_state != PdfDeliveryState.LINKED
                or header.publication.pdf_link != header.record.pdf_link):
            return None
    elif header.record and header.record.pdf_state == PdfDeliveryState.LINKED:
        header.unverified_link_claim = True
        header.record = unverified_legacy_link(header.record)
    return header


def _unique_named(items: list[dict], name: str) -> dict | None:
    matches = [item for item in items if item["name"] == name]
    return matches[0] if len(matches) == 1 else None


def _refresh_saved_pdf_links(client, headers: dict[str, _Header]) -> None:
    """Offer a carried link only while the verified bytes still exist under its unique Drive ID."""
    saved = [h.record for h in headers.values()
             if h.record and h.record.pdf_state == PdfDeliveryState.SAVED and h.record.pdf_link]
    if not saved:
        return
    files = {}
    try:
        for item in client.list_files(client.ensure_folder("pdf")):
            name = item["name"]
            files[name] = None if name in files else item
    except _MEDIA_ERRORS as exc:
        logger.warning("Cannot check outstanding PDF metadata: %s", exc)
        files.clear()
    from titan.render.pdf_delivery import is_delivery_link

    for record in saved:
        item = files.get(record.artifact_basename + ".pdf")
        if (item and item["id"] == record.pdf_file_id and record.pdf_md5
                and item.get("md5Checksum") == record.pdf_md5
                and is_delivery_link(item.get("webViewLink", ""), record.pdf_file_id)):
            record.pdf_link = item["webViewLink"]
        else:
            record.pdf_link = ""
            record.pdf_failure_reason = "The saved PDF's current Drive identity, contents or link need verification."


def acknowledge_pdf_publication(
    client: GoogleDriveClient, *, basename: str, frozen_sha256: str, response_id: str,
    fetch_posted_response: Callable[[str], PublishedResponse | None],
) -> bool:
    """Record a verified link posted in a final response from the publisher's original export.

    The adapter establishes response visibility, finality and authorship. An operator-supplied
    export provides the evidence. Its digest identifies the exact input, without storing chat text.
    """
    if not ARTIFACT_NAME_PATTERN.fullmatch(basename) or not re.fullmatch(r"[0-9a-f]{64}", frozen_sha256):
        return False
    posted = fetch_posted_response(response_id)
    if not posted or posted.response_id != response_id or posted.published_at > datetime.now(timezone.utc):
        return False
    from titan.render.pdf_delivery import is_delivery_link, verify_persisted_pdf

    folders = client.list_folders(client.root_folder_id)
    frozen = _unique_named(folders, "frozen")
    pdf = _unique_named(folders, "pdf")
    index = _unique_named(folders, _INDEX)
    if not frozen or not pdf or not index:
        return False
    originals = client.list_files(frozen["id"])
    source = _unique_named(originals, basename + ".json")
    artifact = _unique_named(client.list_files(pdf["id"]), basename + ".pdf")
    if not source or not artifact or not source.get("md5Checksum") or not artifact.get("md5Checksum"):
        return False
    saved = None
    previous = None
    for item in client.list_files(index["id"]):
        header = _index_header(item)
        if not header or not header.final or not header.record:
            continue
        record = header.record
        if ((header.basename, header.source_id, header.revision) != (basename, source["id"], _revision(source))
                or not record.durably_frozen or record.json_state != JsonFreezeState.VERIFIED
                or record.json_file_id != source["id"] or record.json_sha256 != frozen_sha256
                or record.pdf_file_id != artifact["id"] or record.pdf_link not in posted.visible_urls):
            continue
        if not is_delivery_link(record.pdf_link, record.pdf_file_id):
            continue
        if header.publication and header.publication.response_id == response_id:
            previous = header.publication
            saved = header
        if record.pdf_state == PdfDeliveryState.SAVED:
            saved = header
    if not saved:
        # Legacy runs have a freeze receipt but may predate the independent Saved
        # index. Reconstruct the identity from the receipt and validate both files.
        original_receipt = _unique_named(originals, basename + ".freeze_receipt.json")
        link = next((url for url in posted.visible_urls if is_delivery_link(url, artifact["id"])), None)
        if not original_receipt or not link:
            return False
        try:
            record = FreezeRecord.model_validate_json(client.download_bytes(original_receipt["id"]))
        except ValueError:
            return False
        if (record.artifact_basename != basename or record.json_file_id != source["id"]
                or record.json_sha256 != frozen_sha256 or not record.durably_frozen
                or record.json_state != JsonFreezeState.VERIFIED):
            return False
        record = record.model_copy(update={
            "pdf_state": PdfDeliveryState.SAVED, "pdf_file_id": artifact["id"], "pdf_link": link,
        })
        saved = _Header(source_id=source["id"], revision=_revision(source), basename=basename, final=True, record=record)
    record = saved.record
    assert record is not None
    try:
        available_at = [datetime.fromisoformat(ts) for ts in (record.verified_at_ist, artifact["modifiedTime"])]
        if any(t.utcoffset() is None or t > posted.published_at for t in available_at):
            return False
    except (KeyError, TypeError, ValueError):
        return False
    if previous:
        return previous.published_at == posted.published_at and previous.pdf_link == record.pdf_link

    frozen_bytes = client.download_bytes(source["id"])
    pdf_bytes = client.download_bytes(artifact["id"])
    if (hashlib.sha256(frozen_bytes).hexdigest() != frozen_sha256
            or hashlib.md5(pdf_bytes).hexdigest() != artifact["md5Checksum"]):
        return False
    try:
        report = TitanRunReport.model_validate_json(frozen_bytes)
        if report.freeze_record.artifact_basename != basename:
            return False
        if verify_persisted_pdf(pdf_bytes, report.model_copy(update={"freeze_record": record}), legacy=True):
            return False
    except ValueError:
        return False
    receipt = PdfPublicationReceipt(
        response_id=response_id, published_at=posted.published_at, evidence_source=posted.evidence_source,
        evidence_sha256=posted.evidence_sha256, pdf_sha256=hashlib.sha256(pdf_bytes).hexdigest(),
        pdf_link=record.pdf_link,
    )
    linked = record.model_copy(update={"pdf_state": PdfDeliveryState.LINKED, "carry_forward_record_id": "",
                                       "pdf_failure_reason": ""})
    cards = report.headline_decisions + report.flagged_decisions
    header = saved.model_copy(update={"record": linked, "publication": receipt, "unverified_link_claim": False,
                                      "decision_count": len(cards)})
    _save(client, index["id"], header, cards)
    return True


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
    stored = json.loads(raw)
    if record.weekly_evidence != stored["freeze_record"].get("weekly_evidence"):
        return False
    if record.weekly_evidence is not None:
        # Only the originally saved lists can appear in a later recall comparison.
        expected = [[d["decision_id"], d["security"]["isin"], d["direction"], d["bucket"]]
                    for bucket in ("headline_decisions", "flagged_decisions") for d in stored[bucket]]
        if (record.weekly_evidence.get("cards") != expected
                or record.weekly_evidence.get("name") != record.artifact_basename):
            return False
    unsupported = record.pdf_state == PdfDeliveryState.LINKED
    record = unverified_legacy_link(record)
    cards = report.headline_decisions + report.flagged_decisions
    header = _Header(source_id=str(item["id"]), revision=_revision(item), basename=record.artifact_basename,
                     record=record, final=True, decision_count=len(cards), unverified_link_claim=unsupported)
    # Take counts from the same bytes whose digest was checked, never from a later in-memory report.
    if report.momentum_scan is not None:
        scan = stored.get("momentum_scan") or {}
        if (scan.get("validation") or {}).get("version") == "R46" and scan.get("signal_session"):
            metrics = scan["metric_counts"]
            header.counts = ScanCounts(mode=stored["mode"], signal_session=scan["signal_session"],
                                       listings=scan["listing_count"], ma50=metrics["ma50"],
                                       rvol20=metrics["rvol20"], delivery_pct=metrics["delivery_pct"])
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
        header.unverified_link_claim = record.pdf_state == PdfDeliveryState.LINKED
        header.record = unverified_legacy_link(record)
        cards = _CARDS.validate_python(obj["headline_decisions"] + obj["flagged_decisions"])
    except (ValueError, KeyError, TypeError):
        return []
    header.decision_count = len(cards)
    return cards


def sync_frozen_history(client: GoogleDriveClient, *, frozen_folder_id: str,
                        frozen_dir: Path, as_of_date: date, limit: int = 12,
                        pdf_recovery_slot: int | None = None, parent_cutoff: datetime | None = None) -> int:
    """Download at most limit full reports, preserving target-day recall and cumulative inventory."""
    if limit < 0:
        raise ValueError("frozen report download cap must be non-negative")
    target = as_of_date.isoformat()
    result = FrozenHistory(target_date=target)
    frozen_dir.mkdir(parents=True, exist_ok=True)
    # Basenames, not modified timestamps, select the market session on historical reruns.
    by_name = {}
    ambiguous = set()
    receipted = set()
    frozen_files = client.list_files(frozen_folder_id)
    for item in frozen_files:
        name = str(item.get("name", ""))
        if name.endswith(".freeze_receipt.json"):
            receipted.add(name.removesuffix(".freeze_receipt.json"))
            continue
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
        header = _index_header(item)
        if not header:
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

    newest = sorted(by_name, reverse=True)
    parent = latest_evening_basename(newest, previous_trading_day(target), (as_of_date - timedelta(days=1)).isoformat())
    recovery = []
    if pdf_recovery_slot is not None:
        from titan.render.pdf_delivery import is_delivery_link

        _refresh_saved_pdf_links(client, headers)

        for stem in sorted(by_name.keys() - ambiguous):
            record = headers[stem].record
            if not (stem in receipted or (record and record.durably_frozen)):
                continue
            if record and (record.pdf_state == PdfDeliveryState.LINKED or (
                record.pdf_state == PdfDeliveryState.SAVED and is_delivery_link(record.pdf_link, record.pdf_file_id)
            )):
                continue
            recovery.append(stem)
        if recovery:
            # Rotate across formal runs so a damaged original cannot starve the rest.
            recovery = [recovery[pdf_recovery_slot % len(recovery)]]
    # One bound covers mandatory restores and legacy migration. Already-indexed
    # history never consumes a full-report download, except for the precise parent.
    plan = dict.fromkeys(
        ([parent] if parent else []) + [s for s in newest if s[11:21] == target and s not in indexed]
        + recovery + [s for s in newest if s not in indexed]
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
                if evening_report_matches(report, stem):
                    if parent_cutoff is None:
                        result.parent_filename = path.name
                    else:
                        record = headers[stem].record
                        if not record or not record.durably_frozen:
                            receipt = _unique_named(frozen_files, stem + ".freeze_receipt.json")
                            record = None
                            if receipt:
                                record = FreezeRecord.model_validate_json(client.download_bytes(str(receipt["id"])))
                        if record and parent_frozen_by_cutoff(report, raw, record, str(item["id"]), parent_cutoff):
                            result.parent_freeze = record
                            result.parent_filename = path.name
            except (ValueError, *_MEDIA_ERRORS):
                pass
        if stem not in indexed:
            header = headers[stem]
            cards_by_name[stem] = _project(raw, header)
            if header.revision:
                _save(client, index_dir, header, cards_by_name[stem])
        if stem in recovery:
            result.recovery_basename = stem

    for stem in sorted(by_name):
        header = headers[stem]
        record = header.record if stem not in ambiguous else None
        if record:
            if record.weekly_evidence is not None and not (
                header.final and record.json_file_id == header.source_id
                and record.json_state == JsonFreezeState.VERIFIED and record.durably_frozen
            ):
                # A legacy projection, stale source or a missing receipt supplies no performance data.
                record = record.model_copy(update={"weekly_evidence": None})
            if (header.final and header.counts is not None and record.durably_frozen
                    and record.json_state == JsonFreezeState.VERIFIED and record.json_file_id == header.source_id
                    and record.json_sha256 and stem[11:21] < target and f"_{header.counts.mode}_" in stem):
                result.scan_counts[stem] = header.counts
            result.freeze_records.append(record)
            if header.publication:
                result.publications[stem] = header.publication
        else:
            result.unindexed.append(stem)
        if header.unverified_link_claim:
            result.unverified_link_claims.append(stem)
        if not record or header.unverified_link_claim or (not header.final and record.pdf_state == PdfDeliveryState.PENDING):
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
