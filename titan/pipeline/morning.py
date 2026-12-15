from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
import hashlib
from pathlib import Path
from typing import Literal
from pydantic import BaseModel, Field, model_validator

from titan.schemas.sop_v3_models import (
    ARTIFACT_NAME_PATTERN,
    AssessedDecision,
    CohortType,
    EveningActionStatus,
    EveningParentStatus,
    EveningThesisStatus,
    FreezeRecord,
    JsonFreezeState,
    MorningAdditionClass,
    PendingItem,
    RunMode,
    TitanRunReport,
)

NO_PREOPEN_AT_0830_MSG = "08:30 IST cutoff: no observed Indian pre-open confirmation."


class ParentResolutionResult(BaseModel):
    """SOP-13: Result of resolving the linked parent EVENING_DISCOVERY run."""

    found: bool
    parent_run_id: str | None = None
    parent_session_date: str | None = None
    parent_report: TitanRunReport | None = None
    continuity_warning: str = ""
    parent_sha256: str | None = None


def latest_evening_basename(basenames: Iterable[str], earliest: str, latest: str) -> str | None:
    """Use the latest eligible dated artifact and the existing run-ID tie-break within a day."""
    return max((
        stem for stem in basenames
        if ARTIFACT_NAME_PATTERN.fullmatch(stem) and earliest <= stem[11:21] <= latest
        and stem[22:].rsplit("_", 1)[0] == RunMode.EVENING_DISCOVERY.value
    ), default=None)


def evening_report_matches(report: TitanRunReport, basename: str) -> bool:
    return (
        report.mode == RunMode.EVENING_DISCOVERY
        and report.freeze_record.artifact_basename == basename
        and f"TITAN_V3.0_{report.calendar_gate.session_date}_{report.mode.value}_{report.run_id}" == basename
    )


def parent_frozen_by_cutoff(
    report: TitanRunReport, raw: bytes, record: FreezeRecord, source_id: str, cutoff: datetime,
) -> bool:
    """Verify the exact immutable source was issued and read back before the morning lookup."""
    if not (
        record.artifact_basename == report.freeze_record.artifact_basename and record.durably_frozen
        and record.json_state == JsonFreezeState.VERIFIED and source_id and record.json_file_id == source_id
        and record.json_sha256 == hashlib.sha256(raw).hexdigest()
    ):
        return False
    try:
        issued = datetime.fromisoformat(record.issued_at_ist)
        verified = datetime.fromisoformat(record.verified_at_ist)
        return (cutoff.utcoffset() is not None and (
                    (not report.freeze_record.issued_at_ist and issued == verified) or
                    report.freeze_record.issued_at_ist == record.issued_at_ist)
                and issued <= verified <= cutoff)
    except (TypeError, ValueError):
        return False


def resolve_parent_evening_run(
    *,
    expected_parent_date: str,
    earliest_parent_date: str | None = None,
    candidate_reports: list[TitanRunReport] | None = None,
    archive_dir: Path | None = None,
    archive_filenames: list[str] | None = None,
    cutoff: datetime | None = None,
    drive_freeze: FreezeRecord | None = None,
) -> ParentResolutionResult:
    """Resolve the newest eligible evening without substituting an older report for an unreadable parent."""
    reports = {r.freeze_record.artifact_basename: r for r in candidate_reports or []}
    if archive_dir is not None and archive_filenames is None:
        archive_filenames = [p.name for p in archive_dir.glob("TITAN_V3.0_*_EVENING_DISCOVERY_*.json")]
    stems = set(reports)
    stems.update(name[:-5] for name in archive_filenames or [] if name.endswith(".json"))
    parent = latest_evening_basename(stems, earliest_parent_date or expected_parent_date, expected_parent_date)
    report = reports.get(parent) if parent else None
    if parent and archive_dir is not None:
        path = archive_dir / (parent + ".json")
        try:
            raw = path.read_bytes()
            report = TitanRunReport.model_validate_json(raw)
            if cutoff is not None:
                record = drive_freeze or FreezeRecord.model_validate_json(
                    (archive_dir / (parent + ".freeze_receipt.json")).read_bytes()
                )
                source_id = record.json_file_id if drive_freeze is not None else str(path.resolve())
                if not parent_frozen_by_cutoff(report, raw, record, source_id, cutoff):
                    report = None
        except (ValueError, OSError):
            report = None
    elif cutoff is not None:
        report = None  # In-memory reports alone do not establish when their bytes were frozen.
    if not report or not parent or not evening_report_matches(report, parent):
        return ParentResolutionResult(
            found=False,
            parent_session_date=expected_parent_date,
            continuity_warning=f"SOP-13 Missing Parent Run: cannot resolve evening parent {parent or expected_parent_date}.",
        )

    parent_date = report.calendar_gate.session_date
    return ParentResolutionResult(
        found=True, parent_sha256=hashlib.sha256(raw).hexdigest() if archive_dir else None,
        parent_run_id=report.run_id, parent_session_date=parent_date, parent_report=report,
        continuity_warning=(
            f"SOP-13 continuity gap: expected evening {expected_parent_date}; last available evening {parent_date}."
            if parent_date < expected_parent_date else ""
        ),
    )


def merge_inherited_warnings(
    parent_warnings: list[str],
    morning_warnings: list[str] | None = None,
) -> list[str]:
    """
    SOP-13: An empty morning warning array can never erase inherited open warnings
    from the parent evening run.
    """
    merged: list[str] = []
    seen: set[str] = set()

    for w in parent_warnings:
        clean = w.strip()
        if clean and clean not in seen:
            seen.add(clean)
            merged.append(clean)

    for w in (morning_warnings or []):
        clean = w.strip()
        if clean and clean not in seen:
            seen.add(clean)
            merged.append(clean)

    return merged


class PreOpenObservation(BaseModel):
    """
    SOP-13: At 08:30 IST there is no observed Indian pre-open confirmation.
    Later pre-open updates (09:00-09:08 IST) must record actual time, phase, and Indicative vs Matched.
    """

    cutoff_time_ist: str
    pre_open_observed: bool
    observed_time_ist: str | None = None
    session_phase: str = ""
    price_type: Literal["None", "Indicative", "Matched"] = "None"
    universal_gap_cutoff_applied: Literal[False] = False
    notes: str = ""

    @model_validator(mode="after")
    def validate_preopen_timing(self) -> "PreOpenObservation":
        if "T08:30" in self.cutoff_time_ist or self.cutoff_time_ist.startswith("08:30"):
            if self.pre_open_observed or self.price_type != "None":
                raise ValueError(
                    "SOP-13: At 08:30 IST cutoff, pre_open_observed must be False and price_type must be 'None'."
                )
            if not self.notes.strip():
                self.notes = NO_PREOPEN_AT_0830_MSG
            return self

        if self.pre_open_observed:
            if not self.observed_time_ist or not self.observed_time_ist.strip():
                raise ValueError("SOP-13: Observed pre-open update requires actual observed_time_ist.")
            if not self.session_phase.strip():
                raise ValueError("SOP-13: Observed pre-open update requires session_phase.")
            if self.price_type not in ("Indicative", "Matched"):
                raise ValueError("SOP-13: Observed pre-open update must specify 'Indicative' or 'Matched'.")
        return self


class MorningAdditionRecord(BaseModel):
    """SOP-13: Explicit classification for newly surfaced items in the morning scan."""

    decision_id: str
    event_id: str
    ticker: str
    addition_class: MorningAdditionClass
    issued_at_ist: str
    cohort: CohortType
    pre_issuance_credit_allowed: bool

    @model_validator(mode="after")
    def validate_late_call_credit(self) -> "MorningAdditionRecord":
        if self.cohort == CohortType.LATE and self.pre_issuance_credit_allowed:
            raise ValueError("SOP-13/16: Late calls receive zero credit for pre-issuance movement.")
        return self


def reconcile_evening_continuity(
    *,
    parent_report: TitanRunReport,
    evening_reviews: list[EveningParentStatus],
    morning_decisions: list[AssessedDecision] | None = None,
) -> tuple[list[EveningParentStatus], list[AssessedDecision]]:
    """
    SOP-13:
    1. Verify every parent evening Headline, Flagged, and consequential Pending item
       has a matching entry in the separate evening_reviews status table.
    2. Propagate all inherited_open_warnings from parent evening decisions into both
       the evening-status table and matching morning AssessedDecision cards.
    """
    required_pairs: dict[tuple[str, str], tuple[str, list[str]]] = {}

    for card in parent_report.headline_decisions + parent_report.flagged_decisions:
        required_pairs[(card.decision_id, card.event_id)] = (
            card.security.ticker,
            list(card.inherited_open_warnings),
        )

    for pend in parent_report.pending_items:
        if pend.is_consequential:
            pair = (pend.pending_id, pend.event_id)
            if pair not in required_pairs:
                required_pairs[pair] = (pend.security.ticker, [])

    review_by_pair: dict[tuple[str, str], EveningParentStatus] = {}
    for rev in evening_reviews:
        if rev.parent_run_id != parent_report.run_id:
            raise ValueError(
                f"SOP-13: EveningParentStatus parent_run_id '{rev.parent_run_id}' != '{parent_report.run_id}'."
            )
        pair = (rev.decision_id or rev.pending_id, rev.event_id)
        if pair in review_by_pair or pair not in required_pairs or required_pairs[pair][0] != rev.ticker:
            raise ValueError("Duplicate, unmatched or wrong-listing evening parent status")
        review_by_pair[pair] = rev

    missing = set(required_pairs.keys()) - set(review_by_pair.keys())
    if missing:
        raise ValueError(
            f"SOP-13: Morning continuity missing mandatory review for parent evening items: {sorted(missing)}"
        )

    enriched_reviews: list[EveningParentStatus] = []
    warnings_by_pair: dict[tuple[str, str], list[str]] = {}

    for rev in evening_reviews:
        pair = (rev.decision_id or rev.pending_id, rev.event_id)
        _, parent_warns = required_pairs.get(pair, (rev.ticker, []))
        merged_warns = merge_inherited_warnings(parent_warns, rev.inherited_open_warnings)
        warnings_by_pair[pair] = merged_warns
        enriched_reviews.append(
            rev.model_copy(update={"inherited_open_warnings": merged_warns})
        )

    enriched_morning_cards: list[AssessedDecision] = []
    for card in (morning_decisions or []):
        pair = (card.decision_id, card.event_id)
        parent_warns = warnings_by_pair.get(pair, [])
        merged_card_warns = merge_inherited_warnings(parent_warns, card.inherited_open_warnings)
        enriched_morning_cards.append(
            card.model_copy(update={"inherited_open_warnings": merged_card_warns})
        )

    return enriched_reviews, enriched_morning_cards


def carry_evening(parent, triage):
    """Account for every parent without inventing a thesis, action or morning approval."""
    by_source = {(p.security.scrip_code, p.source_record_id): p.event_id
                 for p in triage.pending_items + triage.routine_items if p.security.scrip_code}
    current = {p.event_id for p in triage.pending_items + triage.routine_items}
    reviews = []
    for card in parent.headline_decisions + parent.flagged_decisions:
        reviews.append(EveningParentStatus(parent_run_id=parent.run_id, decision_id=card.decision_id,
            event_id=card.event_id, ticker=card.security.ticker, review_state="Awaiting review",
            current_event_id=card.event_id if card.event_id in current else None))
    # Older pending records have no scrip field. Use the same unique NEWSID only with an exact ISIN.
    legacy = {(p.security.isin, p.source_record_id): p.event_id
              for p in triage.pending_items + triage.routine_items if p.security.isin}
    for p in parent.pending_items:
        if not p.is_consequential:
            continue
        sec = p.security
        link = p.event_id if p.event_id in current else None
        if not link and p.source_record_id:
            code = sec.scrip_code or (sec.ticker if sec.exchange == "BSE" else None)
            link = (by_source.get((code, p.source_record_id)) if code else
                    legacy.get((sec.isin, p.source_record_id)))
        reviews.append(EveningParentStatus(parent_run_id=parent.run_id, pending_id=p.pending_id,
            event_id=p.event_id, ticker=sec.ticker, current_event_id=link, review_state="Awaiting review"))
    return reconcile_evening_continuity(parent_report=parent, evening_reviews=reviews)[0]
