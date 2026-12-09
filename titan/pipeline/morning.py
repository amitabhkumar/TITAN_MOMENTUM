from __future__ import annotations

from pathlib import Path
from typing import Literal
from pydantic import BaseModel, Field, model_validator

from titan.schemas.sop_v3_models import (
    AssessedDecision,
    CohortType,
    EveningActionStatus,
    EveningParentStatus,
    EveningThesisStatus,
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


def resolve_parent_evening_run(
    *,
    expected_parent_date: str,
    candidate_reports: list[TitanRunReport] | None = None,
    archive_dir: Path | None = None,
) -> ParentResolutionResult:
    """
    SOP-13: Resolve the linked parent EVENING_DISCOVERY report before morning reporting.
    Fail-closed: if missing, returns found=False with an explicit continuity warning.
    """
    reports: list[TitanRunReport] = list(candidate_reports or [])

    if archive_dir is not None and archive_dir.exists():
        pattern = f"TITAN_V3.0_{expected_parent_date}_EVENING_DISCOVERY_*.json"
        for json_path in sorted(archive_dir.glob(pattern)):
            if json_path.name.endswith(".freeze_receipt.json"):
                continue
            rep = TitanRunReport.model_validate_json(json_path.read_text(encoding="utf-8"))
            reports.append(rep)

    matching_evening = [
        r
        for r in reports
        if r.mode == RunMode.EVENING_DISCOVERY
        and r.calendar_gate.session_date == expected_parent_date
    ]

    if not matching_evening:
        return ParentResolutionResult(
            found=False,
            parent_run_id=None,
            parent_session_date=expected_parent_date,
            parent_report=None,
            continuity_warning=(
                f"SOP-13 Missing Parent Run: No verified EVENING_DISCOVERY report found for {expected_parent_date}."
            ),
        )

    latest_parent = matching_evening[-1]
    return ParentResolutionResult(
        found=True,
        parent_run_id=latest_parent.run_id,
        parent_session_date=latest_parent.calendar_gate.session_date,
        parent_report=latest_parent,
        continuity_warning="",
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
            pair = (pend.decision_id, pend.event_id)
            if pair not in required_pairs:
                required_pairs[pair] = (pend.security.ticker, [])

    review_by_pair: dict[tuple[str, str], EveningParentStatus] = {}
    for rev in evening_reviews:
        if rev.parent_run_id != parent_report.run_id:
            raise ValueError(
                f"SOP-13: EveningParentStatus parent_run_id '{rev.parent_run_id}' != '{parent_report.run_id}'."
            )
        review_by_pair[(rev.decision_id, rev.event_id)] = rev

    missing = set(required_pairs.keys()) - set(review_by_pair.keys())
    if missing:
        raise ValueError(
            f"SOP-13: Morning continuity missing mandatory review for parent evening items: {sorted(missing)}"
        )

    enriched_reviews: list[EveningParentStatus] = []
    warnings_by_pair: dict[tuple[str, str], list[str]] = {}

    for rev in evening_reviews:
        pair = (rev.decision_id, rev.event_id)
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
