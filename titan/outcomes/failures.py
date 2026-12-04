from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo
from pydantic import BaseModel, Field, model_validator

from titan.outcomes.recall import MissedMoverCandidate
from titan.outcomes.reconcile import DirectionalVerdict, OutcomeRecord
from titan.schemas.sop_v3_models import FailureCategory

IST = ZoneInfo("Asia/Kolkata")
DEFAULT_FAILURE_LEDGER_PATH = Path("data_local/ledger/failures.jsonl")


class FailureInvestigationRecord(BaseModel):
    """SOP-18: Mandatory structured investigation record for every miss or defect."""

    failure_id: str
    recorded_at_ist: str
    session_date: str
    run_id: str
    subject_type: Literal["MissedTop20Mover", "DirectionalMiss", "DataOrReportingDefect"]
    ticker: str
    exchange: Literal["NSE", "BSE"]
    isin: str
    decision_id: str | None = None
    event_id: str | None = None
    category: FailureCategory
    thesis_or_move_summary: str
    pre_cutoff_evidence: str
    sources_checked: list[str] = Field(min_length=1)
    next_check: str
    known_warning_present: bool = False
    is_weighting_question_not_oversight: bool = False
    no_traceable_cause_confirmed: bool = False
    documented_search_notes: str = ""

    @model_validator(mode="after")
    def validate_sop18_invariants(self) -> "FailureInvestigationRecord":
        for field_name in ("thesis_or_move_summary", "pre_cutoff_evidence", "next_check"):
            val = getattr(self, field_name)
            if not val or not val.strip():
                raise ValueError(f"SOP-18: '{field_name}' cannot be empty.")

        cleaned_sources = [s.strip() for s in self.sources_checked if s and s.strip()]
        if not cleaned_sources:
            raise ValueError("SOP-18: At least one verified source in 'sources_checked' is required.")
        self.sources_checked = cleaned_sources

        # SOP-18: Known warning + directional loss = weighting question, never oversight
        if self.subject_type == "DirectionalMiss" and self.known_warning_present:
            if not self.is_weighting_question_not_oversight:
                raise ValueError(
                    "SOP-18: Directional loss with a pre-existing known warning must set is_weighting_question_not_oversight=True."
                )
            if self.category in (
                FailureCategory.SOURCE_COVERAGE_GAP,
                FailureCategory.EVIDENCE_DETECTED_LATE,
            ):
                raise ValueError(
                    f"SOP-18: Known warning + loss cannot be classified as '{self.category.value}' (it is a weighting question, not oversight)."
                )

        # SOP-18: 'No traceable cause' / 'unresolved' allowed only after documented search
        if self.no_traceable_cause_confirmed or self.category == FailureCategory.UNRESOLVED:
            if not self.documented_search_notes.strip():
                raise ValueError(
                    "SOP-18: 'unresolved' or 'no traceable cause' requires non-empty documented_search_notes."
                )

        return self


def classify_missed_mover(
    *,
    candidate: MissedMoverCandidate,
    run_id: str,
    pre_cutoff_evidence: str,
    sources_checked: list[str],
    next_check: str,
    access_unavailable: bool = False,
    displaced_in_ranking: bool = False,
    in_pending_queue: bool = False,
    route_coverage_gap: bool = False,
    public_before_cutoff_detected_late: bool = False,
    rule_wrongly_applied: bool = False,
    data_or_calc_error: bool = False,
    documented_search_notes: str = "",
) -> FailureInvestigationRecord:
    """
    SOP-18: Deterministically classify a missed Top-20 mover into one of the exact 9 categories
    and build its mandatory investigation record.
    """
    if candidate.post_cutoff_information:
        category = FailureCategory.INFORMATION_RELEASED_LATER
    elif access_unavailable:
        category = FailureCategory.ACCESS_UNAVAILABLE
    elif data_or_calc_error:
        category = FailureCategory.DATA_CALC_REPORTING_ERROR
    elif rule_wrongly_applied:
        category = FailureCategory.RULE_WRONGLY_APPLIED
    elif displaced_in_ranking:
        category = FailureCategory.RANKING_SLOT_LOSS
    elif in_pending_queue:
        category = FailureCategory.COLLECTED_ANALYSIS_UNFINISHED
    elif public_before_cutoff_detected_late:
        category = FailureCategory.EVIDENCE_DETECTED_LATE
    elif route_coverage_gap:
        category = FailureCategory.SOURCE_COVERAGE_GAP
    else:
        category = FailureCategory.UNRESOLVED

    no_traceable = category == FailureCategory.UNRESOLVED
    summary = (
        f"Missed Top-20 {candidate.side} (Rank #{candidate.rank_in_top20}, "
        f"{candidate.return_pct:+.2f}%, RVOL20={candidate.rvol20 if candidate.rvol20 is not None else 'N/A'})"
    )
    if candidate.post_cutoff_event_note:
        summary += f" | Post-cutoff note: {candidate.post_cutoff_event_note}"

    failure_id = f"FAIL-{candidate.session_date}-TOP20-{candidate.side.upper()}-{candidate.rank_in_top20:02d}-{candidate.ticker}"

    return FailureInvestigationRecord(
        failure_id=failure_id,
        recorded_at_ist=datetime.now(IST).isoformat(),
        session_date=candidate.session_date,
        run_id=run_id,
        subject_type="MissedTop20Mover",
        ticker=candidate.ticker,
        exchange=candidate.exchange,
        isin=candidate.isin,
        category=category,
        thesis_or_move_summary=summary,
        pre_cutoff_evidence=pre_cutoff_evidence,
        sources_checked=sources_checked,
        next_check=next_check,
        known_warning_present=False,
        is_weighting_question_not_oversight=False,
        no_traceable_cause_confirmed=no_traceable,
        documented_search_notes=documented_search_notes,
    )


def classify_directional_miss(
    *,
    outcome: OutcomeRecord,
    thesis_summary: str,
    pre_cutoff_evidence: str,
    sources_checked: list[str],
    next_check: str,
    known_open_warnings: list[str] | None = None,
    category_when_no_warning: FailureCategory = FailureCategory.RANKING_SLOT_LOSS,
    documented_search_notes: str = "",
) -> FailureInvestigationRecord:
    """
    SOP-18: Classify a directional loss (DirectionalVerdict.INCORRECT).
    Enforces that any pre-existing known warning marks the miss as a weighting question
    rather than an oversight.
    """
    if outcome.daily_repricing.directional_verdict != DirectionalVerdict.INCORRECT:
        raise ValueError(
            f"SOP-18: classify_directional_miss requires DirectionalVerdict.INCORRECT, got {outcome.daily_repricing.directional_verdict.value}."
        )

    warnings_clean = [w.strip() for w in (known_open_warnings or []) if w and w.strip()]
    has_known_warning = len(warnings_clean) > 0

    if has_known_warning:
        category = (
            category_when_no_warning
            if category_when_no_warning
            not in (FailureCategory.SOURCE_COVERAGE_GAP, FailureCategory.EVIDENCE_DETECTED_LATE)
            else FailureCategory.RANKING_SLOT_LOSS
        )
        full_summary = (
            f"{thesis_summary.strip()} | Signed return={outcome.daily_repricing.signed_return_pct:+.2f}% | "
            f"Weighting question (not oversight): pre-cutoff open warnings existed -> {'; '.join(warnings_clean)}"
        )
    else:
        category = category_when_no_warning
        full_summary = (
            f"{thesis_summary.strip()} | Signed return={outcome.daily_repricing.signed_return_pct:+.2f}%"
        )

    failure_id = f"FAIL-{outcome.signal_date}-{outcome.decision_id}-{outcome.event_id}"

    return FailureInvestigationRecord(
        failure_id=failure_id,
        recorded_at_ist=datetime.now(IST).isoformat(),
        session_date=outcome.signal_date,
        run_id=outcome.run_id,
        subject_type="DirectionalMiss",
        ticker=outcome.ticker,
        exchange=outcome.exchange,
        isin=outcome.isin,
        decision_id=outcome.decision_id,
        event_id=outcome.event_id,
        category=category,
        thesis_or_move_summary=full_summary,
        pre_cutoff_evidence=pre_cutoff_evidence,
        sources_checked=sources_checked,
        next_check=next_check,
        known_warning_present=has_known_warning,
        is_weighting_question_not_oversight=has_known_warning,
        no_traceable_cause_confirmed=(category == FailureCategory.UNRESOLVED),
        documented_search_notes=documented_search_notes,
    )


class FailureLedger:
    """SOP-18: Append-only JSONL ledger for failure classifications and investigation records."""

    def __init__(self, ledger_path: Path = DEFAULT_FAILURE_LEDGER_PATH) -> None:
        self.ledger_path = ledger_path
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)

    def append_record(self, record: FailureInvestigationRecord) -> FailureInvestigationRecord:
        existing = self.load_all_records()
        if any(r.failure_id == record.failure_id for r in existing):
            raise ValueError(f"SOP-18: Duplicate failure_id '{record.failure_id}'.")
        with self.ledger_path.open("a", encoding="utf-8") as f:
            f.write(record.model_dump_json() + "\n")
        return record

    def load_all_records(self) -> list[FailureInvestigationRecord]:
        if not self.ledger_path.exists():
            return []
        records: list[FailureInvestigationRecord] = []
        with self.ledger_path.open("r", encoding="utf-8") as f:
            for line_num, raw in enumerate(f, start=1):
                line = raw.strip()
                if not line:
                    continue
                try:
                    records.append(FailureInvestigationRecord.model_validate_json(line))
                except Exception as exc:
                    raise ValueError(
                        f"SOP-18: Corrupt failure record at {self.ledger_path}:{line_num}: {exc}"
                    ) from exc
        return records


def summarize_failures_by_category(
    records: list[FailureInvestigationRecord],
) -> dict[str, int]:
    """Count failures across all 9 exact SOP categories."""
    counts: dict[str, int] = {cat.value: 0 for cat in FailureCategory}
    for rec in records:
        counts[rec.category.value] += 1
    return counts
