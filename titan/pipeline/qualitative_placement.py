"""Validate a reviewer's proposed shortlists. Never infer rank or publication time.

This is a pure in-memory adapter for a trusted reviewer. The scope hash detects
a change of inputs. It does not authenticate the reviewer or establish that
the qualitative judgments are sound. No reader-supplied data is loaded here.
"""
from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

from pydantic import BaseModel, ConfigDict, Field, StrictInt, field_validator

from titan.pipeline.queue_integrity import canonical_hash
from titan.schemas.sop_v3_models import AccessLabel, AssessedDecision, CohortType, DecisionBucket

if TYPE_CHECKING:
    from titan.pipeline.discovery import DiscoveryTriageResult


class _Finding(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    decision_id: str = Field(min_length=1)
    event_id: str = Field(min_length=1)
    bucket: DecisionBucket
    rank: StrictInt | None = Field(default=None, ge=1, le=5)
    remaining_opportunity: str
    invalidation: str
    tradeoff_and_displacement: str

    @field_validator("remaining_opportunity", "invalidation", "tradeoff_and_displacement")
    @classmethod
    def _substantive(cls, text):
        if text.casefold() in {"", "tbd", "n/a", "none", "pending", "-", "unknown", "see filing"}:
            raise ValueError("Explain the comparison for this specific case")
        return text


def review_scope(triage: DiscoveryTriageResult) -> dict:
    """Pin every card, including warned/held items, and the competing pending work."""
    if (triage.comparison_applied or triage.headline_decisions or triage.flagged_decisions
            or triage.rejected_thesis_items or not triage.run_id or not triage.cutoff):
        raise ValueError("Expected the original unplaced triage with run and cutoff")
    if triage.cutoff.utcoffset() is None:
        raise ValueError("The review cutoff must include the time zone")
    cards = triage.developing_restriction_items
    keys = {(c.decision_id, c.event_id) for c in cards}
    eligible = triage.comparison_candidates
    if (len(keys) != len(cards) or not eligible <= keys
            or len(eligible) != triage.accounting.candidate_signals_separate
            or len(cards) != triage.accounting.assessed_items
            or len(triage.pending_items) != triage.accounting.pending_items
            or len(triage.routine_items) != triage.accounting.routine_items):
        raise ValueError("Unbalanced qualitative review inventory")
    for card in cards:
        if card.cohort != CohortType.FROZEN_UNISSUED or card.bucket != DecisionBucket.DEVELOPING_RESTRICTION:
            raise ValueError("Expected unissued cards in the register")
        if (card.decision_id, card.event_id) in eligible and (
                card.access_status.label != AccessLabel.NO_KNOWN_CONSTRAINT or card.inherited_open_warnings):
            raise ValueError("Review access and open warnings before placement")
    technical = triage.momentum_scan
    serial = dict(run=triage.run_id, session=triage.session_date, cutoff=triage.cutoff.isoformat(),
                  momentum_sha256=canonical_hash(technical.model_dump(mode="json")) if technical else None,
                  candidates=sorted(eligible), cards=[c.model_dump(mode="json") for c in cards],
                  pending=[p.model_dump(mode="json") for p in triage.pending_items],
                  routine=[r.model_dump(mode="json") for r in triage.routine_items])
    return dict(serial, scope_sha256=canonical_hash(serial))


def apply_comparison(triage: DiscoveryTriageResult, *, scope_sha256: str, findings: list[dict]):
    """Apply an explicit disposition to each eligible pair, preserving the original.

    Ranks belong to the reviewer. A recorded comparison can keep every candidate
    in the register. No selection here constitutes a delivered forecast.
    """
    if scope_sha256 != review_scope(triage)["scope_sha256"]:
        raise ValueError("Review refers to another evidence set")
    if not isinstance(findings, list):
        raise ValueError("Expected a list of review findings")
    rows = [_Finding.model_validate(row) for row in findings]
    by_pair = {(r.decision_id, r.event_id): r for r in rows}
    if len(by_pair) != len(rows) or by_pair.keys() != triage.comparison_candidates:
        raise ValueError("Require one finding for each eligible decision and event")
    placements = {DecisionBucket.HEADLINE: {}, DecisionBucket.FLAGGED: {}}
    register = []
    for card in triage.developing_restriction_items:
        finding = by_pair.get((card.decision_id, card.event_id))
        if finding is None:
            register.append(card)
            continue
        reason = (
            f"{finding.tradeoff_and_displacement} Remaining opportunity: {finding.remaining_opportunity} "
            f"Invalidation: {finding.invalidation} Original review: {card.ranking_tradeoff_and_displacement}"
        )
        reviewed = AssessedDecision.model_validate({
            **card.model_dump(), "bucket": finding.bucket,
            "ranking_tradeoff_and_displacement": reason, "cohort": CohortType.FROZEN_UNISSUED,
        })
        if finding.bucket == DecisionBucket.DEVELOPING_RESTRICTION and finding.rank is None:
            register.append(reviewed)
            continue
        group = placements.get(finding.bucket)
        if group is None or finding.rank is None or finding.rank in group:
            raise ValueError("Unsupported disposition or missing/duplicate rank")
        group[finding.rank] = reviewed

    def ordered(group):
        if set(group) != set(range(1, len(group) + 1)):
            raise ValueError("Ranks must start at one with no gaps")
        return [group[i] for i in sorted(group)]

    return replace(triage, comparison_applied=True, headline_decisions=ordered(placements[DecisionBucket.HEADLINE]),
                   flagged_decisions=ordered(placements[DecisionBucket.FLAGGED]),
                   developing_restriction_items=register)
