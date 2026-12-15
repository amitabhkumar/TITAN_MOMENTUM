from __future__ import annotations

import re
from enum import Enum
from typing import Literal
from pydantic import BaseModel, Field, field_validator, model_validator
from titan.schemas.research import DealEvidence, InheritedRejection, Provenance, ScanWindow
from titan.schemas.momentum import MomentumScan

SOP_VERSION_LOCK: Literal["V3.0_Rev1"] = "V3.0_Rev1"
UNREVIEWED_CALL_EXACT_STRING = "scheduled time passed; commentary unreviewed"
ARTIFACT_NAME_PATTERN = re.compile(
    r"^TITAN_V3\.0_\d{4}-\d{2}-\d{2}_[A-Z0-9_]+_[A-Za-z0-9-]+$"
)


class RunMode(str, Enum):
    EVENING_DISCOVERY = "EVENING_DISCOVERY"
    MORNING_SCAN = "MORNING_SCAN"
    POST_MARKET_REVIEW = "POST_MARKET_REVIEW"
    WEEKLY_REVIEW = "WEEKLY_REVIEW"
    SPECIAL_SESSION = "SPECIAL_SESSION"
    MANUAL_AUDIT = "MANUAL_AUDIT"


class RouteStatus(str, Enum):
    DONE = "Done"
    PARTIAL = "Partial"
    UNAVAILABLE = "Unavailable"


class Workstream(str, Enum):
    MARKET_DATA = "MarketData"
    COMPANY_EVIDENCE = "CompanyEvidence"
    SECTOR_STRUCTURAL = "SectorStructural"


class ReportCompleteness(str, Enum):
    COMPLETE = "COMPLETE"
    PRELIMINARY = "PRELIMINARY"


class SetupType(str, Enum):
    EVENT = "Event"
    MOMENTUM = "Momentum"
    HYBRID = "Hybrid"


class Direction(str, Enum):
    BULLISH = "Bullish"
    BEARISH = "Bearish"
    UNCERTAIN = "Uncertain"


class ConfidenceLevel(str, Enum):
    HIGH = "High"
    MEDIUM = "Medium"
    LOW = "Low"


class MaterialityLevel(str, Enum):
    HIGH = "High"
    MEDIUM = "Medium"
    LOW = "Low"
    UNVERIFIED = "Unverified"


class SurpriseStatus(str, Enum):
    CONFIRMED = "Confirmed"
    PLAUSIBLE = "Plausible"
    UNKNOWN = "Unknown"


class DecisionBucket(str, Enum):
    HEADLINE = "Headline"
    FLAGGED = "Flagged"
    DEVELOPING_RESTRICTION = "DevelopingRestriction"
    REJECTED_THESIS = "RejectedThesis"


class AccessLabel(str, Enum):
    NO_KNOWN_CONSTRAINT = "No known special constraint"
    CONSTRAINED = "Constrained"
    UNAVAILABLE = "Unavailable"
    UNKNOWN = "Unknown"


class CohortType(str, Enum):
    PRE_OPEN_ISSUED = "PreOpenIssued"
    FROZEN_UNISSUED = "FrozenUnissued"
    LATE = "Late"


class PriceQuality(str, Enum):
    FINAL = "Final"
    PROVISIONAL = "Provisional"
    MISSING = "Missing"


class EveningThesisStatus(str, Enum):
    STRONGER = "Stronger"
    UNCHANGED = "Unchanged"
    WEAKER = "Weaker"
    CONTRADICTED = "Contradicted"


class EveningActionStatus(str, Enum):
    ACTIVE = "Active"
    WATCH = "Watch"
    CANCEL = "Cancel"


class MorningAdditionClass(str, Enum):
    GENUINELY_NEW = "GenuinelyNew"
    EARLIER_PUBLIC_DETECTED_LATE = "EarlierPublicDetectedLate"
    CONTINUATION = "Continuation"


class JsonFreezeState(str, Enum):
    VERIFIED = "Verified"
    UNVERIFIED = "Unverified"


class PdfDeliveryState(str, Enum):
    PENDING = "Pending"
    SAVED = "Saved"
    LINKED = "Linked"
    FAILED = "Failed"


class FailureCategory(str, Enum):
    SOURCE_COVERAGE_GAP = "source/coverage gap"
    EVIDENCE_DETECTED_LATE = "evidence detected late"
    COLLECTED_ANALYSIS_UNFINISHED = "collected but analysis unfinished"
    RANKING_SLOT_LOSS = "ranking/slot loss"
    RULE_WRONGLY_APPLIED = "rule wrongly applied"
    DATA_CALC_REPORTING_ERROR = "data/calculation/reporting error"
    INFORMATION_RELEASED_LATER = "information released later"
    ACCESS_UNAVAILABLE = "access unavailable"
    UNRESOLVED = "unresolved"


class CalendarGateStatus(BaseModel):
    session_date: str
    is_trading_day: bool
    is_special_session: bool = False
    special_session_trigger_verified: bool = False
    exchange_calendar_checked: bool
    start_time_ist: str
    cutoff_time_ist: str
    completion_time_ist: str | None = None
    notes: str = ""

    @model_validator(mode="after")
    def validate_special_session_gate(self) -> "CalendarGateStatus":
        if not self.exchange_calendar_checked:
            raise ValueError("SOP-02: Exchange calendar must be checked every run.")
        if self.is_special_session and not self.special_session_trigger_verified:
            raise ValueError(
                "SOP-02: Special session requires a separate verified trigger or manual run."
            )
        return self


class SourceWatermark(BaseModel):
    source_name: str
    last_successful_coverage: str
    attempted_at: str
    status: RouteStatus
    overlap_minutes: int = Field(ge=0)
    deduplicated_items: int = Field(default=0, ge=0)


class RouteCoverage(BaseModel):
    route_id: int = Field(ge=1, le=9)
    workstream: Workstream
    route_name: str
    status: RouteStatus
    source: str
    window: str
    scope: str


class SecurityIdentifier(BaseModel):
    issuer_name: str
    exchange: Literal["NSE", "BSE"]
    ticker: str
    series: str | None
    isin: str | None
    segment: Literal["Mainboard", "SME", "RecentListing", "BSEOnly", "Restricted"] | None = None
    listing_id: str | None = None
    scrip_code: str | None = None
    identity_state: Literal["Verified", "Unresolved", "Conflict", "Partial"] = "Verified"
    identity_gap: str | None = None
    identity_source: str | None = None

    @model_validator(mode="after")
    def check_resolution(self):
        if self.identity_state in ("Unresolved", "Conflict"):
            if not self.identity_gap or any((self.isin, self.series, self.segment)):
                raise ValueError("Unresolved security must retain the gap and null listing details")
        return self


class UniqueItemAccounting(BaseModel):
    raw_items: int = Field(ge=0)
    unique_items: int = Field(ge=0)
    routine_items: int = Field(ge=0)
    assessed_items: int = Field(ge=0)
    pending_items: int = Field(ge=0)
    candidate_signals_separate: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_reconciliation(self) -> "UniqueItemAccounting":
        expected = self.routine_items + self.assessed_items + self.pending_items
        if self.raw_items < self.unique_items:
            raise ValueError("More unique events than raw observations")
        if self.unique_items != expected:
            raise ValueError(
                f"SOP-06: unique_items ({self.unique_items}) != routine + assessed + pending ({expected})."
            )
        return self


class RoutineItem(BaseModel):
    source: str = "BSE_ANNOUNCEMENTS"
    item_id: str
    event_id: str = ""
    provenance: Provenance | None = None
    lineage_id: str
    security: SecurityIdentifier
    headline: str
    specific_routine_reason: str
    source_record_id: str = ""
    attachment: str = ""

    @field_validator("specific_routine_reason")
    @classmethod
    def require_specific_reason(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("SOP-07: Routine item requires a specific reason.")
        return v.strip()


class PendingItem(BaseModel):
    pending_id: str
    provenance: Provenance | None = None
    deal: DealEvidence | None = None
    review_evidence: dict = Field(default_factory=dict)
    # The old ID is used solely to verify historical PDF text.
    legacy_reference: str | None = Field(default=None, validation_alias="decision_id", exclude=True)
    event_id: str
    security: SecurityIdentifier
    event_summary: str
    public_time: str
    source: str
    source_record_id: str = ""
    attachment: str = ""
    lineage_id: str = ""
    research_priority: Literal["Priority", "Standard"] = "Standard"
    exact_unanswered_question: str
    why_it_matters: str
    next_checkpoint: str
    is_consequential: bool = True
    direction: Literal["Pending"] = "Pending"


class PeerReturnWindow(BaseModel):
    peer_ticker: str
    status: Literal["Available", "Missing"]
    ret_1d_pct: float | None = None
    ret_3d_pct: float | None = None
    ret_5d_pct: float | None = None
    ret_20d_pct: float | None = None


class MarketAndSectorContext(BaseModel):
    nifty50_ret_1d_pct: float | None = None
    midcap_index_name: str
    midcap_ret_1d_pct: float | None = None
    smallcap_index_name: str
    smallcap_ret_1d_pct: float | None = None
    breadth_summary: str
    volatility_summary: str
    sector_name: str
    sector_ret_1d_pct: float | None = None
    sector_ret_3d_pct: float | None = None
    sector_ret_5d_pct: float | None = None
    sector_ret_20d_pct: float | None = None
    peers: list[PeerReturnWindow] = Field(min_length=1, max_length=3)
    company_vs_sector_explanation: str


class ScheduledEventStatus(BaseModel):
    event_type: str
    scheduled_time_ist: str
    status: Literal["Upcoming", "Reviewed", "UnreviewedPassed"]
    commentary_summary: str = ""

    @model_validator(mode="after")
    def enforce_unreviewed_phrase(self) -> "ScheduledEventStatus":
        if self.status == "UnreviewedPassed":
            self.commentary_summary = UNREVIEWED_CALL_EXACT_STRING
        return self


class ExtensionReview(BaseModel):
    prior_rise_pct: float | None = None
    requires_extension_review: bool = False
    extension_assessment: str = ""

    @model_validator(mode="after")
    def enforce_five_percent_review(self) -> "ExtensionReview":
        if self.prior_rise_pct is not None and self.prior_rise_pct >= 5.0:
            self.requires_extension_review = True
            if not self.extension_assessment.strip():
                raise ValueError(
                    "SOP-08: Prior rise >= 5% requires an explicit extension_assessment (never auto-reject)."
                )
        return self


class AccessStatus(BaseModel):
    label: AccessLabel
    checks_complete: bool = False
    permission_claim: bool = False

    @model_validator(mode="after")
    def enforce_permission(self):
        if not self.checks_complete and self.label == AccessLabel.NO_KNOWN_CONSTRAINT:
            self.label = AccessLabel.UNKNOWN
        if self.label in (AccessLabel.UNKNOWN, AccessLabel.UNAVAILABLE):
            self.permission_claim = False
        if self.label == AccessLabel.UNKNOWN:
            self.checks_complete = False
            if any(t in self.notes.lower() for t in ('no known special constraint', 'permitted', 'unrestricted')):
                self.notes = 'Cash permissions unverified.'
        return self
    exchange_notice_ref: str = ""
    effective_date: str = ""
    price_band: str = ""
    instrument_scope: str = ""
    asm_gsm_esm_stage: str = ""
    tft_gross_delivery: bool = False
    fno_ban_only: bool = False
    circuit_locked: bool = False
    notes: str = ""


class ResearchCandidate(BaseModel):
    candidate_id: str
    security: SecurityIdentifier
    event_ids: list[str] = Field(min_length=1)
    context_event_ids: list[str] = Field(default_factory=list)
    route: SetupType
    what_changed: str
    access_status: AccessStatus
    prior_rise_pct: float | None
    requires_extension_review: bool
    open_questions: list[str]
    warnings: list[str]
    sector_status: Literal["Partial", "Missing"]
    peer_status: Literal["Missing"] = "Missing"


class AssessedDecision(BaseModel):
    decided_at: str | None = None
    invalidated_premise: str = ""
    rejection_evidence_ids: list[str] = Field(default_factory=list)
    decision_id: str
    event_id: str
    lineage_id: str
    security: SecurityIdentifier
    bucket: DecisionBucket
    setup_type: SetupType
    direction: Direction
    verified_facts: str
    public_timing: str
    economic_flow_mechanism: str
    prior_price_response: str
    strongest_opposing_case: str
    unresolved_evidence: str
    materiality_level: MaterialityLevel
    materiality_denominator: str
    surprise_status: SurpriseStatus
    market_sector_context: MarketAndSectorContext
    scheduled_event: ScheduledEventStatus | None = None
    extension_review: ExtensionReview
    access_status: AccessStatus
    confidence: ConfidenceLevel
    confidence_reason: str
    ranking_tradeoff_and_displacement: str
    rejection_reason: str = ""
    inherited_open_warnings: list[str] = Field(default_factory=list)
    cohort: CohortType = CohortType.FROZEN_UNISSUED
    anchor_price_q: float | None = None

    @model_validator(mode="after")
    def validate_minimum_assessment(self) -> "AssessedDecision":
        for field_name in (
            "verified_facts",
            "economic_flow_mechanism",
            "strongest_opposing_case",
            "confidence_reason",
            "ranking_tradeoff_and_displacement",
        ):
            val = getattr(self, field_name)
            if not val or not val.strip():
                raise ValueError(f"SOP-08/09: '{field_name}' cannot be empty.")

        if self.bucket in (DecisionBucket.HEADLINE, DecisionBucket.FLAGGED):
            if self.access_status.label == AccessLabel.UNAVAILABLE:
                raise ValueError("Unavailable cash equity cannot be ranked")
            if self.access_status.label == AccessLabel.UNKNOWN:
                warning = "Access Unknown. Cash trading permission is unverified."
                if warning not in self.inherited_open_warnings:
                    self.inherited_open_warnings.append(warning)
        if self.bucket == DecisionBucket.HEADLINE and self.direction == Direction.UNCERTAIN:
            raise ValueError("SOP-12: Headline bucket requires Bullish or Bearish direction.")

        if self.bucket == DecisionBucket.REJECTED_THESIS and not self.rejection_reason.strip():
            raise ValueError("SOP-12: RejectedThesis bucket requires explicit rejection_reason.")

        if self.cohort == CohortType.LATE and (self.anchor_price_q is None or self.anchor_price_q <= 0):
            raise ValueError("SOP-16: Late cohort requires verified anchor_price_q > 0 at/after issuance.")

        return self


class EveningParentStatus(BaseModel):
    parent_run_id: str
    decision_id: str | None = None
    pending_id: str | None = None
    current_event_id: str | None = None
    review_state: Literal["Awaiting review", "Reviewed"] = "Reviewed"
    event_id: str
    ticker: str
    thesis_status: EveningThesisStatus | None = None
    action_status: EveningActionStatus | None = None
    inherited_open_warnings: list[str] = Field(default_factory=list)
    addition_classification: MorningAdditionClass | None = None

    @model_validator(mode="after")
    def validate_cancel_rule(self) -> "EveningParentStatus":
        if bool(self.decision_id) == bool(self.pending_id):
            raise ValueError("Reference exactly one parent decision or pending item")
        if self.review_state == "Reviewed" and not (self.thesis_status and self.action_status):
            raise ValueError("A reviewed status needs explicit thesis and action")
        if self.review_state != "Reviewed" and (self.thesis_status or self.action_status):
            raise ValueError("An unreviewed item cannot have a qualitative status")
        if (
            self.action_status == EveningActionStatus.CANCEL
            and self.thesis_status != EveningThesisStatus.CONTRADICTED
        ):
            raise ValueError(
                "SOP-13: Action 'Cancel' requires substantive contradiction (thesis_status='Contradicted')."
            )
        return self


class FreezeRecord(BaseModel):
    artifact_basename: str
    json_state: JsonFreezeState
    durably_frozen: bool
    json_file_id: str = ""
    json_sha256: str = ""
    issued_at_ist: str = ""
    verified_at_ist: str = ""
    pdf_state: PdfDeliveryState = PdfDeliveryState.PENDING
    pdf_file_id: str = ""
    pdf_md5: str = ""
    pdf_link: str = ""
    pdf_failure_reason: str = ""
    pdf_recovered_at_ist: str = ""
    carry_forward_record_id: str = ""

    @model_validator(mode="after")
    def validate_freeze_and_pdf(self) -> "FreezeRecord":
        if not ARTIFACT_NAME_PATTERN.match(self.artifact_basename):
            raise ValueError(
                f"SOP-14: Invalid artifact name '{self.artifact_basename}'. Expected TITAN_V3.0_YYYY-MM-DD_MODE_RUNID."
            )
        if self.json_state == JsonFreezeState.UNVERIFIED and self.durably_frozen:
            raise ValueError("SOP-14: Unverified JSON readback must set durably_frozen=False (NOT DURABLY FROZEN).")
        if self.pdf_state == PdfDeliveryState.LINKED and not self.pdf_link.strip():
            raise ValueError("SOP-15: Linked PDF state requires a verified clickable pdf_link.")
        if self.pdf_state == PdfDeliveryState.FAILED and not self.pdf_failure_reason.strip():
            raise ValueError("SOP-15: Failed PDF state requires pdf_failure_reason.")
        return self


class TitanRunReport(BaseModel):
    sop_version: Literal["V3.0_Rev1"] = SOP_VERSION_LOCK
    legacy_versions_preserved: list[str] = Field(
        default_factory=lambda: ["V1.3", "V1.4", "V2.0", "V2.1", "V2.2", "V2.3"]
    )
    run_id: str
    mode: RunMode
    calendar_gate: CalendarGateStatus
    watermarks: list[SourceWatermark]
    routes_coverage: list[RouteCoverage] = Field(min_length=9, max_length=9)
    completeness: ReportCompleteness
    accounting: UniqueItemAccounting
    scan_window: ScanWindow | None = None
    prior_rejected_theses: list[InheritedRejection] = Field(default_factory=list)
    candidates: list[ResearchCandidate] = Field(default_factory=list)
    momentum_scan: MomentumScan | None = None
    routine_items: list[RoutineItem] = Field(default_factory=list)
    pending_items: list[PendingItem] = Field(default_factory=list)
    headline_decisions: list[AssessedDecision] = Field(default_factory=list, max_length=5)
    flagged_decisions: list[AssessedDecision] = Field(default_factory=list, max_length=5)
    developing_restriction_items: list[AssessedDecision] = Field(default_factory=list)
    rejected_thesis_items: list[AssessedDecision] = Field(default_factory=list)
    evening_parent_statuses: list[EveningParentStatus] = Field(default_factory=list)
    freeze_record: FreezeRecord

    @model_validator(mode="after")
    def validate_run_invariants(self) -> "TitanRunReport":
        # SOP-01: Never relabel historical versions as V3.0
        for ver in self.legacy_versions_preserved:
            if ver.startswith("V3.0"):
                raise ValueError("SOP-01: Legacy versions list cannot contain V3.0.")

        # SOP-04: All 9 routes must have distinct IDs 1..9
        route_ids = {r.route_id for r in self.routes_coverage}
        if route_ids != set(range(1, 10)):
            raise ValueError("SOP-04: routes_coverage must cover all 9 discovery routes (IDs 1..9).")

        any_route_incomplete = any(r.status != RouteStatus.DONE for r in self.routes_coverage)
        any_consequential_pending = any(p.is_consequential for p in self.pending_items)
        if self.completeness == ReportCompleteness.COMPLETE and (
            any_route_incomplete or any_consequential_pending or (self.scan_window and self.scan_window.gap)
        ):
            raise ValueError(
                "SOP-04: COMPLETE status forbidden when any route is Partial/Unavailable or consequential pending exists."
            )

        # SOP-12: Unique (decision_id, event_id) across all rendered cards
        all_cards = (
            self.headline_decisions
            + self.flagged_decisions
            + self.developing_restriction_items
            + self.rejected_thesis_items
        )
        seen_pairs: set[tuple[str, str]] = set()
        for card in all_cards:
            pair = (card.decision_id, card.event_id)
            if pair in seen_pairs:
                raise ValueError(f"SOP-12: Duplicate (decision_id, event_id) pair {pair}.")
            seen_pairs.add(pair)

        return self
