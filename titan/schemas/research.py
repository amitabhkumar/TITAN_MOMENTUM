"""Research-time facts. No placement, conviction, or forecast is inferred here."""
import re
from typing import Annotated, Literal
from pydantic import AwareDatetime, BaseModel, Field, model_validator


class Provenance(BaseModel):
    source_identity: str
    version_id: str
    supersedes_version_id: str | None = None
    occurrence_at: AwareDatetime | None = None
    earliest_public_at: AwareDatetime | None = None
    detected_at: AwareDatetime
    retrieved_at: AwareDatetime | None = None
    available_at: AwareDatetime | None = None
    observed_at: AwareDatetime | None = None
    reviewed_at: AwareDatetime | None = None
    source_url: str | None = None
    read_level: Literal["Original read", "Report read", "Headline only", "Unavailable"]
    source_sha256: str | None = None
    locator: str | None = None

    @model_validator(mode="after")
    def chronological(self):
        if self.retrieved_at and self.available_at and self.available_at < self.retrieved_at:
            raise ValueError("Availability precedes completed retrieval")
        return self


class MetricIssue(BaseModel):
    fields: list[str] = Field(min_length=1)
    status: Literal["Missing", "Provisional", "Quarantined", "N/A"]
    reason: str = Field(min_length=1)


class ScanWindow(BaseModel):
    scheduled_cutoff: AwareDatetime
    evidence_cutoff: AwareDatetime
    observed_coverage_end: AwareDatetime | None
    prepared_at: AwareDatetime
    gap: str | None
    coverage_basis: str
    parent_run_id: str | None = None
    parent_sha256: str | None = None


class DealEvidence(BaseModel):
    type: Literal["Bulk", "Block"]
    trade_date: str
    client: str
    counterparty: str | None = None
    side: Literal["BUY", "SELL"]
    quantity_shares: int = Field(gt=0)
    price_inr: str
    value_inr: str
    value_basis: Literal["Derived"] = "Derived"

Identifier = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/@+~-]*$")]


class DecisionRef(BaseModel):
    ledger_id: Identifier
    decision_id: Identifier


def check_rejection(reason, premise, evidence):
    if not premise.strip() or not reason.strip() or not evidence or any(not ref.strip() for ref in evidence):
        raise ValueError("Rejection requires a specific premise, reason and disconfirming evidence")
    if len(evidence) != len(set(evidence)):
        raise ValueError("Duplicate rejection evidence")
    if re.search(r"\b(slots?|capacity|overflow|displaced by higher.ranked|list full)\b", reason, re.I):
        raise ValueError("List capacity is not a rejection reason")


class Rejection(BaseModel):
    reason_code: Literal["Wrong issuer", "Contradicted premise", "Unsupported premise", "Uncorrectable false premise"]
    premise: str
    why_invalid_or_unsupported: str
    evidence_ids: list[Identifier]

    @model_validator(mode="after")
    def sourced(self):
        check_rejection(self.why_invalid_or_unsupported, self.premise, self.evidence_ids)
        return self


class InheritedRejection(BaseModel):
    parent: DecisionRef
    event_ids: list[Identifier] = Field(min_length=1)
    rejection: Rejection

    @model_validator(mode="after")
    def unique(self):
        if len(self.event_ids) != len(set(self.event_ids)):
            raise ValueError("Duplicate rejected event")
        return self
