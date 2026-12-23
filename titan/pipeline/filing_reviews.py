"""Read reviewer-supplied {"reviews": [...]} from the processed Drive folder.

Each entry records a completed reading of the named original BSE attachment.
The qualitative reviewer owns this input; collection jobs never write it. An
absent entry leaves the filing in pre-triage. See tests/test_filing_reviews.py
for a worked example. NEWSID, exchange scrip, ISIN, attachment and review time
are matched against the current filing and the run cutoff.
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime
from pathlib import Path
from typing import Annotated

from pydantic import StrictBool, AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, field_validator

from titan.common.calendar_gate import IST
from titan.schemas.sop_v3_models import ConfidenceLevel, Direction, MaterialityLevel, SurpriseStatus

logger = logging.getLogger(__name__)
REVIEW_FILENAME = "sop_v3_bse_filing_reviews.json"
Text = Annotated[str, Field(min_length=1)]


class BseFilingReview(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, frozen=True)

    news_id: Text
    scrip_code: str = Field(pattern=r"^\d{6}$")
    isin: str = Field(pattern=r"^INE[A-Z0-9]{9}$")
    attachment: str = Field(pattern=r"^[\w.-]+\.[\w]+$")
    reviewed_at: AwareDatetime
    # Archive-only imports opt into a non-forecast record. Extra fields are
    # forbidden by older readers, so they cannot accidentally score this input.
    research_only: StrictBool = False
    document_locator: Text
    verified_facts: Text
    economic_flow_mechanism: Text
    strongest_opposing_case: Text
    unresolved_evidence: Text
    direction: Direction
    confidence: ConfidenceLevel
    confidence_reason: Text
    materiality_level: MaterialityLevel
    materiality_denominator: Text
    surprise_status: SurpriseStatus
    ranking_tradeoff_and_displacement: Text

    def assessment_fields(self) -> dict:
        fields = self.model_dump(include={
            "verified_facts", "economic_flow_mechanism", "strongest_opposing_case", "unresolved_evidence",
            "confidence", "confidence_reason", "materiality_level", "materiality_denominator", "surprise_status",
            "ranking_tradeoff_and_displacement",
        })
        fields["verified_facts"] = (
            f"[BSE {self.news_id}, {self.attachment}, {self.document_locator}, "
            f"reviewed {self.reviewed_at.isoformat()}] {self.verified_facts}"
        )
        return fields

    @field_validator("document_locator")
    @classmethod
    def require_source_location(cls, value: str) -> str:
        if not re.search(r"\b(?:p{1,2}\.?\s*\d|(?:pages?|para(?:graph)?|section|note|table|annex(?:ure)?|schedule|item)\s+[\w.-]+)", value, re.I):
            raise ValueError("Identify the page, paragraph, section, table or equivalent within the filing")
        return value

    @field_validator("verified_facts", "economic_flow_mechanism", "strongest_opposing_case",
                     "confidence_reason", "ranking_tradeoff_and_displacement")
    @classmethod
    def require_review_text(cls, value: str) -> str:
        if value.casefold() in {"n/a", "unknown", "pending", "tbd", "see attachment", "see attached", "-"}:
            raise ValueError("Supply the filing-specific review finding")
        return value

    @field_validator("reviewed_at", mode="before")
    @classmethod
    def require_iso_timestamp(cls, value: object) -> datetime:
        if not isinstance(value, str):
            raise ValueError("Use an ISO timestamp with an explicit timezone")
        return datetime.fromisoformat(value)


def load_bse_filing_reviews(processed_dir: Path) -> dict[str, BseFilingReview]:
    try:
        payload = json.loads((processed_dir / REVIEW_FILENAME).read_text(encoding="utf-8-sig"))
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        logger.warning("Cannot read BSE filing reviews: %s", exc)
        return {}
    if not isinstance(payload, dict) or not isinstance(payload.get("reviews"), list):
        logger.warning("Expected an object containing a BSE filing reviews list")
        return {}
    reviews: dict[str, BseFilingReview] = {}
    invalid = set()
    for row in payload["reviews"]:
        if not isinstance(row, dict) or not isinstance(row.get("news_id"), str):
            continue
        key = row["news_id"].strip()
        try:
            review = BseFilingReview.model_validate(row)
        except ValidationError:
            invalid.add(key)
            continue
        if key in reviews and review != reviews[key]:
            invalid.add(key)
        reviews[key] = review
    for key in invalid:
        reviews.pop(key, None)
    return reviews


def eligible_review(
    reviews: dict[str, BseFilingReview], *, news_id: str, scrip_code: str, isin: str,
    attachment: str, public_time: str, cutoff: str | datetime | None,
) -> BseFilingReview | None:
    review = reviews.get(news_id)
    if review is None or (review.scrip_code, review.isin, review.attachment) != (scrip_code, isin, attachment):
        return None
    try:
        if not public_time or not re.search(r"[T ]\d\d:\d\d", public_time):
            return None
        public = datetime.fromisoformat(public_time)
        if public.tzinfo is None:
            public = public.replace(tzinfo=IST)  # BSE's own timestamp is local exchange time.
        end = datetime.fromisoformat(cutoff) if isinstance(cutoff, str) else cutoff
        if end is not None and end.tzinfo is not None and public <= review.reviewed_at <= end:
            return review
    except (ValueError, TypeError):
        pass
    return None
