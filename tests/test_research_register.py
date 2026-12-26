from datetime import datetime

import pytest
from pydantic import ValidationError

from tests.test_filing_reviews import REVIEW
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.filing_reviews import BseFilingReview, load_bse_filing_reviews, REVIEW_FILENAME
from titan.pipeline.staged_loader import StagedSessionData
from titan.schemas.sop_v3_models import SecurityIdentifier, CohortType, DecisionBucket

CUTOFF = datetime.fromisoformat("2026-12-08T08:30:00+05:30")


def exercise(tmp_path, *, count=1, mode=True, routine=False, attach=True, read=True, late=False, access=False, nse=True):
    staged = StagedSessionData("2026-12-08", tmp_path)
    reviews = {}
    for j in range(count):
        code = str(500001+j)
        isin = f"INE{j:09d}"
        key = f"example-{j}"
        name = f"review-{j}.pdf" if attach else ""
        sec = SecurityIdentifier(issuer_name=f"Example {j}", exchange="BSE", ticker=code,
                                 series="A", isin=isin, segment="BSEOnly")
        if access and nse:
            sec = SecurityIdentifier(issuer_name=f"Example {j}", exchange="NSE",
                                     ticker=f"SYNTH{j}", series="EQ", isin=isin)
        staged.bse_announcement_listings[code] = sec
        if access:
            from titan.schemas.sop_v3_models import AccessStatus, AccessLabel
            staged.access_by_symbol_series[(sec.ticker, sec.series)] = AccessStatus(
                label=AccessLabel.NO_KNOWN_CONSTRAINT, effective_date="2026-12-08")
        staged.bse_announcements.append(dict(
            SCRIP_CD=code, NEWSID=key, ATTACHMENTNAME=name, NEWS_DT="2026-12-08T08:00:00",
            HEADLINE="Closure of Trading Window" if routine else "Contract update",
        ))
        if read:
            item = dict(REVIEW, news_id=key, isin=isin, scrip_code=code, attachment=name,
                        research_only=mode)
            if late:
                item["reviewed_at"] = "2026-12-08T08:31:00+05:30"
            reviews[key] = BseFilingReview.model_validate(item)
    return run_discovery_triage(staged, session_date="2026-12-08", run_id="TEST",
                                reviews=reviews, cutoff=CUTOFF, include_momentum=False)


def test_research_does_not_fill_slots_or_create_rejections(tmp_path):
    result = exercise(tmp_path, count=14)
    assert not (result.flagged_decisions or result.headline_decisions or result.rejected_thesis_items)
    assert result.accounting.candidate_signals_separate == 0
    assert result.accounting.assessed_items == len(result.developing_restriction_items) == 14
    for card in result.developing_restriction_items:
        assert card.cohort == CohortType.FROZEN_UNISSUED
        assert card.bucket == DecisionBucket.DEVELOPING_RESTRICTION


def test_review_alone_never_clears_unknown_access(tmp_path):
    held = exercise(tmp_path, count=5, mode=False)
    assert not held.flagged_decisions and not held.headline_decisions
    assert len(held.developing_restriction_items) == 5
    assert all(c.cohort == CohortType.FROZEN_UNISSUED for c in held.developing_restriction_items)


def test_bse_only_rejects_collision_with_nse_access_map(tmp_path):
    held = exercise(tmp_path, count=5, mode=False, access=True, nse=False)
    assert not held.flagged_decisions and not held.headline_decisions
    assert len(held.developing_restriction_items) == 5


def test_assessed_overflow_keeps_the_same_top_five(tmp_path):
    five = exercise(tmp_path, count=5, mode=False, access=True)
    more = exercise(tmp_path, count=9, mode=False, access=True)
    assert len(five.flagged_decisions) == 5
    assert five.flagged_decisions == more.flagged_decisions
    assert not more.rejected_thesis_items
    assert len(more.developing_restriction_items) == 4
    assert all(c.cohort == CohortType.FROZEN_UNISSUED
               for c in more.developing_restriction_items)


@pytest.mark.parametrize("value", ["false", "True", None, 0, 1])
def test_untyped_publication_flag_is_invalid(value):
    with pytest.raises(ValidationError):
        BseFilingReview.model_validate(dict(REVIEW, research_only=value))


@pytest.mark.parametrize("read,late", [(False, False), (True, True)])
def test_attachment_cannot_be_closed_from_procedural_metadata(tmp_path, read, late):
    result = exercise(tmp_path, routine=True, read=read, late=late)
    assert not result.routine_items
    item, = result.pending_items
    assert item.is_consequential and "another event" in item.exact_unanswered_question


def test_text_only_procedural_notice_stays_routine(tmp_path):
    result = exercise(tmp_path, routine=True, read=False, attach=False)
    assert len(result.routine_items) == 1


def test_read_body_beats_procedural_label(tmp_path):
    result = exercise(tmp_path, routine=True)
    assert not result.routine_items and not result.pending_items
    assert len(result.developing_restriction_items) == 1


def test_conflicting_permissions_make_the_record_ineligible(tmp_path):
    import json
    (tmp_path / REVIEW_FILENAME).write_text(json.dumps(
        {"reviews": [REVIEW, dict(REVIEW, research_only=True)]}
    ))
    assert not load_bse_filing_reviews(tmp_path)
