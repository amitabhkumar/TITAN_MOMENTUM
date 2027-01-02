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


def _proposal(card, rank=None):
    return dict(decision_id=card.decision_id, event_id=card.event_id,
                bucket="Flagged" if rank else "DevelopingRestriction", rank=rank,
                remaining_opportunity="Renewal could preserve revenue despite pressure on margins.",
                invalidation="Customer terminates the service agreement.",
                tradeoff_and_displacement=(
                    f"{card.security.ticker}: terms confirmed, weaker economics than incremental wins."
                    if rank else "Replacement revenue comparison too uncertain for the available slots."
                ))


def test_assessed_overflow_keeps_the_same_top_five(tmp_path):
    # Explicit comparison replaces the previous implicit first-five allocation.
    def reviewed(n):
        report = exercise(tmp_path, count=n, mode=False, access=True)
        ranks = {"SYNTH3": 1, "SYNTH2": 2, "SYNTH0": 3, "SYNTH4": 4, "SYNTH1": 5}
        rows = [_proposal(card, ranks.get(card.security.ticker)) for card in report.developing_restriction_items]
        return report.apply_comparison(scope_sha256=report.review_scope()["scope_sha256"], findings=rows)

    five = reviewed(5)
    more = reviewed(9)
    assert [c.security.ticker for c in five.flagged_decisions] == ["SYNTH3", "SYNTH2", "SYNTH0", "SYNTH4", "SYNTH1"]
    assert all(c.cohort == CohortType.FROZEN_UNISSUED for c in more.flagged_decisions)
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


def test_eligible_candidates_never_auto_fill_or_infer_publication(tmp_path, monkeypatch):
    from titan.pipeline import discovery
    original = discovery._resolve_security_and_return

    def priced(*args, **kwargs):
        sec, _, sector = original(*args, **kwargs)
        return sec, 9.0 if sec.ticker == "SYNTH10" else -1.0, sector

    monkeypatch.setattr(discovery, "_resolve_security_and_return", priced)
    monkeypatch.setattr(__name__ + ".REVIEW", dict(REVIEW, direction="Bullish"))
    report = exercise(tmp_path, count=11, mode=False, access=True)
    scope = report.review_scope()
    assert len(scope["candidates"]) == report.accounting.candidate_signals_separate == 11
    assert not report.headline_decisions and not report.flagged_decisions
    cards = report.developing_restriction_items
    assert all(c.cohort == CohortType.FROZEN_UNISSUED for c in cards)
    assert cards[-1].extension_review.requires_extension_review and "+9.00%" in cards[-1].prior_price_response
    rows = [_proposal(card) for card in cards]
    rows[1].update(bucket="Headline", rank=1)
    compared = report.apply_comparison(scope_sha256=scope["scope_sha256"], findings=rows)
    assert [c.event_id for c in compared.headline_decisions] == [cards[1].event_id]
    assert compared.headline_decisions[0].cohort == CohortType.FROZEN_UNISSUED
    assert len(compared.developing_restriction_items) == 10
    assert len(report.developing_restriction_items) == 11
    with pytest.raises(ValueError):
        compared.apply_comparison(scope_sha256=scope["scope_sha256"], findings=rows)


def test_explicit_no_placement_is_accepted_with_reasons(tmp_path):
    report = exercise(tmp_path, count=2, mode=False, access=True)
    result = report.apply_comparison(scope_sha256=report.review_scope()["scope_sha256"],
                                     findings=[_proposal(c) for c in report.developing_restriction_items])
    assert not result.flagged_decisions and not result.headline_decisions
    assert len(result.developing_restriction_items) == 2
    assert all("Replacement revenue" in card.ranking_tradeoff_and_displacement
               for card in result.developing_restriction_items)


@pytest.mark.parametrize("mutation", [
    "unknown", "missing", "repeat", "score", "blank", "warning", "stale",
    "duplicate_rank", "ranking_gap", "over_cap", "uncertain_headline", "cohort",
])
def test_invalid_qualitative_placement_cannot_promote(tmp_path, mutation):
    report = exercise(tmp_path, count=2, mode=False, access=True)
    pin = report.review_scope()["scope_sha256"]
    rows = [_proposal(card, i + 1) for i, card in enumerate(report.developing_restriction_items)]
    if mutation == "unknown":
        rows[0]["event_id"] = "other-event"
    if mutation == "missing":
        rows.pop()
    if mutation == "repeat":
        rows.append(rows[0])
    if mutation == "score":
        rows[0]["score"] = 9
    if mutation == "blank":
        rows[0]["invalidation"] = "pending"
    if mutation == "warning":
        report.developing_restriction_items[0].inherited_open_warnings.append("Revised contract risk.")
    if mutation == "stale":
        report.run_id = "OTHER"
    if mutation == "duplicate_rank":
        rows[1]["rank"] = 1
    if mutation == "ranking_gap":
        rows[1]["rank"] = 3
    if mutation == "over_cap":
        rows[1]["rank"] = 6
    if mutation == "uncertain_headline":
        rows[0]["bucket"] = "Headline"
    if mutation == "cohort":
        rows[0]["cohort"] = "PreOpenIssued"
    with pytest.raises(ValueError):
        report.apply_comparison(scope_sha256=pin, findings=rows)
    assert not report.flagged_decisions and not report.headline_decisions


def test_research_only_card_is_preserved_but_not_placeable(tmp_path):
    report = exercise(tmp_path, count=1, mode=True, access=True)
    assert not report.review_scope()["candidates"]
    with pytest.raises(ValueError):
        report.apply_comparison(scope_sha256=report.review_scope()["scope_sha256"],
                                findings=[_proposal(report.developing_restriction_items[0], 1)])


def test_prior_warnings_reach_reviewer_without_silent_clearance(tmp_path, monkeypatch):
    warning = "Prior contract amendment remains to be reconciled."
    monkeypatch.setattr("titan.pipeline.question_scope.warnings", lambda ledger, sec: [warning])
    report = exercise(tmp_path, mode=False, access=True)
    scope = report.review_scope()
    assert not scope["candidates"] and scope["cards"][0]["inherited_open_warnings"] == [warning]
    with pytest.raises(ValueError):
        report.apply_comparison(scope_sha256=scope["scope_sha256"],
                                findings=[_proposal(report.developing_restriction_items[0], 1)])
