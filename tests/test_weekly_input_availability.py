import pytest

from titan.pipeline.weekly import generate_weekly_strategy_review


@pytest.mark.parametrize("baseline_verified", [True, False])
@pytest.mark.parametrize("recall_verified", [True, False])
def test_weekly_distinguishes_unavailable_input_from_verified_empty(baseline_verified, recall_verified):
    report = generate_weekly_strategy_review(
        review_run_id="WEEK-2026-12-05",
        review_date_saturday="2026-12-05",
        week_start_date="2026-11-30",
        week_end_date="2026-12-04",
        all_session_dates=[],
        all_observations=[],
        all_baselines=[] if baseline_verified else None,
        all_recall_reports=[] if recall_verified else None,
        all_failures=[],
        all_freeze_records=[],
    )

    for summary in (report.weekly_summary, report.cumulative_summary):
        assert summary.baseline_scored_count == (0 if baseline_verified else None)
        assert summary.top20_gainers_opportunities == (0 if recall_verified else None)
        assert summary.top20_losers_opportunities == (0 if recall_verified else None)
    assert report.governance_floors.cumulative_top20_opportunities == (0 if recall_verified else None)
    assert not report.governance_floors.formal_rule_review_floor_met
    assert len(report.unavailable_inputs) == int(not baseline_verified) + int(not recall_verified)
    answers = {q.question_id: q.answer_summary for q in report.six_weekly_questions}
    assert ("unavailable" in answers["Q1"]) is not baseline_verified
    assert ("unavailable" in answers["Q3"]) is not recall_verified
    assert ("0/0" in answers["Q3"]) is recall_verified
    assert ("unavailable" in answers["Q6"]) is not recall_verified
