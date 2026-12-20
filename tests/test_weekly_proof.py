"""SOP-17/19. Archive comparisons survive even when a score is not supported."""
from types import SimpleNamespace
import unittest

from titan.features.market_metrics import DailyOhlcvBar
from titan.outcomes.recall import MarketMoverEntry, evaluate_missed_mover_recall
from titan.pipeline.weekly import (
    generate_weekly_strategy_review, recall_scoreable, build_same_cutoff_rvol20_baseline,
    PreCutoffBaselineCandidate,
)
from titan.schemas.sop_v3_models import CohortType, DecisionBucket, Direction

DAY = "2026-12-18"


def sample(publication=True, reference=True, direction=Direction.BULLISH, cards=True):
    mover = MarketMoverEntry(issuer_name="Example", exchange="NSE", ticker="TEST", series="EQ",
        isin="INE701A01010", prev_close=100, signal_bar=DailyOhlcvBar(session_date=DAY,
        open=101, high=110, low=99, close=108, volume=55000))
    decision = SimpleNamespace(decision_id="D1", security=mover, bucket=DecisionBucket.HEADLINE,
        direction=direction, cohort=CohortType.PRE_OPEN_ISSUED)
    return evaluate_missed_mover_recall(session_date=DAY, market_entries=[mover],
        publication_verified=publication, mover_reference_verified=reference,
        assessed_decisions=[decision] if cards else [])


def review(reports, baselines=None):
    return generate_weekly_strategy_review(review_run_id="W-20261219", review_date_saturday="2026-12-19",
        week_start_date="2026-12-14", week_end_date=DAY, all_session_dates=[DAY],
        all_observations=[], all_baselines=baselines, all_recall_reports=reports,
        all_failures=[], all_freeze_records=[])


class TestWeeklyProof(unittest.TestCase):
    def test_historical_rates_without_proof_do_not_become_performance(self):
        for first, second in [(None, None), (None, True), (True, None), (False, True), (True, False)]:
            row = sample()
            row.publication_verified = first
            row.mover_reference_verified = second
            report = review([row])
            for s in (report.weekly_summary, report.cumulative_summary):
                self.assertIsNone(s.top20_gainers_opportunities)
                self.assertIsNone(s.top20_losers_headline_hits)
                self.assertEqual(s.recorded_gainer_rows, 1)
                self.assertEqual(s.excluded_recall_sessions, [DAY])
            self.assertIsNone(report.governance_floors.cumulative_top20_opportunities)
            self.assertIn("N/A", report.six_weekly_questions[2].answer_summary)
            self.assertEqual(row.top20_gainers_recall.headline_hits, 1)

    def test_missing_proof_or_empty_decision_set_withholds_scores(self):
        for row in (sample(reference=None), sample(publication=False), sample(cards=False)):
            self.assertFalse(recall_scoreable(row))
            self.assertIsNone(row.top20_gainers_recall.headline_recall_pct)
            self.assertFalse(row.missed_top20_gainers)

    def test_rank_price_and_totals_are_checked(self):
        for field, value in (("rank", 2), ("prev_close", 0), ("close_price", 105), ("isin", "")):
            row = sample()
            setattr(row.top20_gainers[0], field, value)
            self.assertFalse(recall_scoreable(row))
        row = sample()
        row.top20_gainers_recall.denominator = 20
        self.assertFalse(recall_scoreable(row))

    def test_directional_captures_and_real_zero_remain_measurable(self):
        for direction, hits in ((Direction.BULLISH, 1), (Direction.BEARISH, 0)):
            row = sample(direction=direction)
            self.assertTrue(recall_scoreable(row))
            result = review([row])
            self.assertEqual(result.weekly_summary.top20_gainers_expanded_hits, hits)
            self.assertEqual(result.governance_floors.cumulative_top20_opportunities, 1)
            self.assertFalse(row.missed_top20_gainers)

    def test_duplicate_date_cannot_multiply_evidence(self):
        result = review([sample(), sample()])
        self.assertIsNone(result.governance_floors.cumulative_top20_opportunities)
        self.assertEqual(result.weekly_summary.recorded_gainer_rows, 2)

    def test_no_baseline_measurements_or_failures_no_inference(self):
        b = build_same_cutoff_rvol20_baseline(session_date=DAY,
            created_at_ist=DAY+"T08:22:00+05:30", cutoff_time_ist=DAY+"T08:30:00+05:30",
            candidates=[PreCutoffBaselineCandidate(issuer_name="Example", ticker="TEST",
                series="EQ", exchange="NSE", isin="INE701A01010", prior_return_pct=2, rvol20=3)])
        for bases in (None, [], [b]):
            result = review(None, bases)
            self.assertIsNone(result.weekly_summary.baseline_scored_count)
            self.assertIsNone(result.weekly_summary.edge_vs_baseline_hit_rate_pp)
            self.assertNotIn("source/coverage gap", result.six_weekly_questions[3].answer_summary)
            self.assertNotIn("None", result.six_weekly_questions[0].answer_summary)
