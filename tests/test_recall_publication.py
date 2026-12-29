"""Synthetic SOP V3 Section 4 outcome checks. No live prices or decisions."""
from types import SimpleNamespace
from unittest import TestCase

from titan.features.market_metrics import DailyOhlcvBar
from titan.outcomes.recall import MarketMoverEntry, evaluate_missed_mover_recall
from titan.pipeline.weekly import generate_weekly_strategy_review
from titan.schemas.sop_v3_models import CohortType, DecisionBucket, Direction

DAY = "2026-01-08"
PRE_OPEN = DAY + "T09:14:57+05:30"
SECURITY = "INE000A01011"


def entry(*, gain=True, day=DAY, exchange="NSE", later=False):
    return MarketMoverEntry(issuer_name="Example", exchange=exchange, ticker="ONE", isin=SECURITY,
                            series="EQ" if exchange == "NSE" else "A", prev_close=100, rvol20=3,
                            signal_bar=DailyOhlcvBar(session_date=day, open=100, high=110, low=90,
                                                     close=108 if gain else 92, volume=1200),
                            post_cutoff_information=later, post_cutoff_event_note="Late news" if later else "")


def decision(name="Example", *, bucket=DecisionBucket.HEADLINE, direction=Direction.BULLISH,
             cohort=CohortType.PRE_OPEN_ISSUED):
    return SimpleNamespace(decision_id=name, security=SimpleNamespace(isin=SECURITY), bucket=bucket,
                           direction=direction, cohort=cohort)


def run(rows, *, issued=PRE_OPEN, entries=None, pending=None):
    return evaluate_missed_mover_recall(session_date=DAY, market_entries=entries or [entry()],
                                        assessed_decisions=rows, pending_items=pending,
                                        list_issued_at_ist=issued, require_verified_issuance=True)


class RecallPublication(TestCase):
    def test_pending_developing_and_unissued_do_not_get_recall_credit(self):
        rep = run([decision("draft", cohort=CohortType.FROZEN_UNISSUED),
                   decision("dev", bucket=DecisionBucket.DEVELOPING_RESTRICTION)], pending=[decision("pending")])
        self.assertEqual(rep.frozen_unissued_count, 1)
        self.assertEqual(rep.top20_gainers[0].other_record_ids, ["dev", "pending"])
        self.assertEqual(rep.top20_gainers_recall.expanded_hits, 0)
        self.assertEqual(len(rep.missed_top20_gainers), 1)

    def test_wrong_direction_is_a_forecast_failure_not_an_omission(self):
        rep = run([decision("wrong", direction=Direction.BEARISH)])
        self.assertEqual(rep.top20_gainers[0].wrong_direction_ids, ["wrong"])
        self.assertFalse(rep.missed_top20_gainers)
        self.assertEqual(rep.top20_gainers_recall.expanded_recall_pct, 0)
        self.assertEqual(rep.secondary_rvol20_ge_3_positive.expanded_hits, 0)
        self.assertEqual(rep.secondary_abs_move_ge_5pct_positive.expanded_hits, 0)

    def test_flagged_only_uses_matching_direction(self):
        rep = run([decision("flag", bucket=DecisionBucket.FLAGGED, direction=Direction.BEARISH)],
                  entries=[entry(gain=False)])
        self.assertEqual(rep.top20_losers_recall.expanded_hits, 1)
        self.assertEqual(rep.top20_losers_recall.headline_hits, 0)
        self.assertEqual(rep.top20_losers[0].matched_decision_ids, ["flag"])
        uncertain = run([decision("uncertain", bucket=DecisionBucket.FLAGGED, direction=Direction.UNCERTAIN)])
        self.assertEqual(uncertain.top20_gainers[0].uncertain_direction_ids, ["uncertain"])
        self.assertEqual(uncertain.top20_gainers_recall.expanded_hits, 0)
        self.assertFalse(uncertain.missed_top20_gainers)

    def test_issuance_required_for_performance_but_not_the_independent_leaderboard(self):
        for stamp in [None, DAY + "T08:30:00", DAY + "T09:15:00+05:30", DAY + "T04:00:00Z"]:
            rep = run([decision()], issued=stamp)
            self.assertFalse(rep.recall_available)
            self.assertEqual(rep.eligible_unique_issuers, 1)
            self.assertEqual(len(rep.top20_gainers), 1)
            self.assertEqual(rep.top20_gainers_recall.denominator, 1)
            self.assertIsNone(rep.top20_gainers_recall.expanded_recall_pct)
            self.assertIsNone(rep.top20_gainers_recall.headline_recall_pct)
            self.assertIsNone(rep.top20_gainers_recall.headline_hits)
            self.assertIsNone(rep.top20_gainers_recall.expanded_hits)
            self.assertIsNone(rep.top20_gainers[0].captured_headline)
            self.assertFalse(rep.missed_top20_gainers)
        available = run([decision()])
        self.assertTrue(available.recall_available)
        self.assertEqual(available.top20_gainers_recall.headline_recall_pct, 100)

    def test_other_session_excluded_late_information_preserved_both_venue_orders(self):
        rows = [entry(), entry(later=True, exchange="BSE")]
        for candidates in [rows, rows[::-1]]:
            rep = run([], entries=candidates)
            self.assertEqual(rep.eligible_unique_issuers, 1)
            self.assertEqual(rep.top20_gainers[0].exchange, "NSE")
            self.assertTrue(rep.top20_gainers[0].post_cutoff_information)
            self.assertEqual(rep.top20_gainers[0].post_cutoff_event_note, "Late news")
        excluded = run([], entries=[entry(day="2026-01-07")])
        self.assertFalse(excluded.top20_gainers)
        self.assertIsNone(excluded.top20_gainers_recall.headline_recall_pct)

    def test_weekly_does_not_pool_held_or_repeated_reports(self):
        eligible = run([decision()])
        for observations in [[run([], issued=None)], [eligible, eligible], [eligible]]:
            weekly = generate_weekly_strategy_review(
                review_run_id="synthetic", review_date_saturday="2026-01-10",
                week_start_date="2026-01-05", week_end_date="2026-01-09", all_session_dates=[DAY],
                all_observations=[], all_baselines=None, all_recall_reports=observations,
                all_failures=[], all_freeze_records=[])
            expected = 1 if observations == [eligible] else None
            self.assertEqual(weekly.weekly_summary.top20_gainers_headline_hits, expected)
            self.assertEqual(weekly.cumulative_summary.top20_gainers_opportunities, expected)
