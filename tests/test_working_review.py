import unittest
from datetime import date, timedelta
from types import SimpleNamespace as NS

from titan.common.identity import listing_id
from titan.features.market_metrics import DailyOhlcvBar
from titan.pipeline.decision_input import transactions, venue_reference
from titan.pipeline.window_review import reviewed_window
from titan.pipeline.working_review import effective_cases
from titan.schemas.research import DealEvidence
from titan.schemas.sop_v3_models import SecurityIdentifier


class WorkingDataTests(unittest.TestCase):
    def setUp(self):
        self.date = "2026-12-18"
        self.a = DealEvidence(type="Bulk", trade_date=self.date, client="A", side="BUY",
                              quantity_shares=100, price_inr="12.40", value_inr="1240.00")
        self.values = dict(volume_shares=200, low_inr=10, high_inr=14, close_inr=12)
        self.v = dict(event="e", kind="Deal", session=self.date, listing="one", state="pending", late=False)
        self.s = dict(self.v, event="s", kind="Technical signal", state="assessed")
        self.key = ("NSE", "UNIT", "EQ", "INE637H01024")
        self.sec = SecurityIdentifier(exchange="NSE", ticker="UNIT", series="EQ",
                                      isin=self.key[3], issuer_name="Unit test")
        day = date.fromisoformat(self.date)
        dates = [day - timedelta(days=i) for i in range(32) if (day - timedelta(days=i)).weekday() < 5][:21]
        self.days = list(map(str, dates))
        self.span = (dates[-1], day)
        self.bars = [(self.key, DailyOhlcvBar(session_date=d, open=10, high=11, low=8 if n==0 else 9,
                      close=8 if n==0 else 10, volume=100, deliverable_qty=10), 10)
                     for n, d in enumerate(self.days)]

    def test_post_action_does_not_give_long_window(self):
        row, flags, key = reviewed_window(self.sec, self.days, self.bars, coverage=self.span,
                                          actions=[self.span[0] - timedelta(days=10)])
        self.assertEqual(flags, ["breakdown_20d"])
        self.assertIsNotNone(key.event_id)
        self.assertEqual(row.rvol20, 1)
        self.assertIsNone(row.breakdown_50d)
        self.assertIsNone(row.ma50)

    def test_reject_uncertain_action_or_missing_coverage(self):
        for dates, coverage in [([self.span[0]], self.span), (None, self.span), ([], None)]:
            with self.assertRaises(ValueError):
                reviewed_window(self.sec, self.days, self.bars, coverage=coverage, actions=dates)

    def test_wrong_series_or_date_or_discontinuity(self):
        for pos in [0, 1, 2]:
            bars = self.bars.copy()
            val = list(bars[1])
            val[pos] = [("NSE", "UNIT", "BE", self.key[3]), self.bars[0][1], 4][pos]
            bars[1] = tuple(val)
            with self.assertRaises(ValueError):
                reviewed_window(self.sec, self.days, bars, coverage=self.span, actions=[])

    def test_same_issuer_different_listing(self):
        cases = effective_cases([dict(self.v, listing="two"), self.s])
        self.assertEqual(sorted(x['route'] for x in cases), ["Event", "Momentum"])
        self.assertFalse(any(x['context_event_ids'] for x in cases))

    def test_real_hybrid_and_late_lineage(self):
        cases = effective_cases([self.v, dict(self.s, late=True)])
        self.assertEqual(sum(x["late"] for x in cases), 2)
        self.assertEqual(sum(x["route"] == "Hybrid" for x in cases), 1)

    def test_no_routine_promotion(self):
        self.assertEqual(len(effective_cases([self.s, dict(self.v, state="routine")])), 1)

    def test_no_duplicate_or_wrong_date(self):
        for second in [self.s, dict(self.s, event="new"), dict(self.v, session="2026-12-17")]:
            with self.assertRaises(ValueError):
                effective_cases([self.s, second])

    def test_reports_never_totalled_together(self):
        q = transactions([("a", self.a), ("b", self.a.model_copy(update={"type": "Block"}))],
                         self.values, self.date)
        self.assertEqual(q["totals_by_side"], {})
        self.assertTrue(all(r["totals_by_side"]["BUY"]["volume_pct"] is None for r in q["reports"]))

    def test_matching_reference(self):
        q = transactions([("a", self.a)], self.values, self.date)
        self.assertEqual(q["totals_by_side"]["BUY"]["volume_pct"], 50)

    def test_unusable_references(self):
        for values, d in [(self.values, "2026-12-17"), ({}, self.date),
                          (dict(self.values, volume_shares=50), self.date),
                          (dict(self.values, high_inr=12), self.date)]:
            q = transactions([("a", self.a)], values, d)
            self.assertIsNone(q["totals_by_side"]["BUY"]["volume_pct"])

    def test_no_silent_double_counts(self):
        with self.assertRaises(ValueError):
            transactions([("a", self.a), ("a", self.a)], self.values, self.date)

    def test_cash_venue_isolation(self):
        code = "539889"
        row = NS(session_date=self.date, scrip_code=code, series="A", isin=self.key[3],
                 validation=NS(is_valid=True), bar=self.bars[0][1])
        sec = dict(exchange="BSE", scrip_code=code, series="A", isin=self.key[3],
                   listing_id=listing_id("BSE", code, "A"), identity_state="Verified")
        staged = NS(bse_equity_rows=[row])
        self.assertEqual(venue_reference(staged, sec, {}, "BSE", self.date)["volume_shares"], 100)
        self.assertEqual(venue_reference(staged, sec, {}, "NSE", self.date), {})
        self.assertEqual(venue_reference(staged, sec, dict(listing_id="wrong"), "BSE", self.date), {})
        staged.bse_equity_rows.append(row)
        self.assertEqual(venue_reference(staged, sec, {}, "BSE", self.date), {})
