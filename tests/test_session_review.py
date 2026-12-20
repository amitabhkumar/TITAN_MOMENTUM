import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

from titan.ingest.filing_bodies import review_order
from titan.pipeline.research_inputs import bse_trade_security
from titan.pipeline.staged_loader import StagedSessionData, _index_bse_announcements
from titan.pipeline.technical_review import review_signal
from titan.pipeline.transaction_review import reconcile_flows


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.t = "2026-12-18T20:00:00+05:30"
        self.s = dict(issuer_name="Test", isin="INE883N01014", signal_session="2026-12-18",
                      adjustment_verified=True, prior_sessions=30, previous_close=100, open=108,
                      low=101, high=109, close=106, volume=200, mean_volume=100, ma20=98,
                      prior_high_20d=105, prior_low_20d=90, prior_sessions_used=20, rvol20=2,
                      returns={"1": 6, "3": 7, "5": 4, "20": 1}, prior_rise_pct=2,
                      delivery_shares=50, delivery_pct=25, mean_delivery=25,
                      delivery_vs_20d_mean_ratio=2, prior_high_50d=None, prior_low_50d=None,
                      breakout_20d=True, breakdown_20d=False, breakout_50d=None,
                      breakdown_50d=None, ma50_cross=None, volume_20d_high=True,
                      prior_max_volume_20d=150)
        self.v = {"1": 1, "3": 2, "5": 3, "20": 1}
        self.peers = {"INE637H01024": {"1": 2, "3": 1, "5": 1}}
        self.a = dict(event="a", venue="BSE", trade_date="2026-12-18", symbol="539889",
                      series="A", isin="INE883N01014", category="Bulk", side="BUY", client="Same",
                      quantity=10, price_inr="10.10", within_range=True, session_volume=40,
                      volume_key=("BSE", "2026-12-18", "539889", "A", "INE883N01014"))

    def review(self, **changes):
        return review_signal(dict(self.s, **changes), self.t, "Sector", self.v, self.v, self.peers)

    def test_signal_keeps_opposition_and_missing_optional(self):
        r = self.review()
        self.assertIn("opening gap", r["countercase"])
        self.assertTrue(r["extension_review"])
        self.assertEqual(r["comparisons"]["1"]["above_peer_median_pp"], 4)
        self.assertIsNone(r["comparisons"]["20"]["median_peer"])
        self.assertEqual(r["direction"], "Uncertain")

    def test_bad_ranges_denominators_and_action(self):
        for change in (dict(low=110), dict(prior_high_20d=110), dict(mean_volume=2),
                       dict(adjustment_verified=False), dict(delivery_shares=250), dict(prior_sessions=19),
                       dict(prior_high_50d=120), dict(ma50_cross="up"), dict(volume_20d_high=False)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.review(**change)

    def test_invalid_dates(self):
        for self.t in ("2026-12-18T19:10:00+00:00", "2026-12-18T15:30:00"):
            with self.assertRaises(ValueError):
                self.review()

    def test_self_peer_or_missing_short(self):
        for self.peers in ({}, {self.s["isin"]: self.v}, {"X": {"1": 1, "3": 3}}):
            with self.assertRaises(ValueError):
                self.review()

    def test_no_delivery_without_basis(self):
        r = self.review(delivery_shares=None, delivery_pct=None, delivery_vs_20d_mean_ratio=None)
        self.assertIn("No comparable delivery", r["participation"])

    def test_volume_is_exchange_local(self):
        for change in (dict(venue="NSE"), dict(series="B"), dict(symbol="other"), dict(own=1, quantity=0),
                       dict(trade_date="2026-12-17"), dict(price_inr="NaN"), dict(isin="other")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                reconcile_flows([dict(self.a, **change)])

    def test_reports_do_not_add(self):
        x, y = reconcile_flows([self.a, dict(self.a, event="b", category="Block")])
        self.assertEqual(x["other_report_matches"], ["b"])
        self.assertEqual(y["disclosed_buy"], 10)
        self.assertIsNone(x["session_volume_pct"])
        self.assertIsNone(y["session_volume_pct"])

    def test_scope_and_volume(self):
        for change in (dict(category="Block"), dict(within_range=False), dict(quantity=60)):
            self.assertIsNone(reconcile_flows([dict(self.a, **change)])[0]["session_volume_pct"])

    def test_counterparty_offset_and_value(self):
        a, b = reconcile_flows([self.a, dict(self.a, event="b", side="SELL")])
        self.assertEqual(a["disclosed_net"], 0)
        self.assertEqual(b["session_volume_pct"], "25.00000000")
        self.assertEqual(a["value_inr"], "101.00")

    def test_duplicate_or_inconsistent_volume(self):
        for row in (self.a, dict(self.a, event="b", session_volume=41)):
            with self.assertRaises(ValueError):
                reconcile_flows([self.a, row])

    def test_dual_issuer_venue(self):
        d = StagedSessionData(session_date="2026-12-18", staging_dir=Path("."))
        for venue, ticker, series in [("NSE", "TEST", "EQ"), ("BSE", "539889", "A")]:
            d.universe.register_listing(issuer_name="Test", exchange=venue, ticker=ticker,
                                        series=series, isin=self.s["isin"],
                                        has_nse_listing=True, has_bse_listing=True)
        d.bse_deals = [SimpleNamespace(symbol="539889")]
        _index_bse_announcements(d, None)
        self.assertEqual(d.bse_announcement_listings["539889"].exchange, "NSE")
        s = bse_trade_security(d, "539889", "Test")
        self.assertEqual((s.exchange, s.ticker, s.series, s.isin), ("BSE", "539889", "A", self.s["isin"]))
        for entry in ({}, {"539889": None}, d.bse_announcement_listings):
            d.bse_trade_listings = entry
            self.assertNotEqual(bse_trade_security(d, "539889", "Test").identity_state, "Verified")

    def test_retrieval_order_before_recency(self):
        one = ("a", {"HEADLINE": "Financial results"}, "BSE", datetime.fromisoformat(self.t))
        two = ("b", {"HEADLINE": "Letter attached"}, "NSE", one[3].replace(hour=21))
        self.assertLess(review_order(one), review_order(two))
