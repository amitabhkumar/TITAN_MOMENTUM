"""Synthetic prior-close checks, no network or production files."""
from types import SimpleNamespace as Obj
import unittest

from titan.pipeline.price_basis import bind, prior, response


class TestPrior(unittest.TestCase):
    def setUp(self):
        self.stage = Obj()
        self.bar = Obj(session_date="2025-06-13", close=105., volume=190)
        self.data = Obj(symbol="TEST", series="EQ", bar=self.bar, prev_close=2000.)
        self.source = dict(exchange="NSE", ticker="TEST", series="EQ", isin="INE123A01011",
                           signal_session=self.bar.session_date, adjustment_verified=True,
                           prior_sessions=1, previous_close=100., close=105., volume=190)

    def load(self, **details):
        row = Obj(**{**self.source, **details})
        bind(self.stage, Obj(signal_session=self.bar.session_date, listings=[row]))
        return row

    def test_uses_adjusted_close(self):
        self.load()
        self.assertEqual(response(self.stage, "NSE", self.data, self.source["isin"]), 5.)
        self.assertEqual(self.data.prev_close, 2000.)
        self.assertEqual(self.stage.price_reference_holds, [])

    def test_listing_reference_never_becomes_a_prior_close(self):
        self.load(prior_sessions=0, previous_close=2000.)
        self.assertIsNone(prior(self.stage, "NSE", self.data))
        self.assertIsNone(self.stage.price_reference_holds[0]["return_pct"])
        self.assertEqual(self.stage.price_reference_holds[0]["volume"], 190)

    def test_held_basis(self):
        for override in (dict(adjustment_verified=False), dict(previous_close=0),
                         dict(previous_close=None), dict(previous_close=float("inf")),
                         dict(signal_session="2025-06-12")):
            self.load(**override)
            self.assertIsNone(prior(self.stage, "NSE", self.data))
            self.assertEqual(len(self.stage.price_reference_holds), 1)

    def test_never_borrow(self):
        self.load()
        self.assertIsNone(prior(self.stage, "NSE", self.data, "INE123A01029"))
        self.assertIsNone(prior(self.stage, "BSE", Obj(scrip_code="TEST", series="EQ", bar=self.bar)))
        for field, value in (("volume", 191), ("close", 105.1), ("series", "BE")):
            self.load(**{field: value})
            self.assertIsNone(prior(self.stage, "NSE", self.data))

    def test_ambiguous_or_empty(self):
        r = self.load()
        for listings in ([r, r], []):
            bind(self.stage, Obj(signal_session=self.bar.session_date, listings=listings))
            self.assertIsNone(prior(self.stage, "NSE", self.data))

    def test_bse(self):
        self.load(exchange="BSE", ticker="550001", series="A")
        row = Obj(scrip_code="550001", series="A", bar=self.bar, prev_close=0.)
        self.assertEqual(prior(self.stage, "BSE", row, self.source["isin"]), 100.)
        self.load(exchange="BSE", ticker="550001", series="A", prior_sessions=0)
        self.assertIsNone(prior(self.stage, "BSE", row))

    def test_before_discovery(self):
        self.assertEqual(prior(self.stage, "NSE", self.data), 2000.)

    def test_first_session_does_not_reenter_lists_or_baselines(self):
        from pathlib import Path
        from titan.pipeline.staged_loader import StagedSessionData
        from titan.pipeline.digest_exporter import _build_market_movers
        from titan.pipeline.discovery import _resolve_security_and_return
        self.stage = StagedSessionData(self.bar.session_date, Path("."))
        self.data.validation = Obj(is_valid=True)
        self.data.turnover_lacs = 123.
        self.data.delivery_pct = 100.
        self.stage.nse_equity_rows = [self.data]
        self.stage.momentum_holds = set()
        self.load(prior_sessions=0)
        movers, symbols = _build_market_movers(self.stage)
        self.assertFalse(symbols)
        for key in ("top_losers", "top_gainers", "high_delivery_movers", "high_turnover_movers"):
            self.assertFalse(movers[key])
        self.assertEqual(len(movers["price_reference_holds"]), 1)
        self.assertFalse(self.stage.build_baseline_candidates())
        self.assertIsNone(_resolve_security_and_return(self.stage, symbol="TEST")[1])
        self.assertEqual(self.stage.build_market_context().breadth_summary, "Unavailable")
