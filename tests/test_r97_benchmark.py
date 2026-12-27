"""Synthetic benchmark cases. No collection or forecast."""
from types import SimpleNamespace as N
from unittest import TestCase
from titan.pipeline.staged_loader import StagedSessionData
from titan.pipeline.weekly import PreCutoffBaselineCandidate as Candidate, build_same_cutoff_rvol20_baseline


DAY = "2024-04-02"


def case(i, amt=None, ret=1.0, rv=3.0):
    return Candidate(exchange="NSE", ticker=f"TEST{99-i}", issuer_name="Sample",
                     series="EQ", isin=f"INE000A01{i:03}", rvol20=rv, prior_return_pct=ret,
                     reported_turnover_paise=amt)


def compare(*c, created="2024-04-02T08:00:00+05:30"):
    return build_same_cutoff_rvol20_baseline(session_date=DAY,cutoff_time_ist=DAY+"T08:30:00+05:30",
                                            created_at_ist=created,candidates=list(c))


def from_staging(exchange, amount, duplicate=False, session=DAY, lookup="EQ"):
    nse = exchange=="NSE"
    isin="INE000A01001"
    bar = N(session_date=DAY,close=102,volume=90)
    row = N(symbol="TEST",scrip_code="123456",series="EQ" if nse else "A",isin=isin,
            session_date=session,bar=bar,turnover_lacs=amount,turnover_value=amount,
            validation=N(is_valid=True))
    if session is None:
        del row.session_date
    e=N(issuer_name="Example",ticker=row.symbol if nse else row.scrip_code,series=row.series,
        isin=isin,exchange=exchange,signal_bar=bar,prev_close=100,rvol20=3.)
    rows=[row]*(1+int(duplicate))
    universe=N(get_exchange_record=lambda *a:N(security=N(ticker="TEST",series=lookup)))
    bundle=N(universe=universe,nse_equity_rows=rows if nse else [],bse_equity_rows=[] if nse else rows,
             build_market_mover_entries=lambda:[e])
    return StagedSessionData.build_baseline_candidates(bundle)[0].reported_turnover_paise


class Benchmark(TestCase):
    def test_positive_return_cannot_break_tie(self):
        x=compare(case(1,400,1),case(2,200,10))
        self.assertEqual(x.top5_positive[0].isin,case(1).isin)

    def test_negative_return_cannot_break_tie(self):
        x=compare(case(1,100,-10),case(2,400,-1))
        self.assertEqual(x.top5_negative[0].isin,case(2).isin)

    def test_identifier_after_equal_turnover(self):
        one,two=case(1,500),case(2,500)
        self.assertEqual(compare(two,one).top5_positive[0].isin,one.isin)
        self.assertEqual(compare(one,two),compare(two,one))

    def test_missing_turnover_blocks_only_affected_side(self):
        x=compare(case(1),case(2,200),case(3,ret=-1))
        self.assertFalse(x.top5_positive)
        self.assertEqual(len(x.top5_negative),1)
        self.assertEqual(x.turnover_tie_holds,{"Positive":[case(1).isin,case(2).isin]})

    def test_tie_for_fifth_no_substitute(self):
        x=compare(*(case(i,rv=10-i) for i in range(4)),case(5),case(6),case(7,rv=1))
        self.assertIn("Positive",x.turnover_tie_holds)
        self.assertFalse(x.top5_positive)

    def test_tie_below_budget_no_effect(self):
        x=compare(*(case(i,rv=10-i) for i in range(5)),case(5),case(6))
        self.assertFalse(x.turnover_tie_holds)
        self.assertEqual(len(x.top5_positive),5)

    def test_different_volumes_no_turnover_required(self):
        x=compare(case(1,rv=4),case(2,rv=5))
        self.assertEqual(x.top5_positive[0].isin,case(2).isin)

    def test_units(self):
        self.assertEqual(from_staging("NSE",1.2345),12_345_000)
        self.assertEqual(from_staging("BSE",123450.00),12_345_000)

    def test_no_computed_proxy(self):
        self.assertIsNone(from_staging("NSE",None))
        self.assertIsNone(from_staging("BSE",None))

    def test_no_invalid_turnover(self):
        for x in [float("inf"),float("nan"),0,-1,True]:
            self.assertIsNone(from_staging("BSE",x))

    def test_series_mismatch(self):
        self.assertIsNone(from_staging("NSE",10,lookup="BE"))

    def test_wrong_session_and_duplicate(self):
        self.assertIsNone(from_staging("NSE",10,session="2024-04-01"))
        self.assertIsNone(from_staging("BSE",100,duplicate=True))

    def test_no_unstamped_turnover(self):
        for exchange in ["NSE", "BSE"]:
            self.assertIsNone(from_staging(exchange, 10, session=None))

    def test_late_benchmark_rejected(self):
        with self.assertRaises(ValueError):
            compare(case(1),created="2024-04-02T09:35:00+05:30")
