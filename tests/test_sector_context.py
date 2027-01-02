"""Saved-data independent, synthetic checks of issuer linkage and cohort construction."""
from copy import deepcopy
from datetime import date, timedelta
from types import SimpleNamespace as N

from unittest import TestCase

from titan.pipeline import sector_context as c
from titan.pipeline.assessment_workflow import technical_queue
from titan.pipeline.four_levels import _matches
from titan.pipeline.scan_validation import Quote
from titan.pipeline.route_audit import turnover20


DAY = "2025-02-14"
PREVIOUS = "2025-02-13"
ID = "INE000101001"
TICKER = "TEST"
KEY = ("NSE", TICKER, "EQ", ID)
TAG = "/".join(KEY)


def setup():
    q = N(exchange="NSE", ticker=TICKER, series="EQ", signal_session=DAY, close=100., volume=1000,
          isin=ID, adjustment_verified=True, previous_close=100., history_end=PREVIOUS)
    item = N(session_date=DAY, symbol=TICKER, series="EQ", bar=N(session_date=DAY, close=100., volume=1000),
             validation=N(is_valid=True))
    staged = N(nse_equity_rows=[item], bse_equity_rows=[], nse_reference_isins={TICKER: ID}, etf_symbols=set(),
               deal_listing_isins={}, price_basis={("NSE", TICKER, "EQ", DAY): q})
    return staged, q, {ID: {"nse": [TICKER]}}


def _test_fallback_guards(problem):
    s, q, m = setup()
    if problem == "conflict":
        s.deal_listing_isins[(DAY,TICKER,"EQ")] = {"INE000101002"}
    if problem == "ambiguous":
        s.deal_listing_isins[(DAY,TICKER,"EQ")] = {ID,"INE000101002"}
    if problem == "wrong_isin":
        s.nse_reference_isins[TICKER] = "INE000101002"
    if problem == "missing_equity":
        s.nse_reference_isins.clear()
    if problem == "wrong_day":
        q.signal_session = PREVIOUS
    if problem == "unverified":
        q.adjustment_verified = False
    if problem == "wrong_price":
        q.close += 1
    if problem == "wrong_volume":
        q.volume += 1
    if problem == "held":
        s.momentum_holds = {KEY[:3]}
    if problem == "duplicate":
        s.nse_equity_rows *= 2
    if problem == "alias":
        m[ID]["nse"] = ["OTHER"]
    assert not _matches(s, DAY, m)[0]


def prices():
    _, row, _ = setup()
    dates = [date.fromisoformat(DAY) - timedelta(days=n) for n in range(21)]
    bars = [Quote(d,100.,1000 if d == dates[0] else 500,100,101.,99.,100.) for d in dates]
    amounts = {b.day:b.close*b.volume for b in bars}
    book = N(verified={KEY}, dates=dates, window=lambda key: bars)
    history = N(signal_session=DAY, reference=book, reported_values={KEY: amounts})
    checks = dict(status="Measured", session=DAY, fingerprint="f"*64,
                  measurements={TAG:{"1":dict(prior_session=PREVIOUS,close=100.,prior_close=100.,change_pct=0.),
                                     "2":dict(reported_value_ratio20=turnover20(amounts,bars))}})
    return row, history, checks


def _test_refuse_unverified_price(problem):
    row, history, checks = prices()
    rows = [row]
    if problem == "unverified":
        history.reference.verified.clear()
    if problem == "return":
        checks["measurements"][TAG]["1"]["change_pct"] = 0.1
    if problem == "duplicate":
        rows *= 2
    if problem == "stale":
        history.reference.dates[1] -= timedelta(days=1)
    if problem == "missing":
        history.reference.window(KEY)[10] = history.reference.window(KEY)[9]
    assert not c.capture(history,rows,checks).get("rows")


def cohort():
    row, history, checks = prices()
    windows = c.capture(history,[row],checks)
    levels = dict(status="HISTORICAL_ONLY", signal_session=DAY, available=PREVIOUS+"T18:00:00+05:30",
                  reference_sha256="b"*64, listings=[], by_isin={})
    for i in range(8):
        k = list(KEY) if i == 0 else ["NSE", f"TEST{i}", "BE" if i == 5 else "EQ", ID[:-1]+str(i+1)]
        levels["listings"].append(k)
        levels["by_isin"][k[-1]] = dict(sector="Sector", sector_code="IN0001",
            basic_industry="Other" if i == 7 else "Industry", basic_code="IN00010000"+str(int(i==7)),
            recorded=PREVIOUS+"T17:00:00+05:30")
        windows["rows"]["/".join(k)] = dict(windows["rows"][TAG],prior_median_inr=50000+i*10)
    levels["refresh"] = dict(review={"foo":dict(isin=ID[:-1]+"2",state="CHANGE_REVIEW")})
    scan = dict(signal_session=DAY, observed_at=DAY+"T18:00:00+05:30", cutoff=DAY+"T17:00:00+05:30",
                validation=dict(route_checks=checks), listing_count=8, observations=[
                    dict(signal_id="x", triggers=["volume_20d_high"],
                         evidence=dict(vars(row), prior_sessions=20, volume_20d_high=True,
                                       prior_max_volume_20d=500, rvol20=2., rvol20_status="Available"))])
    doc = dict(four_levels=levels, index_memberships={"TEST":["Index"]}, momentum_scan=scan,
               market_context=dict(indices_snapshot={"NIFTY 50":dict(price_session_date=DAY,change_pct=0.)}),
               triage_summary=dict(pending_items=[dict(source="NSE official EOD BhavCopy",
                  source_record_id="x",event_id="x",decision_id="d",security=vars(row))]))
    return doc, N(sector_windows=windows, nse_reference_count=8)


def _test_binding_guard(problem):
    doc, s = cohort()
    if problem == "fingerprint":
        s.sector_windows["fingerprint"] = "0"*64
    if problem == "late":
        doc["four_levels"]["available"] = DAY+"T17:01:00+05:30"
    if problem == "undated":
        doc["four_levels"]["available"] = PREVIOUS+"T17:01:00"
    if problem == "stale":
        doc["four_levels"]["signal_session"] = PREVIOUS
    if problem == "closed":
        del doc["momentum_scan"]
    if problem == "hold":
        doc["four_levels"]["status"] = "JOIN_HELD"
    assert c.build(doc,s)["status"] == "UNAVAILABLE"


class SectorTests(TestCase):
    def test_screened_independent_reference_only(self):
        staged, _, mapping = setup()
        assert _matches(staged, DAY, mapping)[0] == {KEY: 100.}
        assert not staged.deal_listing_isins

    def test_fallback_guards_conflict(self):
        _test_fallback_guards("conflict")

    def test_fallback_guards_ambiguous(self):
        _test_fallback_guards("ambiguous")

    def test_fallback_guards_wrong_isin(self):
        _test_fallback_guards("wrong_isin")

    def test_fallback_guards_missing_equity(self):
        _test_fallback_guards("missing_equity")

    def test_fallback_guards_wrong_day(self):
        _test_fallback_guards("wrong_day")

    def test_fallback_guards_unverified(self):
        _test_fallback_guards("unverified")

    def test_fallback_guards_wrong_price(self):
        _test_fallback_guards("wrong_price")

    def test_fallback_guards_wrong_volume(self):
        _test_fallback_guards("wrong_volume")

    def test_fallback_guards_held(self):
        _test_fallback_guards("held")

    def test_fallback_guards_duplicate(self):
        _test_fallback_guards("duplicate")

    def test_fallback_guards_alias(self):
        _test_fallback_guards("alias")

    def test_adjusted_zero_return_and_pre_signal_turnover(self):
        row, history, checks = prices()
        result = c.capture(history,[row],checks)["rows"][TAG]
        assert result["returns"] == {"1":0., "3":0., "5":0., "20":0.}
        assert result["ratio"] == 2
        assert result["prior_median_inr"] == 50000
        history.reported_values[KEY][history.reference.dates[1]] = -1
        assert "prior_median_inr" not in c.capture(history,[row],checks)["rows"][TAG]

    def test_refuse_unverified_price_unverified(self):
        _test_refuse_unverified_price("unverified")

    def test_refuse_unverified_price_return(self):
        _test_refuse_unverified_price("return")

    def test_refuse_unverified_price_duplicate(self):
        _test_refuse_unverified_price("duplicate")

    def test_refuse_unverified_price_stale(self):
        _test_refuse_unverified_price("stale")

    def test_refuse_unverified_price_missing(self):
        _test_refuse_unverified_price("missing")

    def test_comparators_and_technical_review(self):
        doc, s = cohort()
        before = deepcopy(doc)
        out = c.build(doc,s)
        assert doc == before
        assert out["coverage"]["nse_index_symbols"] == 1
        assert out["coverage"]["comparable_listings"] == 7
        assert [k.split("/")[1] for k in out["listings"][TAG]["peers"]] == ["TEST2","TEST3","TEST4"]
        doc["sector_evidence"] = out
        review = technical_queue(doc)["rows"][0]
        assert review["status"] == "Assessed" and not review["trade_clearance"] and not review["forecast_credit"]
        assert [r["relative_pp"] for r in review["evidence"]["peer_comparisons"]] == [0.]*4
        assert review["evidence"]["historical_sector_medians"]["1"]["count"] == 6
        assert "Historical cohorts" in str(review["gaps"])
        doc["sector_evidence"]["fingerprint"] = "a"*64
        assert "peer_comparisons" not in technical_queue(doc)["rows"][0]["evidence"]

    def test_binding_guard_fingerprint(self):
        _test_binding_guard("fingerprint")

    def test_binding_guard_late(self):
        _test_binding_guard("late")

    def test_binding_guard_undated(self):
        _test_binding_guard("undated")

    def test_binding_guard_stale(self):
        _test_binding_guard("stale")

    def test_binding_guard_closed(self):
        _test_binding_guard("closed")

    def test_binding_guard_hold(self):
        _test_binding_guard("hold")


    def test_pending_retains_non_credit_controls(self):
        doc, s = cohort()
        doc["market_context"]["indices_snapshot"].clear()
        held, = technical_queue(doc)["rows"]
        assert held["status"] == "Pending" and held["next_check"]
        assert held["trade_clearance"] is held["forecast_credit"] is False
