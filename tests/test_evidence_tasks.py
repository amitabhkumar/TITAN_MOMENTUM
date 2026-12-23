"""Only synthetic securities and dated, in-memory records."""
from copy import deepcopy
from datetime import datetime
import json
from types import SimpleNamespace as NS

import pytest

from titan.pipeline.evidence_tasks import evidence_tasks


@pytest.fixture
def example():
    signal = "2026-01-05"
    target = "2026-01-06"
    s = dict(exchange="NSE", ticker="EXAMPLE", series="EQ", isin="INE000000001")
    obs = NS(signal_id="event", evidence=NS(**s, signal_session=signal))
    market = NS(security=NS(**s), pending_id="market", event_id="event")
    deal = NS(deal_date=signal, deal_type="bulk_deals", symbol=s["ticker"],
              client_name="TEST", side="BUY", quantity=10, trade_price=5.0)
    trade = NS(security=NS(**s), source="NSE_BULK_BLOCK_DEALS", pending_id="deal",
               source_record_id=signal + "/bulk_deals/1", event_summary="Example. bulk_deals #1 TEST BUY 10 units @ 5.0")
    notices = [dict(news_id="n", news_dt=target+"T06:15:00", subject="SAST disclosure",
                    scrip_code="500000", isin=s["isin"], attachment="x.pdf")]
    key = json.dumps([s["ticker"], s["series"], s["isin"]], separators=(",", ":"))
    snapshot = dict(sha="a"*64, normal_market="Unknown", open=["Check", "Check"])
    stage = NS(nse_deals=[deal], nse_access_comparison=({key: snapshot}, {}))
    report = NS(pending_items=[market, trade], momentum_scan=NS(observations=[obs]))
    records = [dict(id="market", current="market", group="Market and linked events", related=["deal"]),
               dict(id="prior", current="deal", group="Ownership", related=[])]
    return [report, stage, dict(status="INDEXED", records=records, review_count=2),
            dict(signal=signal, target=target), notices, datetime.fromisoformat(target+"T07:25:00+05:30")]


def test_links_do_not_grant_access_or_issue_decisions(example):
    original = deepcopy(example)
    result = evidence_tasks(*example)
    assert example == original
    assert result["technical"]["market"]["linked"] == ["deal"]
    assert result["ownership"]["prior"]["notice_leads"][0]["news_id"] == "n"
    assert len(result["source_checks"]) == 1
    assert result["source_checks"][0]["ids"] == ["market"]
    assert result["retain_all_pending"] and result["decisions_issued"] == 0
    assert not (result["access_clearance"] or result["forecast_credit"])


@pytest.mark.parametrize("change", ["duplicate", "code", "name", "stale", "missing", "late", "other", "routine"])
def test_unreliable_leads_are_held(example, change):
    row = example[4][0]
    if change == "duplicate":
        example[4].append(row)
    elif change == "code":
        row["scrip_code"] = ""
    elif change == "name":
        row["symbol_match"] = "company_name"
    elif change == "stale":
        row["news_dt"] = "2025-12-30T15:00:00"
    elif change == "missing":
        row["news_dt"] = ""
    elif change == "late":
        row["news_dt"] = "2026-01-06T02:00:00+00:00"
    elif change == "other":
        row["isin"] = "INE000000002"
    else:
        row.update(subject="Closure of Trading Window", exchange_summary="Insider Trading Regulations")
    assert not evidence_tasks(*example)["ownership"]["prior"]["notice_leads"]


@pytest.mark.parametrize("venue,series", [("BSE", "XT"), ("NSE", "BE")])
def test_no_series_or_venue_transfer(example, venue, series):
    report = example[0]
    for s in [report.pending_items[0].security, report.momentum_scan.observations[0].evidence]:
        s.exchange, s.series = venue, series
    r = evidence_tasks(*example)["technical"]["market"]
    assert r["series_tft_flag"] and r["snapshot_sha"] is None
    assert r["other_series_reference_only"] == (["EQ"] if venue == "NSE" else [])


@pytest.mark.parametrize("field,value", [("side", "SELL"), ("quantity", 12), ("symbol", "OTHER"),
                                         ("deal_type", "block_deals"), ("client_name", "OTHER")])
def test_changed_leg_is_not_reused(example, field, value):
    setattr(example[1].nse_deals[0], field, value)
    assert evidence_tasks(*example)["ownership"]["prior"] == {"state": "SOURCE_HOLD"}


def test_missing_identity(example):
    example[0].pending_items[1].security.isin = "UNRESOLVED:EXAMPLE"
    o = evidence_tasks(*example)["ownership"]["prior"]
    assert o["state"] == "IDENTITY_HOLD" and not o["notice_leads"]


@pytest.mark.parametrize("fault", ["signal", "session", "duplicate", "register", "sha", "permission", "cutoff"])
def test_incomplete_source_does_not_partially_publish(example, fault):
    if fault == "signal":
        example[0].momentum_scan.observations[0].evidence.isin = "INE000000003"
    elif fault == "session":
        example[3]["target"] = "2026-01-08"
    elif fault == "duplicate":
        example[2]["records"][1]["current"] = "market"
    elif fault == "register":
        example[2]["status"] = "HELD"
    elif fault == "cutoff":
        example[-1] = None
    else:
        row = next(iter(example[1].nse_access_comparison[0].values()))
        row["sha" if fault == "sha" else "normal_market"] = "unverified"
    r = evidence_tasks(*example)
    assert r["status"] == "HELD" and "technical" not in r and r["retain_all_pending"]
