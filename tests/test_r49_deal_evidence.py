"""A trade is evidence for review. Direction requires a separate assessment."""
from pathlib import Path
import pytest

from titan.ingest.nse_access import reconciled_record_to_access_status as status
from titan.ingest.nse_deals import NseDealRow
from titan.pipeline.staged_loader import StagedSessionData
from titan.pipeline.discovery import run_discovery_triage
from titan.schemas.sop_v3_models import AccessLabel

DAY = "2026-02-02"


def trade(side, issuer="EXAMPLE", day=DAY, kind="bulk_deals", holder="Sample"):
    return NseDealRow(deal_type=kind, deal_date=day, symbol=issuer, security_name=issuer,
                      client_name=holder, side=side, quantity=123, trade_price=45.67)


def scan(rows, run_id="A", day=DAY):
    data = StagedSessionData(session_date=day, staging_dir=Path("."), nse_deals=rows)
    result = run_discovery_triage(data, session_date=day, run_id=run_id, include_momentum=False)
    assert result.accounting.raw_items == len(rows)
    assert result.accounting.assessed_items == 0
    assert result.accounting.unique_items == len(result.pending_items)
    assert not result.headline_decisions and not result.flagged_decisions
    return result.pending_items


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_one_side_is_not_direction(side):
    item, = scan([trade(side)])
    assert side in item.event_summary
    assert item.security.series == "UNKNOWN" and "ISIN" in item.exact_unanswered_question


def test_opposite_sides_do_not_consume_ten_slots():
    rows = [trade(side, holder=f"Party {i}") for i in range(5) for side in ("SELL", "BUY")]
    evening, = scan(rows)
    morning, = scan(rows[::-1], "B", "2026-02-03")
    assert morning.lineage_id == evening.lineage_id
    assert morning.decision_id != evening.decision_id
    assert len(set(evening.source_record_id.split("|"))) == 10
    assert all(evening.event_summary.count(f"Party {i}") == 2 for i in range(5))
    assert morning.event_summary.count("BUY") == morning.event_summary.count("SELL") == 5


def test_overlap_is_retained_without_summing():
    item, = scan([trade("SELL"), trade("SELL", kind="block_deals")])
    assert item.source_record_id == f"{DAY}/bulk_deals/1|{DAY}/block_deals/1"
    assert item.event_summary.count("123 units") == 2 and "246 units" not in item.event_summary


def test_never_pool_days_or_symbols():
    items = scan([trade("BUY"), trade("BUY", "SECOND"), trade("BUY", day="2026-01-30")])
    assert len({i.event_id for i in items}) == 3


def cleared():
    return dict(series="EQ", master_snapshot={"blockers": []}, band_snapshot_status="FIXED_PERCENT_BAND", band_percent_raw="10",
                trading_access=AccessLabel.NO_KNOWN_CONSTRAINT.value, pending_checks=[],
                target_date=DAY, reg1_effective_date=DAY, band_effective_date=DAY,
                band_effective_status="ROW_MATCH_VERIFIED")


@pytest.mark.parametrize("field,value", [
    ("band_percent_raw", ""), ("pending_checks", ["Notice"]), ("pending_checks", None), ("band_snapshot_status", "UNKNOWN"),
    ("reg1_effective_date", "2026-01-30"), ("target_date", None), ("trading_access", "Unknown"),
    ("band_effective_date", None), ("band_effective_status", "UNKNOWN"), ("master_snapshot", None),
])
def test_incomplete_access_cannot_clear(field, value):
    assert status({**cleared(), field: value}).label == AccessLabel.UNKNOWN


def test_explicit_status_and_known_constraints():
    assert status(cleared()).label == AccessLabel.NO_KNOWN_CONSTRAINT
    assert status({"trading_access": "Blocked", "series": "BE"}).label == AccessLabel.UNAVAILABLE
    assert status({"series": "BE"}).label == AccessLabel.CONSTRAINED


@pytest.mark.parametrize("day,second,expected", [
    (DAY, False, "ST"), ("2026-01-30", False, "UNKNOWN"), (DAY, True, "UNKNOWN"),
])
def test_sme_requires_exact_master_date_and_one_identity(tmp_path, day, second, expected):
    import json
    from titan.pipeline.staged_loader import load_staged_session_data
    root = tmp_path / "ingest-eod" / DAY
    (root / "nse_reports").mkdir(parents=True)
    (root / "nse_market_data").mkdir()
    (root / "nse_market_data/sec_bhavdata_full_02022026.csv").write_text(
        "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,"
        "TTL_TRD_QNTY,TURNOVER_LACS,NO_OF_TRADES,DELIV_QTY,DELIV_PER\n"
        "EXAMPLE,ST,02-Feb-2026,45,45,47,44,46,50000,23,50,50000,100.0\n",
        encoding="utf-8",
    )
    ids = ["INE001X01015"] + (["INE001X01016"] if second else [])
    recs = [dict(symbol="EXAMPLE", series="ST", master_snapshot=dict(
        symbol="EXAMPLE", series="ST", isin=isin)) for isin in ids]
    (root / "nse_reports/security_access_evidence.json").write_text(
        json.dumps(dict(report_date=day, records=recs)), encoding="utf-8")
    data = load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-eod", session_date=DAY)
    data.nse_deals.append(trade("BUY"))
    item, = run_discovery_triage(data, session_date=DAY, run_id="A", include_momentum=False).pending_items
    assert item.security.series == expected
    if expected == "ST":
        assert item.security.segment == "SME" and item.security.isin == ids[0]
