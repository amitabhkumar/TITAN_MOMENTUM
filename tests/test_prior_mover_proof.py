"""A published previous-price field alone does not establish a traded prior bar."""
from datetime import datetime
from pathlib import Path

from titan.ingest.nse_market_data import parse_equity_delivery_csv
from titan.pipeline.staged_loader import StagedSessionData, load_staged_session_data
from titan.schemas.momentum import MomentumEvidence

DAY = "2026-12-18"
PREV = "2026-12-17"
ISIN = "INE123A01018"


def _staged(tmp_path: Path):
    staged = StagedSessionData(DAY, tmp_path / "ingest-eod" / DAY)
    staged.nse_equity_rows = parse_equity_delivery_csv(
        b"SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,PREV_CLOSE\n"
        b"NEWCO,EQ,18-Dec-2026,120,140,119,140,400,100,100\n")
    staged.history_health = {"signal_session": DAY}
    row = MomentumEvidence.model_construct(issuer_name="New issuer", exchange="NSE", ticker="NEWCO",
        series="EQ", isin=ISIN, signal_session=DAY, prior_sessions=1, history_end=PREV,
        open=120, close=140, previous_close=100, adjustment_verified=True, returns={"1": 40}, rvol20=None)
    key = ("NSE", "NEWCO", "EQ", ISIN, DAY)
    staged.momentum_by_listing[key] = row
    return staged, key, row


def test_first_listing_retains_reference_but_cannot_create_a_mover(tmp_path):
    s, _, _ = _staged(tmp_path)
    s.listing_dates["NEWCO", ISIN] = DAY
    assert not s.build_market_mover_entries() and not s.build_baseline_candidates()
    [held] = s.mover_review
    assert held["reported_reference"] == 100 and held["open"] == 120
    assert "Initial listing" in held["reason"]


def test_price_basis_requires_same_session_and_history(tmp_path):
    s, k, row = _staged(tmp_path)
    for update in (dict(prior_sessions=0), dict(history_end="2026-12-16"), dict(returns={}),
                   dict(returns={"1": 20}), dict(series="BE"), dict(adjustment_verified=False),
                   dict(signal_session=PREV), dict(close=141), dict(isin="INE124A01018")):
        s.momentum_by_listing[k] = row.model_copy(update=update)
        assert not s.build_market_mover_entries() and len(s.mover_review) == 1
    s.momentum_by_listing[k] = row
    [valid] = s.build_market_mover_entries()
    assert valid.prev_close == 100 and not s.mover_review
    assert len(s.build_baseline_candidates()) == 1


def test_postmarket_without_prior_receipt_never_uses_raw_reference(tmp_path):
    s, _, _ = _staged(tmp_path)
    s.history_health = {}
    s.momentum_by_listing = {}
    s.mover_cutoff = datetime.fromisoformat(DAY+"T16:30:00+05:30")
    assert not s.build_market_mover_entries()
    assert any("Prior close evidence unavailable" in note for note in s.price_load_errors)


def test_initial_listing_date_import(tmp_path):
    folder = tmp_path/"ingest-eod"/DAY/"reference_data"
    folder.mkdir(parents=True)
    (folder/"EQUITY_L.csv").write_text(
        "SYMBOL,NAME OF COMPANY, SERIES, DATE OF LISTING, PAID UP VALUE, MARKET LOT, ISIN NUMBER, FACE VALUE\n"
        "NEWCO,New issuer,EQ,18-DEC-2026,10,1,INE123A01018,10\n")
    s = load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-eod", session_date=DAY)
    assert s.listing_dates["NEWCO", ISIN] == DAY
