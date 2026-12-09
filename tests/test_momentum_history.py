import hashlib
import json
from datetime import date, datetime

import pytest

from titan.common.calendar_gate import IST
from titan.ingest.reference_data import parse_ca_purpose
from titan.pipeline.momentum_history import read_momentum_history
from titan.pipeline.staged_loader import StagedSessionData


DAY = date(2026, 12, 8)
PRIOR = date(2026, 12, 7)
CUTOFF = datetime(2026, 12, 8, 22, tzinfo=IST)
ISIN = "INE123A01018"


def _dump(path, obj):
    path.write_text(json.dumps(obj))


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _session(root, day, *, price, volume=100, prev=100, action="", isin=ISIN):
    folder = root / "ingest-eod" / str(day)
    ref = folder / "reference_data"
    market = folder / "nse_market_data"
    ref.mkdir(parents=True)
    market.mkdir()
    stamp = f"{day}T20:00:00+05:30"
    master = ref / "EQUITY_L.csv"
    master.write_text(f"SYMBOL,SERIES,ISIN NUMBER,NAME OF COMPANY\nISSUER,EQ,{isin},Issuer Ltd\n")
    ca = ref / f"ca_feed_{day:%d%m%Y}.csv"
    ca.write_text("symbol,isin,ex_date,price_factor,ca_type,needs_manual_review,purpose\n" + action)
    url = "https://www.nseindia.com/api/corporates-corporateActions?index=equities&from_date=01-09-2026&to_date=22-12-2026"
    _dump(ref / "fetch_reference_data_summary.json", {
        "generated_at_ist": stamp, "fetches": {
            k: {"file": p.name, "sha256": _sha(p), "status": "ok", "source_url": url}
            for k, p in (("equity_l", master), ("ca_feed", ca))}})
    _dump(folder / "ingest_summary.json", {"finished_at_ist": stamp})
    eod = market / f"sec_bhavdata_full_{day:%d%m%Y}.csv"
    eod.write_text("SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,PREV_CLOSE\n"
                   f"ISSUER,EQ,{day:%d-%b-%Y},{price},{price},{price},{price},{volume},{volume//2},{prev}\n")
    _dump(market / "manifest.json", {"finished_at": stamp, "datasets": [
        {"file": eod.name, "sha256": _sha(eod), "status": "VALIDATED_DATED_CSV"}]})
    return StagedSessionData(session_date=str(day), staging_dir=folder)


def test_split_adjustment_reconciles_ex_date_and_deliverable_shares(tmp_path):
    _session(tmp_path, PRIOR, price=100, volume=100)
    current = _session(tmp_path, DAY, price=51, prev=50,
                       action=f"ISSUER,{ISIN},{DAY},0.5,split,False,Split from Rs 10 to Rs 5\n")
    result = read_momentum_history(current, cutoff=CUTOFF)
    [listing] = result.listings
    [prior] = listing.prior
    assert listing.adjustment_verified and listing.prev_close == 50
    assert (prior.close, prior.volume, prior.deliverable_qty) == (50, 200, 100)


@pytest.mark.parametrize("action,reason", [
    ("", "previous-close basis mismatch"),
    (f"ISSUER,{ISIN},{DAY},,rights,True,Rights issue\n", "unverified corporate action"),
    (f"ISSUER,{ISIN},{DAY},0.5,bonus,False,Scheme of Arrangement - Bonus NCRPS 1:1\n", "unverified corporate action"),
])
def test_unverified_discontinuities_stop_history(tmp_path, action, reason):
    _session(tmp_path, PRIOR, price=100)
    current = _session(tmp_path, DAY, price=51, prev=50, action=action)
    result = read_momentum_history(current, cutoff=CUTOFF)
    [listing] = result.listings
    assert listing.prior == [] and listing.prev_close is None
    assert any(reason in gap for gap in result.gaps)


def test_missing_receipts_late_sources_and_changed_series_identity(tmp_path):
    _session(tmp_path, PRIOR, price=100, isin="INE123B01018")
    current = _session(tmp_path, DAY, price=101)
    market = current.staging_dir / "nse_market_data"
    [listing] = read_momentum_history(current, cutoff=CUTOFF).listings
    assert listing.prior == []  # Same NSE symbol/series, different official ISIN.
    receipt = market / "manifest.json"
    obj = json.loads(receipt.read_text())
    obj["finished_at"] = "2026-12-08T22:00:01+05:30"
    _dump(receipt, obj)
    assert read_momentum_history(current, cutoff=CUTOFF).listings == []
    receipt.unlink()
    assert read_momentum_history(current, cutoff=CUTOFF).listings == []


def test_missing_ca_and_real_zero_volume_are_visible(tmp_path):
    _session(tmp_path, PRIOR, price=100, volume=0)
    current = _session(tmp_path, DAY, price=101)
    (current.staging_dir / "reference_data" / "ca_feed_08122026.csv").unlink()
    listing, = read_momentum_history(current, cutoff=CUTOFF).listings
    assert not listing.adjustment_verified
    assert [p.volume for p in listing.prior] == [0]


def test_bse_requires_explicit_stock_type_and_group(tmp_path):
    current = _session(tmp_path, DAY, price=101)
    folder = current.staging_dir / "bse_bhavcopy"
    folder.mkdir()
    path = folder / "BhavCopy_BSE_CM_0_0_0_20261208_F_0000.csv"
    fields = "TradDt,Src,Sgmt,FinInstrmId,FinInstrmTp,SctySrs,ISIN,TckrSymb,FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,PrvsClsgPric,TtlTradgVol\n"
    path.write_text(fields + "".join(
        f"{DAY},BSE,CM,{500000+i},{kind},{group},INE00{i}A01018,S{i},Issuer,101,101,101,101,100,20\n"
        for i, (kind, group) in enumerate([("STK", "A"), ("STK", ""), ("", "A"), ("WARRANT", "A")])
    ))
    _dump(folder / "manifest.json", {
        "finished_at": "2026-12-08T20:00:00+05:30", "status": "VALIDATED_DOWNLOAD",
        "filename": path.name, "sha256": _sha(path),
    })
    result = read_momentum_history(current, cutoff=CUTOFF)
    assert [s.security.ticker for s in result.listings if s.security.exchange == "BSE"] == ["500000"]
    assert any("2 rows missing instrument type or group" in gap for gap in result.gaps)


def test_morning_never_substitutes_todays_master_for_signal_date(tmp_path):
    _session(tmp_path, PRIOR, price=100)
    current = _session(tmp_path, DAY, price=101, isin="INE123B01018")
    morning = tmp_path / "ingest-morning" / str(DAY)
    morning.parent.mkdir()
    current.staging_dir.rename(morning)
    prior_master = tmp_path / "ingest-eod" / str(PRIOR) / "reference_data/EQUITY_L.csv"
    prior_master.unlink()
    staged = StagedSessionData(session_date=str(DAY), staging_dir=morning)
    result = read_momentum_history(staged, cutoff=CUTOFF)
    assert result.signal_session == str(PRIOR)
    assert not result.listings
    assert any("EQUITY_L.csv" in gap for gap in result.gaps)


@pytest.mark.parametrize("purpose", [
    "Scheme Of Arrangement - Bonus NCRPS 46:1",
    "Demerger of the undertaking",
    "Consolidation of equity shares",
])
def test_complex_capital_action_has_no_ordinary_share_factor(purpose):
    assert parse_ca_purpose(purpose) == ("capital_action", None, True)
