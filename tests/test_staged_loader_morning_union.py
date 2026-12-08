from __future__ import annotations

import json
from pathlib import Path

from titan.pipeline.staged_loader import load_staged_session_data

_NSE_HDR = (
    "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,LAST_PRICE,"
    "CLOSE_PRICE,AVG_PRICE,TTL_TRD_QNTY,TURNOVER_LACS,NO_OF_TRADES,DELIV_QTY,DELIV_PER\n"
)
_IND_HDR = (
    "Index Name,Index Date,Open Index Value,High Index Value,Low Index Value,"
    "Closing Index Value,Points Change,Change(%)\n"
)
_BSE_HDR = (
    "TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,XpryDt,"
    "FininstrmActlXpryDt,StrkPric,OptnTp,FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,"
    "LastPric,PrvsClsgPric,UndrlygPric,SttlmPric,OpnIntrst,ChngInOpnIntrst,"
    "TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd,SsnId,NewBrdLotQty,Rmks,Rsvd1,Rsvd2,Rsvd3,Rsvd4\n"
)
_EQUITY_L_HDR = (
    "SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE\n"
)


def test_morning_loader_unions_prior_evening_eod_and_ignores_future_eod(tmp_path: Path) -> None:
    staging_root = tmp_path / "staging"

    eod_prev = staging_root / "ingest-eod" / "2026-12-07"
    (eod_prev / "nse_market_data").mkdir(parents=True)
    (eod_prev / "bse_bhavcopy").mkdir(parents=True)
    (eod_prev / "nse_market_data" / "sec_bhavdata_full_07122026.csv").write_text(
        _NSE_HDR + "RELIANCE,EQ,07-Dec-2026,1300.0,1305.0,1320.0,1300.0,1315.0,1315.0,1310.0,100000,1310.0,5000,60000,60.0\n",
        encoding="utf-8",
    )
    (eod_prev / "nse_market_data" / "ind_close_all_07122026.csv").write_text(
        _IND_HDR + "Nifty 50,07-12-2026,25700.0,25800.0,25650.0,25750.0,50.0,0.19\n",
        encoding="utf-8",
    )
    (eod_prev / "bse_bhavcopy" / "BhavCopy_BSE_CM_0_0_0_20261207_F_0000.csv").write_text(
        _BSE_HDR
        + "2026-12-07,2026-12-07,CM,BSE,STK,500325,INE002A01018,RELIANCE,A,,,,,"
        + "Reliance Industries Ltd,1305.0,1320.0,1300.0,1315.0,1315.0,1300.0,,,0,0,"
        + "20000,26200000.0,1200,F1,1,,,,,\n",
        encoding="utf-8",
    )

    eod_same = staging_root / "ingest-eod" / "2026-12-08" / "nse_market_data"
    eod_same.mkdir(parents=True)
    (eod_same / "sec_bhavdata_full_08122026.csv").write_text(
        _NSE_HDR + "TCS,EQ,08-Dec-2026,4000.0,4010.0,4020.0,3990.0,4015.0,4015.0,4005.0,50000,2000.0,2000,30000,60.0\n",
        encoding="utf-8",
    )

    morn = staging_root / "ingest-morning" / "2026-12-08"
    (morn / "reference_data").mkdir(parents=True)
    (morn / "bse_data" / "announcements").mkdir(parents=True)
    (morn / "reference_data" / "EQUITY_L.csv").write_text(
        _EQUITY_L_HDR + "RELIANCE,Reliance Industries Ltd,EQ,29-NOV-1995,10,1,INE002A01018,10\n",
        encoding="utf-8",
    )
    (morn / "bse_data" / "announcements" / "announcements.json").write_text(
        json.dumps([{"SCRIP_CD": "500325", "SLONGNAME": "Reliance Industries Ltd", "NEWSSUB": "Order win"}]),
        encoding="utf-8",
    )

    loaded = load_staged_session_data(
        staging_root=staging_root,
        ingest_job="ingest-morning",
        session_date="2026-12-08",
    )

    assert len(loaded.nse_equity_rows) == 1
    assert loaded.nse_equity_rows[0].symbol == "RELIANCE"
    assert loaded.nse_equity_rows[0].session_date == "2026-12-07"
    assert len(loaded.bse_equity_rows) == 1
    assert loaded.bse_equity_rows[0].scrip_code == "500325"
    assert "NIFTY 50" in loaded.indices
    assert len(loaded.bse_announcements) == 1
    assert "sec_bhavdata_full_07122026.csv" in loaded.loaded_sources
    assert "ind_close_all_07122026.csv" in loaded.loaded_sources
    assert "BhavCopy_BSE_CM_0_0_0_20261207_F_0000.csv" in loaded.loaded_sources
    assert "sec_bhavdata_full_08122026.csv" not in loaded.loaded_sources


def test_evening_loader_does_not_union_prior_eod(tmp_path: Path) -> None:
    staging_root = tmp_path / "staging"

    eod_prev = staging_root / "ingest-eod" / "2026-12-07" / "nse_market_data"
    eod_prev.mkdir(parents=True)
    (eod_prev / "sec_bhavdata_full_07122026.csv").write_text(
        _NSE_HDR + "RELIANCE,EQ,07-Dec-2026,1300.0,1305.0,1320.0,1300.0,1315.0,1315.0,1310.0,100000,1310.0,5000,60000,60.0\n",
        encoding="utf-8",
    )

    eod_curr = staging_root / "ingest-eod" / "2026-12-08" / "reference_data"
    eod_curr.mkdir(parents=True)
    (eod_curr / "EQUITY_L.csv").write_text(
        _EQUITY_L_HDR + "TCS,Tata Consultancy Services Ltd,EQ,25-AUG-2004,1,1,INE467B01029,1\n",
        encoding="utf-8",
    )

    loaded = load_staged_session_data(
        staging_root=staging_root,
        ingest_job="ingest-eod",
        session_date="2026-12-08",
    )

    assert loaded.nse_equity_rows == []
    assert loaded.bse_equity_rows == []
    assert "EQUITY_L.csv" in loaded.loaded_sources
    assert "sec_bhavdata_full_07122026.csv" not in loaded.loaded_sources


def test_morning_loader_with_no_prior_eod_returns_gracefully(tmp_path: Path) -> None:
    staging_root = tmp_path / "staging"
    morn = staging_root / "ingest-morning" / "2026-12-08" / "reference_data"
    morn.mkdir(parents=True)
    (morn / "EQUITY_L.csv").write_text(
        _EQUITY_L_HDR + "RELIANCE,Reliance Industries Ltd,EQ,29-NOV-1995,10,1,INE002A01018,10\n",
        encoding="utf-8",
    )

    loaded = load_staged_session_data(
        staging_root=staging_root,
        ingest_job="ingest-morning",
        session_date="2026-12-08",
    )

    assert loaded.nse_equity_rows == []
    assert loaded.bse_equity_rows == []
    assert loaded.indices == {}
    assert loaded.loaded_sources == ["EQUITY_L.csv"]
