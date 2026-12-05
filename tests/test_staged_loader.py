"""Acceptance tests for Phase 4 staged exchange data hydration."""
from __future__ import annotations

import json
from pathlib import Path

from titan.outcomes.recall import evaluate_missed_mover_recall
from titan.pipeline.staged_loader import load_staged_session_data
from titan.schemas.sop_v3_models import AccessLabel


def test_load_staged_session_data_hydrates_universe_context_recall_and_access(tmp_path: Path) -> None:
    staging_root = tmp_path / "staging"
    run_dir = staging_root / "ingest-eod" / "2026-12-04"
    (run_dir / "reference_data").mkdir(parents=True)
    (run_dir / "nse_market_data").mkdir(parents=True)
    (run_dir / "bse_bhavcopy").mkdir(parents=True)
    (run_dir / "nse_reports").mkdir(parents=True)
    (run_dir / "nse_deals").mkdir(parents=True)
    (run_dir / "bse_data" / "announcements").mkdir(parents=True)

    # 1. Reference data
    (run_dir / "reference_data" / "EQUITY_L.csv").write_text(
        "SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE\n"
        "RELIANCE,Reliance Industries Ltd,EQ,29-NOV-1995,10,1,INE002A01018,10\n"
        "NIFTYBEES,Nifty Bees ETF,EQ,08-JAN-2002,1,1,INF204KB14I2,1\n",
        encoding="utf-8",
    )
    (run_dir / "reference_data" / "etf_list_04122026.csv").write_text(
        "SYMBOL,UNDERLYING_SYMBOL,SECURITY_NAME\nNIFTYBEES,NIFTY 50,Nifty Bees ETF\n",
        encoding="utf-8",
    )
    (run_dir / "reference_data" / "symbol_sector_map.csv").write_text(
        "symbol,isin,sector_index_name,sector_effective_date,source_url\n"
        "RELIANCE,INE002A01018,Nifty Energy,2026-12-04,https://nsearchives.nseindia.com/test\n",
        encoding="utf-8",
    )

    # 2. NSE market data
    (run_dir / "nse_market_data" / "sec_bhavdata_full_04122026.csv").write_text(
        "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,TURNOVER_LACS,NO_OF_TRADES,DELIV_QTY,DELIV_PER\n"
        "RELIANCE,EQ,04-Dec-2026,1300.00,1310.00,1375.00,1305.00,1365.00,5000000,67000,120000,3000000,60.0\n"
        "NIFTYBEES,EQ,04-Dec-2026,250.00,251.00,255.00,249.00,254.00,100000,250,1000,50000,50.0\n",
        encoding="utf-8",
    )
    (run_dir / "nse_market_data" / "ind_close_all_04122026.csv").write_text(
        "Index Name,Index Date,Open Index Value,High Index Value,Low Index Value,Closing Index Value,Points Change,Change(%)\n"
        "Nifty 50,04-12-2026,24500,24700,24450,24650,150,0.61\n"
        "Nifty Energy,04-12-2026,40000,40600,39900,40500,500,1.25\n"
        "India VIX,04-12-2026,13.5,13.9,12.8,13.0,-0.5,-3.70\n",
        encoding="utf-8",
    )

    # 3. BSE Bhavcopy (dual-listed RELIANCE + BSE-only BSEONLY)
    (run_dir / "bse_bhavcopy" / "BhavCopy_BSE_CM_0_0_0_20261204_F_0000.csv").write_text(
        "TradDt,Src,Sgmt,FinInstrmId,TckrSymb,FinInstrmNm,SctySrs,ISIN,OpnPric,HghPric,LwPric,ClsPric,PrvsClsgPric,TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd\n"
        "2026-12-04,BSE,CM,500325,RELIANCE,Reliance Industries Ltd,A,INE002A01018,1309,1374,1304,1364.5,1300,300000,400000000,9000\n"
        "2026-12-04,BSE,CM,543210,BSEONLY,BSE Only Corp,B,INE888A01018,100,112,99,110,100,50000,5400000,400\n",
        encoding="utf-8",
    )

    # 4. NSE Access Evidence
    (run_dir / "nse_reports" / "security_access_evidence.json").write_text(
        json.dumps(
            {
                "records": [
                    {
                        "symbol": "RELIANCE",
                        "series": "EQ",
                        "band_percent_raw": "No Band",
                        "band_snapshot_status": "NO_FIXED_BAND_REPORTED",
                        "master_snapshot": {"blockers": []},
                        "gsm_esm_constraints": {"blockers": [], "rules": []},
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    # 5. NSE Bulk Deals + BSE Announcements
    (run_dir / "nse_deals" / "bulk_deals_04122026.csv").write_text(
        "Date,Symbol,Security Name,Client Name,Buy / Sell,Quantity Traded,Trade Price / Wght. Avg. Price,Remarks\n"
        "04-DEC-2026,RELIANCE,Reliance Industries Ltd,Alpha Fund,BUY,500000,1350.00,-\n",
        encoding="utf-8",
    )
    (run_dir / "bse_data" / "announcements" / "announcements.json").write_text(
        json.dumps([{"NEWSID": "N1", "SCRIP_CD": "500325", "NEWS_DT": "2026-12-04T19:15:00", "HEADLINE": "Order win"}]),
        encoding="utf-8",
    )

    staged = load_staged_session_data(
        staging_root=staging_root,
        ingest_job="ingest-eod",
        session_date="2026-12-04",
    )

    assert staged.universe.unique_issuer_count() == 2  # RELIANCE + BSEONLY (NIFTYBEES excluded)
    assert staged.access_by_symbol_series[("RELIANCE", "EQ")].label == AccessLabel.NO_KNOWN_CONSTRAINT
    assert len(staged.nse_deals) == 1
    assert len(staged.bse_announcements) == 1

    ctx = staged.build_market_context("Nifty Energy")
    assert ctx.nifty50_ret_1d_pct == 0.61
    assert ctx.sector_ret_1d_pct == 1.25

    movers = staged.build_market_mover_entries()
    assert len(movers) == 2
    recall = evaluate_missed_mover_recall(
        session_date="2026-12-04",
        market_entries=movers,
        assessed_decisions=[],
    )
    assert recall.eligible_unique_issuers == 2
    assert recall.top20_gainers[0].ticker == "543210"  # +10% BSE-only preserved
    assert recall.top20_gainers[1].ticker == "RELIANCE"  # +5% NSE primary
