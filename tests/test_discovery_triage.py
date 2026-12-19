"""Acceptance tests for Phase 5A discovery triage, SOP-06 accounting, and SOP-12 caps."""
from __future__ import annotations

import json
from pathlib import Path

from titan.cli import _run_formal_pipeline_job
from titan.freeze.freezer import LocalFilesystemStorage
from titan.ledger.watermarks import WatermarkLedger
from titan.outcomes.failures import FailureLedger
from titan.outcomes.reconcile import OutcomeLedger
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.staged_loader import load_staged_session_data
from titan.pipeline.weekly import WeeklyReviewLedger
from tests.pdf_storage import DriveLinkPdfStorage
from titan.schemas.sop_v3_models import TitanRunReport


def test_discovery_triage_dedup_routine_and_pipeline_evening_freeze(tmp_path: Path) -> None:
    staging = tmp_path / "staging"
    run_dir = staging / "ingest-eod" / "2026-12-04"
    (run_dir / "reference_data").mkdir(parents=True)
    (run_dir / "nse_market_data").mkdir(parents=True)
    (run_dir / "bse_bhavcopy").mkdir(parents=True)
    (run_dir / "nse_deals").mkdir(parents=True)
    (run_dir / "bse_data" / "announcements").mkdir(parents=True)

    (run_dir / "reference_data" / "EQUITY_L.csv").write_text(
        "SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE\n"
        "RELIANCE,Reliance Industries Ltd,EQ,29-NOV-1995,10,1,INE002A01018,10\n",
        encoding="utf-8",
    )
    (run_dir / "nse_market_data" / "sec_bhavdata_full_04122026.csv").write_text(
        "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,TURNOVER_LACS,NO_OF_TRADES,DELIV_QTY,DELIV_PER\n"
        "RELIANCE,EQ,04-Dec-2026,1300.00,1310.00,1375.00,1305.00,1365.00,5000000,67000,120000,3000000,60.0\n",
        encoding="utf-8",
    )
    (run_dir / "bse_bhavcopy" / "BhavCopy_BSE_CM_0_0_0_20261204_F_0000.csv").write_text(
        "TradDt,Src,Sgmt,FinInstrmId,TckrSymb,FinInstrmNm,SctySrs,ISIN,OpnPric,HghPric,LwPric,ClsPric,PrvsClsgPric,TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd\n"
        "2026-12-04,BSE,CM,500325,RELIANCE,Reliance Industries Ltd,A,INE002A01018,1309,1374,1304,1364.5,1300,300000,400000000,9000\n",
        encoding="utf-8",
    )
    (run_dir / "nse_deals" / "bulk_deals_04122026.csv").write_text(
        "Date,Symbol,Security Name,Client Name,Buy / Sell,Quantity Traded,Trade Price / Wght. Avg. Price,Remarks\n"
        "04-DEC-2026,RELIANCE,Reliance Industries Ltd,Alpha Fund,BUY,500000,1350.00,-\n",
        encoding="utf-8",
    )
    # 1 material order win (duplicated twice to test lineage dedup) + 1 routine trading window + 1 unmapped scrip
    (run_dir / "bse_data" / "announcements" / "announcements.json").write_text(
        json.dumps(
            [
                {"NEWSID": "N1", "SCRIP_CD": "500325", "NEWS_DT": "2026-12-04T19:15:00", "HEADLINE": "Major EPC order win of Rs 2000 Cr"},
                {"NEWSID": "N1", "SCRIP_CD": "500325", "NEWS_DT": "2026-12-04T19:16:00", "HEADLINE": "Major EPC order win of Rs 2000 Cr"},
                {"NEWSID": "N2", "SCRIP_CD": "500325", "NEWS_DT": "2026-12-04T19:20:00", "HEADLINE": "Intimation of Closure of Trading Window"},
                {"NEWSID": "N3", "SCRIP_CD": "999999", "NEWS_DT": "2026-12-04T19:25:00", "HEADLINE": "Board approves capex expansion"},
            ]
        ),
        encoding="utf-8",
    )

    staged = load_staged_session_data(
        staging_root=staging,
        ingest_job="ingest-eod",
        session_date="2026-12-04",
    )
    res = run_discovery_triage(staged, session_date="2026-12-04", run_id="RUN213000")

    assert res.accounting.raw_items == 5  # 4 BSE announcements + 1 NSE bulk deal
    assert res.accounting.unique_items == 4  # 1 duplicate collapsed
    assert res.accounting.routine_items == 1
    assert res.accounting.pending_items == 3
    assert res.accounting.assessed_items == 0
    assert not (res.headline_decisions or res.flagged_decisions or res.rejected_thesis_items)
    [trade] = [p for p in res.pending_items if p.deal]
    assert (trade.deal.client, trade.deal.side, trade.direction) == ("Alpha Fund", "BUY", "Pending")
    assert "decision_id" not in trade.model_dump()
    assert {p.source_record_id for p in res.pending_items if not p.deal} == {"N1", "N3"}
    [card] = [c for c in res.candidates if trade.event_id in c.event_ids]
    assert card.prior_rise_pct == 5 and card.requires_extension_review

    # End-to-end pipeline-evening freezes populated report & delivers linked PDF
    rc = _run_formal_pipeline_job(
        "pipeline-evening",
        "2026-12-04",
        watermark_ledger=WatermarkLedger(tmp_path / "watermarks.jsonl"),
        frozen_storage=LocalFilesystemStorage(tmp_path / "frozen"),
        pdf_storage=DriveLinkPdfStorage(tmp_path / "pdf"),
        outcome_ledger=OutcomeLedger(tmp_path / "outcomes.jsonl"),
        failure_ledger=FailureLedger(tmp_path / "failures.jsonl"),
        weekly_ledger=WeeklyReviewLedger(tmp_path / "weekly.jsonl"),
        staging_dir=staging,
    )
    assert rc == 0

    frozen_files = [
        p for p in (tmp_path / "frozen").glob("TITAN_V3.0_*.json")
        if not p.name.endswith(".freeze_receipt.json")
    ]
    rep = TitanRunReport.model_validate_json(frozen_files[0].read_text(encoding="utf-8"))
    assert not rep.headline_decisions
    assert len(rep.routine_items) == 1
    assert len(rep.pending_items) == len(rep.candidates) == 3
