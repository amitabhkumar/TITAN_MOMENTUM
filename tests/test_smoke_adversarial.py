"""Adversarial smoke tests for SOP V3.0 loopholes: overflow caps, restrictions, bad OHLCV, holidays."""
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
from titan.render.pdf_delivery import LocalPdfStorage
from titan.schemas.sop_v3_models import AccessLabel, DecisionBucket, TitanRunReport


def test_smoke_sop12_overflow_displacement_and_sop11_restriction_routing(tmp_path: Path) -> None:
    """14 active bullish catalysts + 2 restricted stocks -> 5 Headline, 5 Flagged, 4 Rejected, 2 Developing/Restriction."""
    staging = tmp_path / "staging"
    run_dir = staging / "ingest-eod" / "2026-12-04"
    (run_dir / "reference_data").mkdir(parents=True)
    (run_dir / "nse_market_data").mkdir(parents=True)
    (run_dir / "nse_reports").mkdir(parents=True)
    (run_dir / "nse_deals").mkdir(parents=True)

    eq_lines = ["SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE"]
    bhav_lines = [
        "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,"
        "TTL_TRD_QNTY,TURNOVER_LACS,NO_OF_TRADES,DELIV_QTY,DELIV_PER"
    ]
    deal_lines = [
        "Date,Symbol,Security Name,Client Name,Buy / Sell,Quantity Traded,Trade Price / Wght. Avg. Price,Remarks"
    ]
    access_records = []

    for i in range(1, 17):
        sym = f"STK{i:02d}"
        isin = f"INE{i:03d}A01018"
        close_px = 100.0 + i  # +1% .. +16%
        eq_lines.append(f"{sym},Stock {i} Ltd,EQ,01-JAN-2015,10,1,{isin},10")
        bhav_lines.append(
            f"{sym},EQ,04-Dec-2026,100.00,101.00,{close_px + 1:.2f},99.50,{close_px:.2f},500000,5000,10000,300000,60.0"
        )
        deal_lines.append(f"04-DEC-2026,{sym},Stock {i} Ltd,Fund {i},BUY,100000,{close_px:.2f},-")

        # Mark STK15 and STK16 as GSM/ASM constrained
        if i in (15, 16):
            access_records.append(
                {
                    "symbol": sym,
                    "series": "EQ",
                    "band_percent_raw": "5%",
                    "band_snapshot_status": "FIXED_BAND_REPORTED",
                    "master_snapshot": {"blockers": ["ASM_STAGE_4"]},
                    "gsm_esm_constraints": {"blockers": ["GSM_STAGE_2"], "rules": [{"rule": "GSM_STAGE_2"}]},
                }
            )
        else:
            access_records.append(
                {
                    "symbol": sym,
                    "series": "EQ",
                    "band_percent_raw": "20%",
                    "band_snapshot_status": "FIXED_BAND_REPORTED",
                    "master_snapshot": {"blockers": []},
                    "gsm_esm_constraints": {"blockers": [], "rules": []},
                }
            )

    (run_dir / "reference_data" / "EQUITY_L.csv").write_text("\n".join(eq_lines) + "\n", encoding="utf-8")
    (run_dir / "nse_market_data" / "sec_bhavdata_full_04122026.csv").write_text(
        "\n".join(bhav_lines) + "\n", encoding="utf-8"
    )
    (run_dir / "nse_deals" / "bulk_deals_04122026.csv").write_text("\n".join(deal_lines) + "\n", encoding="utf-8")
    (run_dir / "nse_reports" / "security_access_evidence.json").write_text(
        json.dumps({"records": access_records}), encoding="utf-8"
    )

    staged = load_staged_session_data(staging_root=staging, ingest_job="ingest-eod", session_date="2026-12-04")
    res = run_discovery_triage(staged, session_date="2026-12-04", run_id="RUN_OVERFLOW")

    assert len(res.headline_decisions) == 5
    assert len(res.flagged_decisions) == 5
    assert len(res.rejected_thesis_items) == 4
    assert len(res.developing_restriction_items) == 2
    assert res.accounting.unique_items == 16
    assert res.accounting.assessed_items == 16
    assert all(d.bucket == DecisionBucket.REJECTED_THESIS and d.rejection_reason for d in res.rejected_thesis_items)
    assert all(
        d.access_status.label in (AccessLabel.CONSTRAINED, AccessLabel.UNAVAILABLE)
        for d in res.developing_restriction_items
    )


def test_smoke_quarantined_ohlcv_and_malformed_announcements_fail_closed(tmp_path: Path) -> None:
    """Corrupted OHLCV bars (high < low, close <= 0) must be excluded from movers; blank announcements skipped."""
    staging = tmp_path / "staging"
    run_dir = staging / "ingest-eod" / "2026-12-04"
    (run_dir / "nse_market_data").mkdir(parents=True)
    (run_dir / "bse_data" / "announcements").mkdir(parents=True)

    (run_dir / "nse_market_data" / "sec_bhavdata_full_04122026.csv").write_text(
        "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,TURNOVER_LACS,NO_OF_TRADES,DELIV_QTY,DELIV_PER\n"
        "GOODSTK,EQ,04-Dec-2026,100.00,101.00,108.00,100.00,106.00,200000,2100,5000,100000,50.0\n"
        "BADHIGH,EQ,04-Dec-2026,100.00,101.00,95.00,102.00,100.00,200000,2100,5000,100000,50.0\n"
        "ZEROCLS,EQ,04-Dec-2026,100.00,100.00,100.00,0.00,0.00,200000,2100,5000,100000,50.0\n",
        encoding="utf-8",
    )
    (run_dir / "bse_data" / "announcements" / "announcements.json").write_text(
        json.dumps([{"NEWSID": "EMPTY_1", "SCRIP_CD": "500325", "HEADLINE": "   "}]),
        encoding="utf-8",
    )

    staged = load_staged_session_data(staging_root=staging, ingest_job="ingest-eod", session_date="2026-12-04")
    movers = staged.build_market_mover_entries()
    assert [m.ticker for m in movers] == ["GOODSTK"]

    res = run_discovery_triage(staged, session_date="2026-12-04", run_id="RUN_BAD")
    assert res.accounting.raw_items == 0
    assert res.accounting.unique_items == 0


def test_smoke_weekend_and_holiday_fail_closed_in_pipeline_evening(tmp_path: Path) -> None:
    """Saturday 2026-12-05 and Christmas 2026-12-25 must freeze clean non-trading reports with zero decisions."""
    for non_trading_date in ("2026-12-05", "2026-12-25"):
        sub = tmp_path / non_trading_date
        rc = _run_formal_pipeline_job(
            "pipeline-evening",
            non_trading_date,
            watermark_ledger=WatermarkLedger(sub / "watermarks.jsonl"),
            frozen_storage=LocalFilesystemStorage(sub / "frozen"),
            pdf_storage=LocalPdfStorage(sub / "pdf"),
            outcome_ledger=OutcomeLedger(sub / "outcomes.jsonl"),
            failure_ledger=FailureLedger(sub / "failures.jsonl"),
            weekly_ledger=WeeklyReviewLedger(sub / "weekly.jsonl"),
            staging_dir=sub / "staging",
        )
        assert rc == 0
        frozen_files = [
            p for p in (sub / "frozen").glob("TITAN_V3.0_*.json")
            if not p.name.endswith(".freeze_receipt.json")
        ]
        rep = TitanRunReport.model_validate_json(frozen_files[0].read_text(encoding="utf-8"))
        assert rep.calendar_gate.is_trading_day is False
        assert len(rep.headline_decisions) == 0
        assert len(rep.flagged_decisions) == 0
