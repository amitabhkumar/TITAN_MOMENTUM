"""Adversarial smoke tests for SOP V3.0 loopholes: overflow caps, restrictions, bad OHLCV, holidays."""
from __future__ import annotations

import hashlib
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
from titan.schemas.sop_v3_models import AccessLabel, ReportCompleteness, RouteStatus, TitanRunReport


def test_all_deals_survive_without_automatic_slots_or_directions(tmp_path: Path) -> None:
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

    assert not (res.headline_decisions or res.flagged_decisions or res.rejected_thesis_items)
    assert not res.developing_restriction_items
    assert res.accounting.unique_items == res.accounting.pending_items == 16
    assert res.accounting.assessed_items == 0
    assert len(res.candidates) == 16
    assert all(c.access_status.label == AccessLabel.UNKNOWN for c in res.candidates)
    assert all(p.direction == "Pending" and p.deal.side == "BUY" for p in res.pending_items)


def test_smoke_quarantined_ohlcv_and_malformed_announcements_fail_closed(tmp_path: Path) -> None:
    """Corrupted OHLCV bars (high < low, close <= 0) must be excluded from movers; blank announcements need review."""
    staging = tmp_path / "staging"
    run_dir = staging / "ingest-eod" / "2026-12-04"
    (run_dir / "nse_market_data").mkdir(parents=True)
    (run_dir / "bse_data" / "announcements").mkdir(parents=True)
    (run_dir / "reference_data").mkdir()
    (run_dir / "reference_data/EQUITY_L.csv").write_text(
        "SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE\n"
        + "".join(f"{sym},Company {i},EQ,01-JAN-2015,10,1,INE{i:03d}A01018,10\n"
                  for i, sym in enumerate(("GOODSTK", "BADHIGH", "ZEROCLS"))))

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
    assert res.accounting.raw_items == res.accounting.unique_items == res.accounting.pending_items == 1
    assert res.pending_items[0].source_record_id == "EMPTY_1"


def test_smoke_weekend_and_holiday_fail_closed_in_pipeline_evening(tmp_path: Path) -> None:
    """A blank staging directory can never establish that all sources were scanned."""
    for non_trading_date in ("2026-12-05", "2026-12-25"):
        sub = tmp_path / non_trading_date
        rc = _run_formal_pipeline_job(
            "pipeline-evening",
            non_trading_date,
            watermark_ledger=WatermarkLedger(sub / "watermarks.jsonl"),
            frozen_storage=LocalFilesystemStorage(sub / "frozen"),
            pdf_storage=DriveLinkPdfStorage(sub / "pdf"),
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
        assert rep.completeness == ReportCompleteness.PRELIMINARY
        assert all(r.status == RouteStatus.UNAVAILABLE for r in rep.routes_coverage)
        assert rep.momentum_scan is None
        assert len(rep.headline_decisions) == 0
        assert len(rep.flagged_decisions) == 0

def test_sunday_filing_reaches_evening_report_without_a_sunday_price_signal(tmp_path: Path) -> None:
    sunday = "2026-12-06"
    staging = tmp_path / "staging"
    step = staging / "ingest-eod" / sunday
    announcements = step / "bse_data" / "announcements"
    announcements.mkdir(parents=True)
    raw = json.dumps([{
        "NEWSID": "WEEKEND-ORDER", "SCRIP_CD": "500001",
        "NEWS_DT": sunday + "T15:00:00", "HEADLINE": "Receipt of a new order",
    }]).encode()
    (announcements / "announcements.json").write_bytes(raw)
    (announcements / "manifest.json").write_text(json.dumps({
        "dataset": "announcements", "requested_report_date": sunday,
        "expected_rows": 1, "captured_unique_rows": 1, "status": "VALIDATED_DATED_RECORDS",
        "exports": [{"files": [{"file": "announcements.json", "sha256": hashlib.sha256(raw).hexdigest()}]}],
    }))
    (step / "routes_coverage.json").write_text(json.dumps([{
        "route_id": 5, "status": "Partial", "source": "BSE announcements",
        "scope": "BSE corporate filings", "window": "2026-12-04 through 2026-12-06 at 21:00 IST",
    }]))
    frozen = tmp_path / "frozen"
    assert _run_formal_pipeline_job(
        "pipeline-evening", sunday, watermark_ledger=WatermarkLedger(tmp_path / "marks"),
        frozen_storage=LocalFilesystemStorage(frozen), pdf_storage=DriveLinkPdfStorage(tmp_path / "pdf"),
        outcome_ledger=OutcomeLedger(tmp_path / "outcomes"), failure_ledger=FailureLedger(tmp_path / "failures"),
        weekly_ledger=WeeklyReviewLedger(tmp_path / "weekly"), staging_dir=staging,
    ) == 0
    [report_path] = [p for p in frozen.glob("TITAN_V3.0_*.json") if not p.name.endswith(".freeze_receipt.json")]
    report = TitanRunReport.model_validate_json(report_path.read_bytes())
    assert report.accounting.unique_items == 1
    assert report.pending_items[0].event_summary == "Receipt of a new order"
    assert report.completeness == ReportCompleteness.PRELIMINARY
    assert report.routes_coverage[4].source == "BSE announcements"
    assert report.momentum_scan is None
    assert not (staging / "pipeline-evening" / sunday / "same_cutoff_baseline.json").exists()
    assert not (staging / "pipeline-postmarket" / sunday / "recall_report.json").exists()
