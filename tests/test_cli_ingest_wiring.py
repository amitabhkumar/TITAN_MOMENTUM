"""Acceptance tests for CLI <-> Orchestrator <-> Pipeline staging & SOP-04 coverage handoff."""
from __future__ import annotations

import json
from pathlib import Path

from titan.cli import _run_formal_pipeline_job, _run_ingest_job
from titan.freeze.freezer import LocalFilesystemStorage
from titan.ledger.watermarks import WatermarkLedger
from titan.outcomes.failures import FailureLedger
from titan.outcomes.reconcile import OutcomeLedger
from titan.pipeline.weekly import WeeklyReviewLedger
from tests.pdf_storage import DriveLinkPdfStorage
from titan.schemas.sop_v3_models import ReportCompleteness, RouteStatus, TitanRunReport


def test_cli_ingest_postmarket_handoff_to_preliminary_pipeline(tmp_path: Path) -> None:
    wl = WatermarkLedger(tmp_path / "watermarks.jsonl")
    staging = tmp_path / "staging"

    # 1. Run ingest-postmarket on a valid trading day (2026-12-04 Fri)
    rc_ing = _run_ingest_job(
        "ingest-postmarket",
        "2026-12-04",
        watermark_ledger=wl,
        staging_dir=staging,
        connectors_override={
            "bse_postmarket_snapshots": lambda _d: {"status": "COMPLETE"},
        },
    )
    assert rc_ing == 0
    cov_path = staging / "ingest-postmarket" / "2026-12-04" / "routes_coverage.json"
    assert cov_path.exists()

    # 2. Run paired pipeline-postmarket and confirm SOP-04 locks PRELIMINARY + freezes JSON + links PDF
    frozen = LocalFilesystemStorage(tmp_path / "frozen")
    pdfs = DriveLinkPdfStorage(tmp_path / "pdf")
    rc_pipe = _run_formal_pipeline_job(
        "pipeline-postmarket",
        "2026-12-04",
        watermark_ledger=wl,
        frozen_storage=frozen,
        pdf_storage=pdfs,
        outcome_ledger=OutcomeLedger(tmp_path / "outcomes.jsonl"),
        failure_ledger=FailureLedger(tmp_path / "failures.jsonl"),
        weekly_ledger=WeeklyReviewLedger(tmp_path / "weekly.jsonl"),
        staging_dir=staging,
    )
    assert rc_pipe == 0

    frozen_files = [
        p for p in (tmp_path / "frozen").glob("TITAN_V3.0_*.json")
        if not p.name.endswith(".freeze_receipt.json")
    ]
    assert len(frozen_files) == 1
    rep = TitanRunReport.model_validate_json(frozen_files[0].read_text(encoding="utf-8"))
    assert rep.completeness == ReportCompleteness.PRELIMINARY
    assert any(r.status == RouteStatus.UNAVAILABLE for r in rep.routes_coverage)


def test_cli_ingest_holiday_collects_disclosures_and_leaves_price_watermarks_clean(tmp_path: Path) -> None:
    wl = WatermarkLedger(tmp_path / "watermarks.jsonl")
    called = []

    rc = _run_ingest_job(
        "ingest-eod",
        "2026-12-25",  # Christmas holiday
        watermark_ledger=wl,
        staging_dir=tmp_path / "staging",
        connectors_override={
            "bse_data": lambda _d: (called.append("bse_disclosures") or {"status": "COMPLETE"}),
            "nse_market_data": lambda _d: (called.append("nse_prices") or {"status": "COMPLETE"}),
        },
    )
    assert rc == 0
    assert called == ["bse_disclosures"]
    assert "NSE_BHAVCOPY_EOD" not in wl.load_latest_by_source()


def test_single_source_of_truth_calendar_agreement_across_all_modules() -> None:
    """Guard against calendar drift between calendar_gate, nse_reports, and bse_data."""
    from datetime import date, datetime
    from titan.common.calendar_gate import evaluate_calendar_gate
    from titan.ingest.bse_data import dataset_dates
    from titan.ingest.nse_reports import HOLIDAYS, IST, SPECIAL, is_session
    from titan.schemas.sop_v3_models import RunMode

    # Every 2026 holiday must be non-trading in both calendar_gate and nse_reports
    assert "2026-12-25" in HOLIDAYS
    for h_iso in HOLIDAYS:
        gate = evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, h_iso)
        assert gate.is_trading_day is False, f"calendar_gate missed holiday {h_iso}"
        assert is_session(date.fromisoformat(h_iso)) is False, f"nse_reports missed holiday {h_iso}"

    # Verified special sessions must be eligible in both calendar_gate and nse_reports
    for s_iso in SPECIAL:
        gate = evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, s_iso)
        assert gate.is_trading_day is True, f"calendar_gate missed special session {s_iso}"
        assert is_session(date.fromisoformat(s_iso)) is True, f"nse_reports missed special session {s_iso}"

    # bse_data must load the exact same canonical JSON with SHA-256 provenance
    dp = dataset_dates(datetime(2026, 12, 4, 20, 45, tzinfo=IST))
    assert any(ev["file"] == "nse_bse_2026.json" for ev in dp["calendar_evidence"])
