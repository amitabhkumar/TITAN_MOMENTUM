"""Acceptance tests for the unified SOP V3.0 ingestion orchestrator."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest

from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ingest.nse_reports import IST
from titan.ingest.orchestrator import POSTMARKET_AWAITING_EOD_FEEDS, run_ingest_job
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus


def test_ingest_eod_isolated_failure_does_not_abort_remaining_feeds(tmp_path: Path) -> None:
    wl = WatermarkLedger(tmp_path / "watermarks.jsonl")
    cb = NineRouteCoverageBuilder("2026-12-04T21:45:00+05:30")
    calls: list[str] = []

    def ok_step(name: str):
        def _fn(out: Path) -> dict:
            calls.append(name)
            return {"status": "COMPLETE", "dir": str(out)}
        return _fn

    def boom(_out: Path) -> dict:
        calls.append("bse_bhavcopy")
        raise RuntimeError("Simulated BSE timeout")

    summary = run_ingest_job(
        "ingest-eod",
        explicit_date="2026-12-04",
        staging_root=tmp_path / "staging",
        watermark_ledger=wl,
        coverage_builder=cb,
        now_ist=datetime(2026, 12, 4, 20, 45, tzinfo=IST),
        connectors_override={
            "nse_market_data": ok_step("nse_market_data"),
            "nse_reports": ok_step("nse_reports"),
            "nse_deals": ok_step("nse_deals"),
            "bse_bhavcopy": boom,
            "bse_data": ok_step("bse_data"),
            "reference_data": ok_step("reference_data"),
        },
    )

    assert summary["status"] == "PARTIAL"
    assert calls == [
        "nse_market_data",
        "nse_reports",
        "nse_deals",
        "bse_bhavcopy",
        "bse_data",
        "reference_data",
    ]
    assert summary["steps"]["bse_bhavcopy"]["ok"] is False
    assert summary["steps"]["reference_data"]["ok"] is True
    assert wl.load_latest_by_source()["BSE_BHAVCOPY_EOD"].status == RouteStatus.UNAVAILABLE
    assert (tmp_path / "staging" / "ingest-eod" / "2026-12-04" / "ingest_summary.json").exists()


def test_ingest_postmarket_stays_preliminary_and_keeps_eod_watermarks_fail_closed(tmp_path: Path) -> None:
    wl = WatermarkLedger(tmp_path / "watermarks.jsonl")
    # Seed prior day's successful EOD watermark to prove post-market never overwrites it
    prior_ts = "2026-12-03T21:15:00+05:30"
    wl.record_attempt(
        "NSE_BHAVCOPY_EOD",
        status=RouteStatus.DONE,
        new_covered_through_ist=prior_ts,
        attempted_at_ist=prior_ts,
    )
    cb = NineRouteCoverageBuilder("2026-12-04T16:18:00+05:30")

    summary = run_ingest_job(
        "ingest-postmarket",
        explicit_date="2026-12-04",
        staging_root=tmp_path / "staging",
        watermark_ledger=wl,
        coverage_builder=cb,
        now_ist=datetime(2026, 12, 4, 16, 2, tzinfo=IST),
        connectors_override={
            "bse_postmarket_snapshots": lambda _d: {"status": "COMPLETE"},
        },
    )

    assert summary["status"] == "PRELIMINARY"
    wms = wl.load_latest_by_source()
    for feed in POSTMARKET_AWAITING_EOD_FEEDS:
        assert wms[feed].status == RouteStatus.UNAVAILABLE
    assert wms["NSE_BHAVCOPY_EOD"].last_successful_coverage == prior_ts


@pytest.mark.parametrize("job,expected_steps", [
    ("ingest-morning", ["nse_reports", "nse_deals", "bse_data", "reference_data"]),
    ("ingest-weekly", ["reference_data", "bse_weekly", "nse_reports"]),
])
def test_ingest_morning_and_weekly_complete(tmp_path: Path, job: str, expected_steps: list[str]) -> None:
    wl = WatermarkLedger(tmp_path / "watermarks.jsonl")
    overrides = {s: (lambda _d: {"status": "COMPLETE"}) for s in expected_steps}
    summary = run_ingest_job(
        job,
        explicit_date="2026-12-04",
        staging_root=tmp_path / "staging",
        watermark_ledger=wl,
        now_ist=datetime(2026, 12, 5, 7, 0, tzinfo=IST),
        connectors_override=overrides,
    )
    assert summary["status"] == "COMPLETE"
    assert list(summary["steps"].keys()) == expected_steps
