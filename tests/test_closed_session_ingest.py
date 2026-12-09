from datetime import datetime
from unittest.mock import MagicMock

import pytest
from playwright import sync_api

from titan.ingest import bse_data
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ingest.orchestrator import run_ingest_job
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus


ANN = "BSE_CORPORATE_ANNOUNCEMENTS"
CA = "BSE_WEEKLY_CORPORATE_ACTIONS"


def fake_source(monkeypatch, clock, denied=False):
    browser = MagicMock()
    context = browser.return_value.__enter__.return_value.chromium.launch.return_value.new_context.return_value
    home = context.new_page.return_value
    home.goto.return_value.status = 403 if denied else 200
    home.locator.return_value.inner_text.return_value = "BSE"
    monkeypatch.setattr(sync_api, "sync_playwright", browser)
    monkeypatch.setattr(bse_data, "now", clock.isoformat)
    calls = []

    def collect(context, dataset, target, output, from_date=None):
        calls.append((dataset, from_date, target))
        return {
            "dataset": dataset, "started_at": clock.isoformat(),
            "status": "VALIDATED_DATED_RECORDS", "captured_unique_rows": 0,
            "requests": [{"http_status": 200, "retrieved_at": clock.isoformat()}],
        }

    monkeypatch.setattr(bse_data, "collect_one", collect)
    return calls


@pytest.mark.parametrize(("job", "day", "previous"), [
    ("ingest-eod", 12, "2026-12-11"),
    ("ingest-eod", 13, "2026-12-11"),
    ("ingest-morning", 25, "2026-12-24"),  # Friday exchange holiday
])
def test_closed_scan_collects_only_disclosures(tmp_path, monkeypatch, job, day, previous):
    clock = datetime(2026, 12, day, 8 if job == "ingest-morning" else 21, tzinfo=bse_data.IST)
    today = clock.date().isoformat()
    ledger = WatermarkLedger(tmp_path / "watermarks.jsonl")
    coverage = NineRouteCoverageBuilder(today)
    calls = fake_source(monkeypatch, clock)
    result = run_ingest_job(job, now_ist=clock, is_trading_day=False, staging_root=tmp_path,
                            watermark_ledger=ledger, coverage_builder=coverage)

    assert list(result["steps"]) == ["bse_data"]
    assert result["status"] == "PRELIMINARY"
    assert calls == [("announcements", previous, today), ("corporate_actions", None, today)]
    assert set(ledger.load_latest_by_source()) == {ANN, CA}
    assert ledger.load_latest_by_source()[ANN].last_successful_coverage == clock.isoformat()
    for route in coverage.build_matrix():
        if route.route_id in (5, 9):
            assert route.status == RouteStatus.PARTIAL
            assert "first response received" in route.window
        else:
            assert route.status == RouteStatus.UNAVAILABLE


def test_historical_closure_clamps_end_and_retains_live_watermark(tmp_path, monkeypatch):
    clock = datetime(2026, 12, 14, 9, tzinfo=bse_data.IST)
    calls = fake_source(monkeypatch, clock)
    ledger = WatermarkLedger(tmp_path / "watermarks.jsonl")
    prior = "2026-12-08T00:15:00+05:30"
    ledger.record_attempt(ANN, status=RouteStatus.DONE, new_covered_through_ist=prior)
    coverage = NineRouteCoverageBuilder(clock.isoformat())
    result = run_ingest_job("ingest-eod", explicit_date="2026-12-12", now_ist=clock,
                            is_trading_day=False, staging_root=tmp_path,
                            watermark_ledger=ledger, coverage_builder=coverage)

    assert calls == [("announcements", "2026-12-07", "2026-12-12")]
    assert result["steps"]["bse_data"]["manifest"]["date_plan"]["historical_replay"]
    assert set(ledger.load_latest_by_source()) == {ANN}
    assert ledger.load_latest_by_source()[ANN].last_successful_coverage == prior
    assert "retrospective" in coverage.build_matrix()[4].window


def test_closed_session_access_denial_cannot_claim_zero_or_advance(tmp_path, monkeypatch):
    clock = datetime(2026, 12, 12, 21, tzinfo=bse_data.IST)
    calls = fake_source(monkeypatch, clock, denied=True)
    ledger = WatermarkLedger(tmp_path / "watermarks.jsonl")
    coverage = NineRouteCoverageBuilder(clock.isoformat())
    result = run_ingest_job("ingest-eod", now_ist=clock, is_trading_day=False, staging_root=tmp_path,
                            watermark_ledger=ledger, coverage_builder=coverage)

    assert calls == []
    assert result["status"] == "PARTIAL_OR_BLOCKED"
    manifests = result["steps"]["bse_data"]["manifest"]["datasets"]
    assert {r["dataset"] for r in manifests} == {"announcements", "corporate_actions"}
    assert all(r["status"] == "ACCESS_BLOCKED" and "captured_unique_rows" not in r for r in manifests)
    assert all(r.status == RouteStatus.UNAVAILABLE for r in coverage.build_matrix())
    assert all(w.last_successful_coverage == "NONE" for w in ledger.load_latest_by_source().values())


def test_closed_postmarket_skips_price_collection_and_eod_watermarks(tmp_path):
    clock = datetime(2026, 12, 25, 16, tzinfo=bse_data.IST)
    ledger = WatermarkLedger(tmp_path / "watermarks.jsonl")
    result = run_ingest_job("ingest-postmarket", is_trading_day=False, now_ist=clock,
                            staging_root=tmp_path, watermark_ledger=ledger)
    assert result["status"] == "NO_SESSION"
    assert result["steps"] == {} and "awaiting_eod_feeds" not in result
    assert not ledger.load_latest_by_source()


@pytest.mark.parametrize(("day", "datasets", "message"), [
    ("2026-12-09", ["announcements"], "non-trading"),
    ("2026-12-12", ["announcements"], "Future"),
    ("2026-12-06", ["corporate_actions"], "dated disclosures"),
    ("2026-12-06", ["delivery"], "dated disclosures"),
])
def test_closure_mode_cannot_enable_prices_or_later_snapshots(tmp_path, day, datasets, message):
    clock = datetime(2026, 12, 9, 8, tzinfo=bse_data.IST)
    with pytest.raises(ValueError, match=message):
        bse_data.run_bse_data_ingest(datasets=datasets, explicit_date=day, now_ist=clock,
                                     closure_disclosures=True, output_dir=tmp_path)


def test_chromium_bootstrap_failure_records_every_attempted_feed(tmp_path, monkeypatch):
    clock = datetime(2026, 12, 25, 8, tzinfo=bse_data.IST)
    browser = MagicMock(side_effect=RuntimeError("Chromium unavailable"))
    monkeypatch.setattr(sync_api, "sync_playwright", browser)
    ledger = WatermarkLedger(tmp_path / "watermarks.jsonl")
    result = run_ingest_job("ingest-morning", now_ist=clock, is_trading_day=False,
                            staging_root=tmp_path, watermark_ledger=ledger)
    assert result["status"] == "PARTIAL_OR_BLOCKED"
    assert result["steps"]["bse_data"]["status"] == "FAILED"
    assert set(ledger.load_latest_by_source()) == {ANN, CA}
    assert all(w.status == RouteStatus.UNAVAILABLE for w in ledger.load_latest_by_source().values())


@pytest.mark.parametrize("explicit_date", [None, "2026-12-12"])
def test_current_saturday_weekly_preserves_live_plan_and_last_eligible_dates(tmp_path, monkeypatch, explicit_date):
    from titan.ingest import nse_reports, reference_data

    clock = datetime(2026, 12, 12, 14, tzinfo=bse_data.IST)
    dates = {}
    def bse(**kwargs):
        dates["bse"] = bse_data.dataset_dates(kwargs["now_ist"], kwargs["explicit_date"])
        return {"status": "COMPLETE"}

    def reports(**kwargs):
        dates["nse"] = nse_reports.select_date(kwargs["now_ist"], kwargs["explicit_date"])[0].isoformat()
        return {"status": "COMPLETE"}

    monkeypatch.setattr(bse_data, "run_bse_data_ingest", bse)
    monkeypatch.setattr(nse_reports, "fetch_nse_all_reports", reports)
    monkeypatch.setattr(reference_data, "run_reference_data_ingest", lambda **kw: {"status": "COMPLETE"})
    result = run_ingest_job("ingest-weekly", explicit_date=explicit_date, now_ist=clock,
                            is_trading_day=False, staging_root=tmp_path,
                            watermark_ledger=WatermarkLedger(tmp_path / "watermarks"))
    assert result["status"] == "COMPLETE"
    assert set(result["steps"]) == {"reference_data", "bse_weekly", "nse_reports"}
    assert dates["nse"] == dates["bse"]["eod_date"] == "2026-12-11"
    assert dates["bse"]["event_date"] == "2026-12-12"


def test_explicit_historical_weekly_skips_live_snapshots(tmp_path):
    result = run_ingest_job("ingest-weekly", explicit_date="2026-12-12", is_trading_day=False,
                            now_ist=datetime(2026, 12, 15, 9, tzinfo=bse_data.IST),
                            staging_root=tmp_path, watermark_ledger=WatermarkLedger(tmp_path / "watermarks"))
    assert result["status"] == "UNAVAILABLE" and result["steps"] == {}


@pytest.mark.parametrize("fault", [None, "after_cutoff", "later_day", "tampered", "stale_file"])
def test_closed_corporate_actions_require_current_checked_snapshot_and_reach_digest(tmp_path, fault):
    import hashlib
    import json
    from datetime import timedelta
    from tests.pdf_storage import DriveLinkPdfStorage
    from titan.cli import _run_formal_pipeline_job
    from titan.freeze.freezer import LocalFilesystemStorage
    from titan.outcomes.failures import FailureLedger
    from titan.outcomes.reconcile import OutcomeLedger
    from titan.pipeline.digest_exporter import DIGEST_FILENAME
    from titan.pipeline.weekly import WeeklyReviewLedger

    day = "2026-12-05"
    start = datetime.fromisoformat(day).date()
    staging = tmp_path / "staging"
    run = staging / "ingest-eod" / day
    folder = run / "bse_data" / "corporate_actions"
    folder.mkdir(parents=True)
    raw_file = folder / "corporate_actions_window.json"
    rows = [
        {"exdate": "20261204", "scrip_code": 1, "Purpose": "Earlier dividend"},
        {"exdate": "20261207", "scrip_code": 2, "Purpose": "Dividend"},
    ]
    raw = json.dumps({"Table": rows}).encode()
    raw_file.write_bytes(raw if fault != "tampered" else b"{}")
    stamp = {"after_cutoff": day + "T23:59:00+05:30", "later_day": "2026-12-06T07:01:00+05:30"}.get(
        fault, day + "T20:00:00+05:30")
    record = {
        "dataset": "corporate_actions", "status": "VALIDATED_DATED_RECORDS", "requested_report_date": day,
        "window_dates_match": True, "requests": [{"retrieved_at": stamp, "http_status": 200,
        "file": raw_file.name, "url": "https://api.bseindia.com/DefaultData/w",
        "sha256": hashlib.sha256(raw).hexdigest()}], "exports": [{"rows": len(rows)}],
        "requested_action_window": {"from": (start - timedelta(days=370)).isoformat(),
                                    "to": (start + timedelta(days=30)).isoformat(), "field": "Ex Date"},
    }
    records = [] if fault == "stale_file" else [record]
    (run / "ingest_summary.json").write_text(json.dumps({
        "is_trading_day": False, "date_tag": day, "steps": {"bse_data": {"manifest": {"datasets": records}}}}))
    rc = _run_formal_pipeline_job("pipeline-evening", day, watermark_ledger=WatermarkLedger(tmp_path / "watermarks"),
                                  frozen_storage=LocalFilesystemStorage(tmp_path / "frozen"),
                                  pdf_storage=DriveLinkPdfStorage(tmp_path / "pdf"), staging_dir=staging,
                                  outcome_ledger=OutcomeLedger(tmp_path / "outcomes"),
                                  failure_ledger=FailureLedger(tmp_path / "failures"),
                                  weekly_ledger=WeeklyReviewLedger(tmp_path / "weekly"))
    assert rc == 0
    digest = json.loads((tmp_path / "processed" / DIGEST_FILENAME).read_bytes())
    actions = digest["incoming_evidence"]["corporate_actions"]
    if fault:
        assert actions["status"] == "Unavailable" and actions["total_count"] is None
        assert actions["rows"] == []
    else:
        assert actions["status"] == "Available" and actions["source_rows"] == 2
        assert actions["total_count"] == 1
        assert actions["rows"] == [{"scrip_code": "2", "ex_date": "2026-12-07", "purpose": "Dividend"}]


@pytest.mark.parametrize("explicit_date,prior,wanted_from,expected_status", [
    (None, "2026-12-02T00:15:00+05:30", "2026-12-01", RouteStatus.DONE),
    (None, "2025-12-03T08:15:00+05:30", "2026-01-01", RouteStatus.PARTIAL),
    ("2026-12-04", "2026-12-02T09:00:00+05:30", "2026-12-04", RouteStatus.PARTIAL),
])
def test_open_day_bse_disclosures_recover_gaps_but_never_advance_on_replay(
        tmp_path, monkeypatch, explicit_date, prior, wanted_from, expected_status):
    clock = datetime(2026, 12, 9, 8, tzinfo=bse_data.IST)
    calls = fake_source(monkeypatch, clock)
    ledger = WatermarkLedger(tmp_path / "watermarks.jsonl")
    ledger.record_attempt(ANN, status=RouteStatus.DONE, new_covered_through_ist=prior)
    manifest = bse_data.run_bse_data_ingest(
        datasets=["announcements"], explicit_date=explicit_date, now_ist=clock,
        output_dir=tmp_path, watermark_ledger=ledger,
    )
    assert calls == [("announcements", wanted_from, explicit_date or clock.date().isoformat())]
    latest = ledger.load_latest_by_source()[ANN]
    assert latest.status == expected_status
    assert latest.last_successful_coverage == (clock.isoformat() if expected_status == RouteStatus.DONE else prior)
    assert manifest["date_plan"]["historical_replay"] == bool(explicit_date)
