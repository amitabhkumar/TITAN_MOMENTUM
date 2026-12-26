import hashlib
import json
from datetime import datetime

import pytest

from tests.test_cli_pipeline_e2e import _seed_staged_eod
from titan.common.calendar_gate import evaluate_calendar_gate
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.outcomes.failures import FailureLedger
from titan.outcomes.reconcile import OutcomeLedger
from titan.pipeline.digest_exporter import RECALL_SUMMARY_FILENAME, export_sop_v3_processed_artifacts
from titan.pipeline.staged_loader import load_staged_session_data
from titan.schemas.sop_v3_models import (
    FreezeRecord, JsonFreezeState, ReportCompleteness, RunMode, TitanRunReport, UniqueItemAccounting,
)


@pytest.mark.parametrize("mode", [RunMode.EVENING_DISCOVERY, RunMode.POST_MARKET_REVIEW])
def test_closed_digest_dates_evidence_and_keeps_only_earlier_outcomes(tmp_path, mode):
    friday, saturday, monday = "2026-12-04", "2026-12-05", "2026-12-07"
    gate = evaluate_calendar_gate(mode, saturday)
    routes = NineRouteCoverageBuilder(default_window=gate.cutoff_time_ist).build_matrix()
    report = TitanRunReport(
        run_id="closure", mode=mode, calendar_gate=gate, watermarks=[], routes_coverage=routes,
        completeness=ReportCompleteness.PRELIMINARY,
        accounting=UniqueItemAccounting(raw_items=0, unique_items=0, routine_items=0, assessed_items=0,
                                       pending_items=0, candidate_signals_separate=0),
        freeze_record=FreezeRecord(artifact_basename=f"TITAN_V3.0_{saturday}_{mode.value}_RUN-CLOSED",
                                   json_state=JsonFreezeState.UNVERIFIED, durably_frozen=False),
    )
    staging = tmp_path / "staging"
    staged = None
    if mode == RunMode.EVENING_DISCOVERY:
        _seed_staged_eod(staging, friday)
        staged = load_staged_session_data(staging_root=staging, ingest_job="ingest-eod", session_date=friday)
    processed = tmp_path / "processed"
    processed.mkdir()
    (processed / RECALL_SUMMARY_FILENAME).write_text(json.dumps({
        "latest_postmarket_recall": {"session_date": friday},
        "rolling_sessions_history": [{"session_date": day} for day in (friday, saturday, monday)],
    }))

    from datetime import datetime
    from titan.freeze.freezer import LocalFilesystemStorage, freeze_and_verify_report
    report, _ = freeze_and_verify_report(report, storage=LocalFilesystemStorage(tmp_path / "fixture_frozen"))
    assert report.freeze_record.durably_frozen
    digest_path, recall_path = export_sop_v3_processed_artifacts(
        observed_cutoff=datetime.fromisoformat(report.calendar_gate.cutoff_time_ist),
        processed_dir=processed, report=report, staged_data=staged, staging_dir=staging,
        outcome_ledger=OutcomeLedger(tmp_path / "outcomes"), failure_ledger=FailureLedger(tmp_path / "failures"),
    )
    digest = json.loads(digest_path.read_text())
    closure = digest["run_metadata"]["market_closure"]
    assert closure["issue_date"] == saturday
    assert closure["last_completed_normal_session"] == friday
    assert closure["outcome_status"] == "NO_TRADING_SESSION"
    assert digest["routes_coverage"] == [r.model_dump() for r in routes]
    if mode == RunMode.EVENING_DISCOVERY:
        assert digest["incoming_evidence"]["bse_announcements"]["acquisition"]["status"] == "UNAVAILABLE"
        assert closure["target_trading_session"] == monday
        assert closure["observed_price_session_dates"] == {"nse_equity": [friday], "bse_equity": [friday], "nse_indices": []}
        # This one-day fixture has no independently checked adjustment history.
        assert closure["comparison"]["status"] == "Withheld"
        assert digest["market_movers"]["top_gainers"] == []
        assert digest["market_movers"]["top_losers"] == []
        assert digest["market_movers"]["eligible_unique_equities"] == 0
    else:
        assert not any(closure["observed_price_session_dates"].values())
    recall = json.loads(recall_path.read_text())
    assert recall["recall_status"] == "NO_TRADING_SESSION"
    assert recall["latest_postmarket_recall"] == {"session_date": friday}
    assert recall["rolling_sessions_history"] == [{"session_date": friday}]


def test_closed_announcements_separate_unknown_zero_untimed_and_late_filings(tmp_path):
    day = "2026-12-06"
    cutoff = datetime.fromisoformat(day + "T22:00:00+05:30")
    directory = tmp_path / "ingest-eod" / day / "bse_data/announcements"
    directory.mkdir(parents=True)
    manifest = directory / "manifest.json"

    def load():
        return load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-eod", session_date=day,
                                        closed_session_cutoff=cutoff)

    assert load().bse_announcement_evidence["source_rows"] is None
    receipt = {"status": "VALIDATED_DATED_RECORDS", "requested_report_date": day,
               "expected_rows": 0, "captured_unique_rows": 0, "exports": []}
    manifest.write_text(json.dumps(receipt))
    assert load().bse_announcement_evidence["status"] == "VERIFIED_ZERO"
    data_file = directory / "announcements.json"
    body = json.dumps([{"NEWS_DT": day + t} for t in ["T22:00:00", "T22:00:01", ""]]).encode()
    data_file.write_bytes(body)
    receipt.update(expected_rows=3, captured_unique_rows=3, exports=[{"files": [
        {"file": data_file.name, "sha256": hashlib.sha256(body).hexdigest()}
    ]}])
    manifest.write_text(json.dumps(receipt))
    result = load()
    assert len(result.bse_announcements) == 1
    evidence = result.bse_announcement_evidence
    assert (evidence["status"], evidence["source_rows"]) == ("PARTIAL", 3)
    assert evidence["excluded_unknown_time"] == evidence["excluded_after_cutoff"] == evidence["public_by_cutoff"] == 1
    data_file.write_bytes(b"[]")
    evidence = load().bse_announcement_evidence
    assert evidence["status"] == "UNAVAILABLE" and "checksum" in evidence["reason"]
