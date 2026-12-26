from datetime import datetime
from unittest.mock import MagicMock

import pytest

from tests.pdf_storage import DriveLinkPdfStorage

from titan import cli
from titan.ingest.bse_data import dataset_dates
from titan.ingest.nse_reports import select_date


@pytest.fixture
def dispatch_with_drive(tmp_path, monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat("2026-12-09T07:25:00+05:30").astimezone(tz)

    monkeypatch.setattr(cli, "datetime", Clock)
    monkeypatch.setattr(cli.GDriveConfig, "from_env", lambda: MagicMock())
    for name in ("build_drive_service", "GoogleDriveClient", "GoogleDriveArtifactStorage", "GoogleDrivePdfStorage"):
        monkeypatch.setattr(cli, name, MagicMock())
    sync = MagicMock()
    monkeypatch.setattr(cli, "GoogleDriveStateSync", lambda *a, **kw: sync)
    ingest = MagicMock(return_value=0)
    pipeline = MagicMock(return_value=0)
    manual = MagicMock(return_value=0)
    monkeypatch.setattr(cli, "_run_ingest_job", ingest)
    monkeypatch.setattr(cli, "_run_formal_pipeline_job", pipeline)
    monkeypatch.setattr(cli, "_run_manual_command", manual)

    # This fixture stubs every job stage, including the post-sync sidecar.
    worker = MagicMock(return_value=True)
    monkeypatch.setattr("titan.ingest.filing_archive.after_sync", worker)

    def run(job, day):
        assert cli.dispatch(job, day, None, False, staging_dir=tmp_path / "staging") == 0
        sync.sync_up.assert_called_once_with()
        if job == "run-morning" and day is None:
            worker.assert_called_once()
        return sync.sync_down.call_args.kwargs, ingest, pipeline, manual

    run.worker = worker
    return run


def test_incomplete_sidecar_prevents_success(dispatch_with_drive):
    dispatch_with_drive.worker.return_value = False
    with pytest.raises(RuntimeError, match="Filing stage incomplete"):
        dispatch_with_drive("run-morning", None)
    dispatch_with_drive.worker.assert_called_once()


@pytest.mark.parametrize("job,day,session,cutoff,trading", [
    ("run-evening", "2026-12-08", "2026-12-08", "2026-12-08T22:00:00+05:30", True),
    ("pipeline-evening", "2026-12-08", "2026-12-08", "2026-12-08T22:00:00+05:30", True),
    ("run-morning", None, "2026-12-09", "2026-12-09T07:25:00+05:30", True),
    ("pipeline-morning", "2026-12-05", "2026-12-05", "2026-12-05T08:30:00+05:30", False),
    ("run-postmarket", "2026-12-08", "2026-12-08", "2026-12-08T16:30:00+05:30", True),
    ("pipeline-weekly", "2026-12-05", "2026-12-05", "2026-12-05T08:00:00+05:30", False),
    ("ingest-eod", None, "2026-12-09", "2026-12-09T07:25:00+05:30", True),
])
def test_cli_sync_uses_job_and_bounded_ist_cutoff(dispatch_with_drive, job, day, session, cutoff, trading):
    args, ingest, pipeline, _ = dispatch_with_drive(job, day)
    assert args == {"job": job, "session_date": session, "cutoff": datetime.fromisoformat(cutoff),
                    "is_trading_day": trading}
    if ingest.called:
        assert ingest.call_args.kwargs["now_ist"] == datetime.fromisoformat("2026-12-09T07:25:00+05:30")
    if job in cli.SEQUENTIAL_JOBS:
        ingest_job, pipeline_job = cli.SEQUENTIAL_JOBS[job]
        assert ingest.call_args.args[:2] == (ingest_job, day)
        assert pipeline.call_args.args[:2] == (pipeline_job, session)
    elif job.startswith("ingest-"):
        assert ingest.call_args.args[:2] == (job, day)
        pipeline.assert_not_called()
    else:
        assert pipeline.call_args.args[:2] == (job, session)
        ingest.assert_not_called()


@pytest.mark.parametrize("job,clock,override,start,end,eod,nse_status", [
    ("ingest-morning", "2026-12-09T07:22", None, "2026-12-08", "2026-12-09", "2026-12-08", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
    ("ingest-morning", "2026-12-09T07:22", "2026-12-09", "2026-12-09", "2026-12-09", "2026-12-09", "PENDING_PUBLICATION_WINDOW"),
    ("ingest-postmarket", "2026-12-09T16:03", None, "2026-12-08", "2026-12-09", "2026-12-08", None),
    ("ingest-weekly", "2026-12-12T07:00", None, "2026-12-11", "2026-12-12", "2026-12-11", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
    ("ingest-morning", "2026-12-14T07:22", None, "2026-12-11", "2026-12-14", "2026-12-11", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
    ("ingest-eod", "2026-12-09T21:00", "2026-12-07", "2026-12-07", "2026-12-07", "2026-12-07", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
])
def test_ingest_session_and_exchange_date_selection(
    monkeypatch, tmp_path, job, clock, override, start, end, eod, nse_status
):
    run_clock = datetime.fromisoformat(clock + "+05:30")

    def check_plan(job_name, *, explicit_date, now_ist, **kwargs):
        assert job_name == job
        assert explicit_date == override
        assert now_ist == run_clock
        dates = dataset_dates(now_ist, explicit_date)
        assert (dates["announcement_from_date"], dates["event_date"], dates["eod_date"]) == (start, end, eod)
        if nse_status:
            nse_day, eligibility = select_date(now_ist, explicit_date)
            assert (nse_day.isoformat(), eligibility) == (eod, nse_status)
        return {"status": "COMPLETE", "staging_dir": str(tmp_path)}

    monkeypatch.setattr(cli, "run_ingest_job", check_plan)
    ledger = cli.WatermarkLedger(tmp_path / "watermarks.jsonl")
    assert cli._run_ingest_job(job, override, now_ist=run_clock, watermark_ledger=ledger, staging_dir=tmp_path) == 0
    session = override or run_clock.date().isoformat()
    assert (tmp_path / job / session / "routes_coverage.json").is_file()


@pytest.mark.parametrize("delivery_mode", ["shared", "local", "failed"])
def test_bounded_weekly_distinguishes_unknown_delivery_and_confirmed_carry_forward(tmp_path, monkeypatch, delivery_mode):
    import json
    from titan.storage.frozen_history import FrozenHistory

    frozen = cli.LocalFilesystemStorage(tmp_path / "frozen")
    frozen.client = object()  # Exercise the compact Drive path with real local freeze + PDF output.
    linked = "TITAN_V3.0_2026-12-04_MORNING_SCAN_RUN1"
    saved = "TITAN_V3.0_2026-12-04_MORNING_SCAN_RUN2"
    unknown = "TITAN_V3.0_2026-12-04_MORNING_SCAN_RUN3"
    legacy = "TITAN_V3.0_2026-12-04_EVENING_DISCOVERY_RUN4"
    missing = cli.FreezeRecord(artifact_basename=unknown, json_state="Unverified", durably_frozen=False)
    delivered = cli.FreezeRecord(artifact_basename=linked, json_state="Verified", durably_frozen=True,
                                 pdf_state="Linked", pdf_link="https://drive.google.com/linked")
    saved_url = "https://drive.google.com/file/d/original-id/view"
    waiting = cli.FreezeRecord(artifact_basename=saved, json_state="Verified", durably_frozen=True, pdf_state="Saved",
                               pdf_file_id="original-id", pdf_link=saved_url, json_sha256="a" * 64)
    index = FrozenHistory(target_date="2026-12-05", freeze_records=[missing, delivered, waiting],
                          unindexed=[legacy], unknown_json=[unknown, legacy], unknown_pdf=[unknown, legacy])
    (frozen.base_dir / ".frozen_history.json").write_text(index.model_dump_json())
    delivery = MagicMock(wraps=cli.deliver_and_verify_pdf)
    monkeypatch.setattr(cli, "deliver_and_verify_pdf", delivery)
    monkeypatch.setattr(cli, "save_final_frozen_summary", lambda *args: True)
    weekly = cli.WeeklyReviewLedger(tmp_path / "weekly.jsonl")
    pdfs = cli.LocalPdfStorage(tmp_path / "pdf") if delivery_mode == "local" else DriveLinkPdfStorage(tmp_path / "pdf")
    if delivery_mode == "failed":
        from titan.render import pdf_delivery
        monkeypatch.setattr(pdf_delivery, "render_titan_report_pdf_bytes", MagicMock(side_effect=ValueError("fixture render failed")))
    rc = cli._run_formal_pipeline_job(
        "pipeline-weekly", index.target_date, frozen_storage=frozen, pdf_storage=pdfs,
        watermark_ledger=cli.WatermarkLedger(tmp_path / "watermarks.jsonl"), weekly_ledger=weekly,
        outcome_ledger=cli.OutcomeLedger(tmp_path / "outcomes.jsonl"), failure_ledger=cli.FailureLedger(tmp_path / "failures.jsonl"),
        staging_dir=tmp_path / "staging",
    )
    assert rc == (0 if delivery_mode == "shared" else 1)
    assert delivery.call_args.kwargs["carry_forward_ids"] == [linked, saved]
    review = json.loads((tmp_path / "weekly.jsonl").read_text())
    for scope in ("weekly_summary", "cumulative_summary"):
        assert review[scope]["unfrozen_artifacts_count"] == 0
        assert review[scope]["undelivered_pdfs_count"] == 1
        assert review[scope]["unindexed_freezes_count"] == 1
        assert review[scope]["unknown_json_count"] == 2 and review[scope]["unknown_pdf_count"] == 3
    digest = json.loads((tmp_path / "processed/sop_v3_latest_session_digest.json").read_text())
    assert digest["run_metadata"]["completeness"] == "PRELIMINARY"
    assert digest["frozen_history_coverage"]["unknown_pdf"] == [unknown, legacy, linked]
    assert digest["frozen_history_coverage"]["unverified_link_claims"] == [linked]
    assert "eod_history_restore" not in digest
    handoff = digest["pdf_delivery"]
    assert handoff["durably_frozen"] and handoff["json_state"] == "Verified"
    claimed, prior = handoff["carry_forward"]
    assert claimed["pdf_state"] == "Pending" and not claimed["pdf_link"]
    assert "PDF DELIVERY UNCONFIRMED" in handoff["candidate_response_footer"]
    assert prior["artifact_basename"] == prior["carry_forward_record_id"] == saved
    assert prior["ready_for_response"] and prior["reason"] and prior["pdf_file_id"] == "original-id"
    assert prior["pdf_link"] == saved_url and f"[{saved}.pdf]({saved_url})" in handoff["candidate_response_footer"]
    assert handoff["pdf_state"] == ("Failed" if delivery_mode == "failed" else "Saved")
    if delivery_mode == "shared":
        assert handoff["ready_for_response"] and handoff["pdf_link"] in handoff["candidate_response_footer"]
    else:
        assert not handoff["pdf_link"] and not handoff["ready_for_response"]
        assert f'PDF NOT DELIVERED. {handoff["reason"]}' in handoff["candidate_response_footer"]


def test_incomplete_target_cohort_withholds_recall_and_labels_archive_restore(tmp_path, monkeypatch):
    import json
    from tests.test_cli_pipeline_e2e import _seed_staged_eod
    from titan.storage.frozen_history import FrozenHistory

    day = "2026-12-04"
    staging = tmp_path / "staging"
    _seed_staged_eod(staging, day)
    frozen = cli.LocalFilesystemStorage(tmp_path / "frozen")
    frozen.client = object()
    missing = "TITAN_V3.0_2026-12-04_MORNING_SCAN_RUNA"
    (frozen.base_dir / ".frozen_history.json").write_text(FrozenHistory(target_date=day, missing_target=[missing]).model_dump_json())
    meta = {"job_session_date": day, "mode": "evening", "cutoff": day + "T20:00:00+05:30",
            "scope": "EOD archive restored before this run’s ingest or formal pipeline", "window": {"sessions": 2}}
    (tmp_path / "eod_history").mkdir()
    (tmp_path / "eod_history/.restore.json").write_text(json.dumps(meta))
    monkeypatch.setattr(cli, "save_final_frozen_summary", lambda *args: True)
    assert cli._run_formal_pipeline_job(
        "pipeline-evening", day, frozen_storage=frozen, pdf_storage=DriveLinkPdfStorage(tmp_path / "pdf"),
        watermark_ledger=cli.WatermarkLedger(tmp_path / "watermarks.jsonl"), weekly_ledger=cli.WeeklyReviewLedger(tmp_path / "weekly.jsonl"),
        outcome_ledger=cli.OutcomeLedger(tmp_path / "outcomes.jsonl"), failure_ledger=cli.FailureLedger(tmp_path / "failures.jsonl"),
        staging_dir=staging,
    ) == 0
    recall = json.loads((tmp_path / "processed/sop_v3_recall_summary.json").read_text())
    digest = json.loads((tmp_path / "processed/sop_v3_latest_session_digest.json").read_text())
    assert digest["eod_history_restore"] == meta
    assert digest["frozen_history_coverage"]["missing_target"] == [missing]
    assert recall["recall_status"] == "WITHHELD_INCOMPLETE_FROZEN_COHORT"
    assert recall["latest_postmarket_recall"] is None
    assert not (staging / "pipeline-postmarket" / day / "recall_report.json").exists()
    from titan.pipeline.digest_exporter import _matching_eod_restore
    [report_path] = [p for p in frozen.base_dir.glob("TITAN*.json") if not p.name.endswith(".freeze_receipt.json")]
    report = cli.TitanRunReport.model_validate_json(report_path.read_bytes())
    for invalid in ({"job_session_date": "2026-12-03"}, {"mode": "morning"}, {"cutoff": day + "T22:01:00+05:30"}):
        (tmp_path / "eod_history/.restore.json").write_text(json.dumps(meta | invalid))
        assert _matching_eod_restore(staging, report) is None
