import hashlib
import json
from datetime import date

from titan.common.calendar_gate import evaluate_calendar_gate
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.schemas.sop_v3_models import (
    FreezeRecord, JsonFreezeState, PdfDeliveryState, RunMode, TitanRunReport, UniqueItemAccounting,
)
from titan.storage.frozen_history import load_frozen_history, save_final_frozen_summary, sync_frozen_history
from tests.test_reference_c import _sample_decision


class Drive:
    def __init__(self):
        self.folders = {"frozen": {}, "frozen_index": {}}
        self.reads = []

    def ensure_folder(self, name):
        return name

    def find_file(self, folder, name):
        return self.folders[folder].get(name)

    def list_files(self, folder):
        return list(self.folders[folder].values())

    def download_bytes(self, file_id):
        self.reads.append(file_id)
        folder, name = file_id.split("/", 1)
        return self.folders[folder][name]["raw"]

    def upsert_bytes(self, folder, name, raw, *, mimetype="", description=""):
        self.folders[folder][name] = dict(id=f"{folder}/{name}", name=name, raw=raw, description=description,
                                          md5Checksum=hashlib.md5(raw).hexdigest())


def seed(drive, day, run, mode=RunMode.EVENING_DISCOVERY):
    basename = f"TITAN_V3.0_{day}_{mode.value}_{run}"
    report = TitanRunReport(
        run_id=run, mode=mode, calendar_gate=evaluate_calendar_gate(mode, day),
        watermarks=[], routes_coverage=NineRouteCoverageBuilder(day).build_matrix(), completeness="PRELIMINARY",
        accounting=UniqueItemAccounting(raw_items=0, unique_items=0, assessed_items=0, routine_items=0,
                                        pending_items=0, candidate_signals_separate=0),
        freeze_record=FreezeRecord(artifact_basename=basename, json_state="Unverified", durably_frozen=False),
    )
    drive.upsert_bytes("frozen", basename + ".json", report.model_dump_json().encode())
    return report


def test_bounded_cold_bootstrap_preserves_parent_and_reports_overflow(tmp_path):
    drive = Drive()
    older = seed(drive, "2026-12-03", "RUN1")
    parent = seed(drive, "2026-12-04", "RUN2")
    same = [seed(drive, "2026-12-07", f"RUN{i}", RunMode.MORNING_SCAN) for i in range(3)]
    future = seed(drive, "2026-12-08", "RUN99")
    sync = dict(client=drive, frozen_folder_id="frozen", as_of_date=date(2026, 12, 7), limit=2)

    assert sync_frozen_history(**sync, frozen_dir=tmp_path / "one") == 2
    first = load_frozen_history(tmp_path / "one")
    assert first.parent_filename == parent.freeze_record.artifact_basename + ".json"
    assert first.missing_target == [s.freeze_record.artifact_basename for s in same[:2]]
    assert older.freeze_record.artifact_basename in first.unindexed
    assert future.freeze_record.artifact_basename not in first.unknown_pdf

    # Two more cold starts migrate the remaining target cohorts, without hiding older unresolved state.
    for folder in ("two", "three", "four"):
        assert sync_frozen_history(**sync, frozen_dir=tmp_path / folder) == 2
    migrated = load_frozen_history(tmp_path / "four")
    assert not migrated.unindexed and not migrated.missing_target
    assert len(migrated.freeze_records) == len(migrated.unknown_pdf) == 5
    drive.reads.clear()
    assert sync_frozen_history(**sync, frozen_dir=tmp_path / "four") == 0
    assert drive.reads == []  # metadata alone answers the cumulative query on a warm run


def test_final_record_bound_to_source_revision_and_stale_parent_cache(tmp_path):
    drive = Drive()
    report = seed(drive, "2026-12-07", "RUN2")
    name = report.freeze_record.artifact_basename + ".json"
    sync = dict(client=drive, frozen_folder_id="frozen", frozen_dir=tmp_path, as_of_date=date(2026, 12, 8))
    assert sync_frozen_history(**sync) == 1
    raw = (tmp_path / name).read_bytes()
    final = report.model_copy(update={"freeze_record": report.freeze_record.model_copy(update={
        "json_state": JsonFreezeState.VERIFIED, "durably_frozen": True, "json_file_id": "frozen/" + name,
        # The renderer can demonstrate Saved. A posted-response receipt alone advances it to Linked.
        "json_sha256": hashlib.sha256(raw).hexdigest(), "pdf_state": PdfDeliveryState.SAVED,
        "carry_forward_record_id": report.freeze_record.artifact_basename,
        "pdf_link": "https://example.test/pdf",
    })})
    assert save_final_frozen_summary(drive, tmp_path, final)
    failed_retry = final.model_copy(update={"freeze_record": final.freeze_record.model_copy(update={
        "pdf_state": PdfDeliveryState.FAILED, "pdf_failure_reason": "render failed during retry", "pdf_link": "",
    })})
    assert save_final_frozen_summary(drive, tmp_path, failed_retry)
    assert sync_frozen_history(**sync) == 0
    state = load_frozen_history(tmp_path)
    assert state.unknown_pdf == state.unknown_json == []
    assert state.freeze_records[0].pdf_state == PdfDeliveryState.SAVED
    assert state.freeze_records[0].carry_forward_record_id == report.freeze_record.artifact_basename

    # Drive corrected the source bytes in place. Cached validation and final delivery now refer to the old revision.
    corrected = json.loads(raw)
    corrected["calendar_gate"]["notes"] = "Replacement"
    drive.upsert_bytes("frozen", name, json.dumps(corrected).encode())
    assert not save_final_frozen_summary(drive, tmp_path, final)
    assert sync_frozen_history(**sync, limit=0) == 0
    assert load_frozen_history(tmp_path).parent_filename is None
    assert load_frozen_history(tmp_path).unindexed == [report.freeze_record.artifact_basename]
    assert sync_frozen_history(**sync, limit=1) == 1
    assert b"Replacement" in (tmp_path / name).read_bytes()


def test_receipts_unsafe_names_and_malformed_legacy_cannot_become_valid_history(tmp_path):
    drive = Drive()
    bad = "TITAN_V3.0_2026-12-07_MORNING_SCAN_BAD"
    for name in (bad + ".json", bad + ".freeze_receipt.json", "../../escape.json"):
        drive.upsert_bytes("frozen", name, b"{}")
    sync = dict(client=drive, frozen_folder_id="frozen", frozen_dir=tmp_path, as_of_date=date(2026, 12, 7))
    assert sync_frozen_history(**sync) == 1
    assert load_frozen_history(tmp_path).missing_target == [bad]
    drive.reads.clear()
    assert sync_frozen_history(**sync) == 0
    assert not drive.reads and load_frozen_history(tmp_path).unindexed == [bad]


def test_target_decisions_survive_zero_full_file_budget_and_old_cards_stay_on_drive(tmp_path):
    drive = Drive()
    for day, run in (("2026-12-03", "OLD"), ("2026-12-07", "MORNING1"), ("2026-12-07", "MORNING2")):
        report = seed(drive, day, run, RunMode.MORNING_SCAN)
        report.headline_decisions = [_sample_decision(decision_id="DEC-" + run)]
        drive.upsert_bytes("frozen", report.freeze_record.artifact_basename + ".json", report.model_dump_json().encode())
    sync = dict(client=drive, frozen_folder_id="frozen", as_of_date=date(2026, 12, 7))
    assert sync_frozen_history(**sync, frozen_dir=tmp_path / "first") == 3
    drive.reads.clear()
    cold = tmp_path / "cold"
    assert sync_frozen_history(**sync, frozen_dir=cold, limit=0) == 0
    state = load_frozen_history(cold)
    assert [x.decision_id for x in state.target_decisions] == ["DEC-MORNING1", "DEC-MORNING2"]
    assert not state.missing_target and len(drive.reads) == 2
    assert all(key.startswith("frozen_index/") for key in drive.reads)


def test_unavailable_full_report_and_index_cards_preserve_other_cohorts_within_cap(tmp_path, monkeypatch):
    drive = Drive()
    day = "2026-12-07"
    sync = dict(client=drive, frozen_folder_id="frozen", as_of_date=date.fromisoformat(day))
    for run in ("I1", "I2"):
        report = seed(drive, day, run, RunMode.MORNING_SCAN)
        report.headline_decisions = [_sample_decision(decision_id="DEC-" + run)]
        drive.upsert_bytes("frozen", report.freeze_record.artifact_basename + ".json", report.model_dump_json().encode())
    sync_frozen_history(**sync, frozen_dir=tmp_path / "initial")
    index_failure = next(row for row in drive.list_files("frozen_index")
                         if json.loads(row["description"])["basename"].endswith("_I1"))
    deferred, healthy, failure = [seed(drive, day, run, RunMode.MORNING_SCAN).freeze_record.artifact_basename
                                  for run in ("U1", "U2", "U3")]
    unavailable = {index_failure["id"], "frozen/" + failure + ".json"}
    reads = []
    download = drive.download_bytes

    def available_only(file_id):
        reads.append(file_id)
        if file_id in unavailable:
            raise OSError("Media unavailable")
        return download(file_id)

    monkeypatch.setattr(drive, "download_bytes", available_only)
    cold = tmp_path / "cold"
    assert sync_frozen_history(**sync, frozen_dir=cold, limit=2) == 1
    assert [p for p in reads if p.startswith("frozen/")] == ["frozen/" + s + ".json" for s in (failure, healthy)]
    state = load_frozen_history(cold)
    assert state.missing_target == sorted([json.loads(index_failure["description"])["basename"], failure, deferred])
    assert [d.decision_id for d in state.target_decisions] == ["DEC-I2"]
    assert not (cold / (failure + ".json")).exists()


def test_latest_intervening_evening_is_the_same_parent_on_drive_and_disk(tmp_path):
    from titan.pipeline.morning import resolve_parent_evening_run

    drive = Drive()
    local = tmp_path / "local"
    local.mkdir()
    for day, run in (
        ("2026-12-04", "FRIDAY"), ("2026-12-06", "RUN02"), ("2026-12-06", "RUN01"),
        ("2026-12-07", "MONDAY-EVENING"), ("2026-12-08", "FUTURE"),
    ):
        report = seed(drive, day, run)
        (local / (report.freeze_record.artifact_basename + ".json")).write_bytes(report.model_dump_json().encode())
    cold = tmp_path / "cold"
    assert sync_frozen_history(drive, frozen_folder_id="frozen", frozen_dir=cold, as_of_date=date(2026, 12, 7), limit=1) == 1
    state = load_frozen_history(cold)
    assert state.parent_filename == "TITAN_V3.0_2026-12-06_EVENING_DISCOVERY_RUN02.json"
    for folder, filenames in [(local, None), (cold, [state.parent_filename])]:
        result = resolve_parent_evening_run(expected_parent_date="2026-12-06", earliest_parent_date="2026-12-04",
                                            archive_dir=folder, archive_filenames=filenames)
        assert result.found and result.parent_run_id == "RUN02" and not result.continuity_warning


def test_unreadable_latest_closure_cannot_promote_older_cache_to_parent(tmp_path):
    from titan.pipeline.morning import resolve_parent_evening_run

    drive = Drive()
    friday = seed(drive, "2026-12-04", "FRIDAY")
    sunday = seed(drive, "2026-12-06", "SUNDAY")
    # The filename claims Sunday, while the persisted report identifies itself as Friday.
    drive.upsert_bytes("frozen", sunday.freeze_record.artifact_basename + ".json", friday.model_dump_json().encode())
    sync_frozen_history(drive, frozen_folder_id="frozen", frozen_dir=tmp_path, as_of_date=date(2026, 12, 7))
    assert load_frozen_history(tmp_path).parent_filename is None
    for authoritative in (None, []):
        result = resolve_parent_evening_run(expected_parent_date="2026-12-06", earliest_parent_date="2026-12-04",
                                            archive_dir=tmp_path, archive_filenames=authoritative)
        assert not result.found and result.continuity_warning


def test_previous_trading_evening_discloses_gap_if_no_closure_evening_exists():
    from titan.pipeline.morning import resolve_parent_evening_run

    friday = seed(Drive(), "2026-12-04", "FRIDAY")
    result = resolve_parent_evening_run(expected_parent_date="2026-12-06", earliest_parent_date="2026-12-04",
                                        candidate_reports=[friday])
    assert result.parent_session_date == "2026-12-04"
    assert "continuity gap" in result.continuity_warning
    assert not resolve_parent_evening_run(expected_parent_date="2026-12-07", earliest_parent_date="2026-12-07",
                                          candidate_reports=[friday]).found


def test_morning_cutoff_checks_verified_receipt_time_and_bytes_on_drive_and_disk(tmp_path):
    from datetime import datetime
    from titan.pipeline.morning import resolve_parent_evening_run

    cutoff = datetime.fromisoformat("2026-12-07T07:20:00+05:30")
    for case in ("verified", "late_receipt", "late_issue", "missing", "wrong_bytes", "wrong_file"):
        drive = Drive()
        local = tmp_path / case
        local.mkdir()
        seed(drive, "2026-12-04", "FRIDAY")
        report = seed(drive, "2026-12-06", "SUN")
        stem = report.freeze_record.artifact_basename
        issued = "2026-12-07T07:21:00+05:30" if case == "late_issue" else "2026-12-06T21:54:00+05:30"
        verified = "2026-12-07T07:22:00+05:30" if case.startswith("late") else "2026-12-06T21:55:00+05:30"
        report.freeze_record.issued_at_ist = issued
        raw = report.model_dump_json().encode()
        path = local / (stem + ".json")
        path.write_bytes(raw)
        drive.upsert_bytes("frozen", path.name, raw)
        if case != "missing":
            for source in ("drive", "local"):
                file_id = "frozen/" + path.name if source == "drive" else str(path.resolve())
                record = report.freeze_record.model_copy(update={
                    "json_state": JsonFreezeState.VERIFIED, "durably_frozen": True,
                    "json_file_id": "different" if case == "wrong_file" else file_id,
                    "json_sha256": "0" * 64 if case == "wrong_bytes" else hashlib.sha256(raw).hexdigest(),
                    "verified_at_ist": verified,
                })
                name = stem + ".freeze_receipt.json"
                if source == "drive":
                    drive.upsert_bytes("frozen", name, record.model_dump_json().encode())
                else:
                    (local / name).write_text(record.model_dump_json())
        cloud_cache = local / "cloud-cache"
        assert sync_frozen_history(drive, frozen_folder_id="frozen", frozen_dir=cloud_cache,
                                   as_of_date=cutoff.date(), limit=1, parent_cutoff=cutoff) == 1
        state = load_frozen_history(cloud_cache)
        assert bool(state.parent_filename) == (case == "verified")
        for directory, filenames, receipt in ((local, None, None), (cloud_cache, [state.parent_filename]
                                              if state.parent_filename else [], state.parent_freeze)):
            found = resolve_parent_evening_run(
                expected_parent_date="2026-12-06", earliest_parent_date="2026-12-04",
                archive_dir=directory, archive_filenames=filenames, drive_freeze=receipt, cutoff=cutoff,
            )
            assert found.found == (case == "verified")
