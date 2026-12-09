import hashlib
import json
import shutil
from datetime import date, datetime
from pathlib import Path

import pytest
from test_momentum_pipeline import seed_session
from test_sync_down_pulls_prior_eod import _BSE_CSV

from titan.common.calendar_gate import IST
from titan.storage.eod_history import bundle_paths, parse_bundle_name, session_window
from titan.storage.eod_sync import hydrate_eod_history, publish_eod_session


DAY = date(2026, 12, 7)


class Drive:
    """Use local paths as Drive IDs and record the discovery and transfer requests."""

    def __init__(self, root):
        root.mkdir()
        self.root_folder_id = str(root)
        self.listed = []
        self.downloads = []
        self.uploads = []
        self.media_errors = {}

    def ensure_folder(self, name, parent_id=None):
        folder = Path(parent_id or self.root_folder_id) / name
        folder.mkdir(exist_ok=True)
        return str(folder)

    def _list(self, folder_id, folders):
        directory = Path(folder_id)
        self.listed.append(directory)
        return [{"id": str(p), "name": p.name} for p in sorted(directory.iterdir()) if p.is_dir() == folders]

    def list_folders(self, folder_id):
        return self._list(folder_id, True)

    def list_files(self, folder_id):
        return self._list(folder_id, False)

    def download_bytes(self, file_id):
        file = Path(file_id)
        self.downloads.append(file)
        if file in self.media_errors:
            raise self.media_errors[file]
        return file.read_bytes()

    def upsert_bytes(self, folder_id, filename, data, *, mimetype):
        file = Path(folder_id) / filename
        self.uploads.append(file)
        file.write_bytes(data)
        return str(file), file.as_uri()


def _source(root):
    seed_session(root, DAY)
    directory = root / "ingest-eod" / str(DAY)
    _bse_revision(directory, 20, _BSE_CSV)
    return directory


def _bse_revision(directory, hour, data):
    day = date.fromisoformat(directory.name)
    prices, receipt = (directory / name for name in bundle_paths(day, "BSE"))
    prices.parent.mkdir(exist_ok=True)
    prices.write_bytes(data)
    receipt.write_text(json.dumps({
        "finished_at": datetime(day.year, day.month, day.day, hour, tzinfo=IST).isoformat(),
        "report_date": str(day), "status": "VALIDATED_DOWNLOAD", "filename": prices.name,
        "sha256": hashlib.sha256(data).hexdigest(),
    }))


def _restore(drive, staging, hour):
    return hydrate_eod_history(drive, staging_dir=staging, signal_session=DAY,
                               cutoff=datetime(2026, 12, 7, hour, tzinfo=IST))


def _shadow(staging, exchange):
    return staging.parent / "eod_history" / exchange / str(DAY)


def test_complete_sixty_session_window_restored_on_empty_worker(tmp_path):
    drive = Drive(tmp_path / "drive")
    producer = tmp_path / "producer" / "staging"
    days = session_window(DAY)
    for day in days:
        seed_session(producer, day)
        source = producer / "ingest-eod" / str(day)
        _bse_revision(source, 20, _BSE_CSV.replace(b"2026-12-07", str(day).encode()))
        assert len(publish_eod_session(drive, source)) == 2
    result = _restore(drive, tmp_path / "consumer" / "staging", 22)
    assert result["verified_dates"] == [str(day) for day in days]
    assert result["confirmed_calendar_sessions"] == result["requested_sessions"] == 60
    assert result["restored_by_exchange"] == {"NSE": 60, "BSE": 60}
    assert result["archive_packages_read"] == len(drive.downloads) == 120
    assert not result["missing"] and not result["packages_seeded"]


def test_verified_legacy_sources_seed_both_exchanges_without_five_day_pull(tmp_path, monkeypatch):
    monkeypatch.delenv("SYNC_EOD_LOOKBACK", raising=False)
    remote = tmp_path / "drive"
    drive = Drive(remote)
    legacy = _source(remote / "staging")
    (legacy / "unrelated.json").write_text("{}")
    staging = tmp_path / "input" / "staging"
    raw = staging / "ingest-eod" / str(DAY)
    raw.mkdir(parents=True)
    (raw / "original").write_bytes(b"existing raw data")

    seeded = _restore(drive, staging, 22)
    assert seeded["verified_dates"] == [str(DAY)]
    assert seeded["packages_seeded"] == 2
    assert seeded["restored_by_exchange"] == {"NSE": 1, "BSE": 1}
    assert {parse_bundle_name(p.name).exchange for p in drive.uploads} == {"NSE", "BSE"}
    for exchange in ("NSE", "BSE"):
        for rel in bundle_paths(DAY, exchange):
            assert (_shadow(staging, exchange) / rel).read_bytes() == (legacy / rel).read_bytes()
    allowed = {legacy / rel for ex in ("NSE", "BSE") for rel in bundle_paths(DAY, ex)}
    allowed.add(legacy / f"reference_data/ca_feed_{DAY:%d%m%Y}.csv")
    assert set(drive.downloads) <= allowed | set(drive.uploads)
    assert list(raw.iterdir()) == [raw / "original"]
    assert (raw / "original").read_bytes() == b"existing raw data"

    drive.listed.clear()
    drive.downloads.clear()
    drive.uploads.clear()
    replay = _restore(drive, tmp_path / "fresh" / "staging", 22)
    assert replay["archive_packages_read"] == 2
    assert replay["packages_seeded"] == 0
    assert all(not path.is_relative_to(legacy) for path in drive.listed)
    assert len(drive.downloads) == 2
    assert all(path.parent == remote / "eod_history" for path in drive.downloads)
    assert drive.uploads == []


def test_backdated_cutoff_replaces_later_revision_and_clears_ineligible_shadow(tmp_path):
    drive = Drive(tmp_path / "drive")
    directory = _source(tmp_path / "records")
    staging = tmp_path / "local" / "staging"
    publish_eod_session(drive, directory)
    first_uploads = list(drive.uploads)
    publish_eod_session(drive, directory)
    assert len(first_uploads) == 2
    assert drive.uploads == first_uploads

    corrected = _BSE_CSV.replace(b"Reliance Industries Ltd", b"Reliance Industries Limited")
    assert corrected != _BSE_CSV
    _bse_revision(directory, 22, corrected)
    publish_eod_session(drive, directory)
    assert len(drive.uploads) == 3

    price = _shadow(staging, "BSE") / bundle_paths(DAY, "BSE")[0]
    _restore(drive, staging, 23)
    assert price.read_bytes() == corrected
    _restore(drive, staging, 21)
    assert price.read_bytes() == _BSE_CSV
    early = _restore(drive, staging, 19)
    assert set(early["missing"][str(DAY)]) == {"NSE", "BSE"}
    assert not price.exists()
    assert not (_shadow(staging, "NSE") / bundle_paths(DAY, "NSE")[0]).exists()


def test_ambiguous_bse_revision_is_a_gap_while_nse_stays_readable(tmp_path):
    drive = Drive(tmp_path / "drive")
    source = _source(tmp_path / "records")
    staging = tmp_path / "local" / "staging"
    publish_eod_session(drive, source)
    _restore(drive, staging, 22)
    bse = _shadow(staging, "BSE") / bundle_paths(DAY, "BSE")[0]
    assert bse.is_file()
    _bse_revision(source, 20, _BSE_CSV.replace(b"Reliance Industries Ltd", b"Reliance Limited"))
    publish_eod_session(drive, source)
    conflict = _restore(drive, staging, 22)
    assert "Conflicting" in conflict["missing"][str(DAY)]["BSE"]
    assert datetime.fromisoformat(conflict["conflicts"][str(DAY)]["BSE"]) == datetime(2026, 12, 7, 20, tzinfo=IST)
    assert conflict["partial_dates"] == [str(DAY)]
    assert not bse.exists()
    assert (_shadow(staging, "NSE") / "reference_data/EQUITY_L.csv").is_file()


def test_late_local_revision_does_not_hide_an_eligible_legacy_copy(tmp_path):
    drive = Drive(tmp_path / "drive")
    _source(Path(drive.root_folder_id) / "staging")
    staging = tmp_path / "local" / "staging"
    local = _source(staging)
    corrected = _BSE_CSV.replace(b"Reliance Industries Ltd", b"Reliance Industries Limited")
    _bse_revision(local, 22, corrected)

    _restore(drive, staging, 21)
    prices = bundle_paths(DAY, "BSE")[0]
    assert (_shadow(staging, "BSE") / prices).read_bytes() == _BSE_CSV
    assert (local / prices).read_bytes() == corrected
    _restore(drive, staging, 23)
    assert (_shadow(staging, "BSE") / prices).read_bytes() == corrected


def test_partial_legacy_session_keeps_only_the_exchange_with_matching_receipts(tmp_path):
    drive = Drive(tmp_path / "drive")
    legacy = _source(Path(drive.root_folder_id) / "staging")
    shutil.copyfile(legacy / "ingest_summary.json", legacy / "reference_data/EQUITY_L.csv")
    staging = tmp_path / "local" / "staging"
    result = _restore(drive, staging, 22)
    assert result["partial_dates"] == [str(DAY)]
    assert set(result["missing"][str(DAY)]) == {"NSE"}
    assert [parse_bundle_name(p.name).exchange for p in drive.uploads] == ["BSE"]
    assert (_shadow(staging, "BSE") / bundle_paths(DAY, "BSE")[0]).read_bytes() == _BSE_CSV
    assert not (_shadow(staging, "NSE") / "reference_data/EQUITY_L.csv").exists()


def test_truncated_remote_bundle_drops_previous_shadow_and_keeps_other_exchange(tmp_path):
    drive = Drive(tmp_path / "drive")
    source = _source(tmp_path / "records")
    packages = publish_eod_session(drive, source)
    staging = tmp_path / "local" / "staging"
    _restore(drive, staging, 22)
    bse = _shadow(staging, "BSE") / bundle_paths(DAY, "BSE")[0]
    assert bse.is_file()
    remote = Path(drive.root_folder_id) / "eod_history" / packages["BSE"]
    remote.write_bytes(remote.read_bytes()[:-16])
    result = _restore(drive, staging, 22)
    assert result["restored_by_exchange"] == {"NSE": 1, "BSE": 0}
    assert set(result["missing"][str(DAY)]) == {"BSE"}
    assert not bse.exists()


@pytest.mark.parametrize("unreadable", ["corrupt", "missing_media"])
@pytest.mark.parametrize("recovery", ["older_archive", "matching_legacy"])
def test_unreadable_newest_version_recovers_from_an_independent_copy(tmp_path, unreadable, recovery):
    remote = tmp_path / "drive"
    drive = Drive(remote)
    original = _source(tmp_path / "records")
    corrected = _BSE_CSV.replace(b"Reliance Industries Ltd", b"Reliance Industries Limited")
    if recovery == "older_archive":
        publish_eod_session(drive, original)
    _bse_revision(original, 22, corrected)
    latest = publish_eod_session(drive, original)
    broken = remote / "eod_history" / latest["BSE"]
    if unreadable == "corrupt":
        broken.write_bytes(b"truncated")
    else:
        drive.media_errors[broken] = FileNotFoundError("Drive media object disappeared")
    if recovery == "matching_legacy":
        legacy = remote / "staging" / "ingest-eod" / str(DAY)
        shutil.copytree(original, legacy)

    staging = tmp_path / "local" / "staging"
    result = _restore(drive, staging, 23)
    assert result["verified_dates"] == [str(DAY)]
    expected = _BSE_CSV if recovery == "older_archive" else corrected
    assert (_shadow(staging, "BSE") / bundle_paths(DAY, "BSE")[0]).read_bytes() == expected
    assert (_shadow(staging, "NSE") / "reference_data/EQUITY_L.csv").read_bytes() == (
        original / "reference_data/EQUITY_L.csv"
    ).read_bytes()
    assert drive.downloads.count(broken) == 1


def test_failed_legacy_media_read_is_an_explicit_exchange_gap(tmp_path):
    remote = tmp_path / "drive"
    drive = Drive(remote)
    legacy = _source(remote / "staging")
    unavailable = legacy / "reference_data/EQUITY_L.csv"
    drive.media_errors[unavailable] = OSError("Drive media read failed")
    staging = tmp_path / "local" / "staging"

    result = _restore(drive, staging, 22)
    assert result["partial_dates"] == [str(DAY)]
    assert result["restored_by_exchange"] == {"NSE": 0, "BSE": 1}
    assert "Drive media read failed" in result["missing"][str(DAY)]["NSE"]
    assert drive.downloads.count(unavailable) == 1
    assert not (_shadow(staging, "NSE") / "reference_data/EQUITY_L.csv").exists()
    assert (_shadow(staging, "BSE") / bundle_paths(DAY, "BSE")[0]).read_bytes() == _BSE_CSV


def test_sixtieth_session_is_seeded_and_older_drive_folder_is_never_opened(tmp_path, monkeypatch):
    monkeypatch.setenv("SYNC_EOD_LOOKBACK", "5")
    remote = tmp_path / "drive"
    drive = Drive(remote)
    sessions = session_window(DAY, 61)
    oldest, outside = sessions[59:61]
    for day in (oldest, outside):
        seed_session(remote / "staging", day)
    staging = tmp_path / "local" / "staging"
    result = _restore(drive, staging, 22)
    assert result["requested_sessions"] == 60
    assert [parse_bundle_name(path.name).session for path in drive.uploads] == [oldest]
    assert (staging.parent / "eod_history" / "NSE" / str(oldest) / bundle_paths(oldest, "NSE")[0]).is_file()
    outside_folder = remote / "staging" / "ingest-eod" / str(outside)
    assert all(not path.is_relative_to(outside_folder) for path in drive.listed + drive.downloads)


def test_archive_index_outage_clears_stale_shadow_and_reports_zero_verified(tmp_path, monkeypatch):
    drive = Drive(tmp_path / "drive")
    source = _source(tmp_path / "records")
    staging = tmp_path / "local" / "staging"
    publish_eod_session(drive, source)
    _restore(drive, staging, 22)
    assert _shadow(staging, "BSE").exists()

    def unavailable(_folder):
        raise OSError("archive service unavailable")

    monkeypatch.setattr(drive, "list_files", unavailable)
    result = _restore(drive, staging, 22)
    assert "archive service unavailable" in result["archive_error"]
    assert result["restored_by_exchange"] == {"NSE": 0, "BSE": 0}
    assert not result["verified_dates"] and not result["partial_dates"]
    assert len(result["missing"]) == result["requested_sessions"]
    assert not _shadow(staging, "BSE").exists()


def test_publish_attempts_other_exchange_and_reports_failure_before_pruning(tmp_path, monkeypatch):
    drive = Drive(tmp_path / "drive")
    source = _source(tmp_path / "records")
    write = drive.upsert_bytes

    def fail_nse(folder, filename, raw, *, mimetype):
        if parse_bundle_name(filename).exchange == "NSE":
            raise OSError("failed upload")
        return write(folder, filename, raw, mimetype=mimetype)

    monkeypatch.setattr(drive, "upsert_bytes", fail_nse)
    with pytest.raises(OSError, match="NSE: failed upload"):
        publish_eod_session(drive, source)
    assert [parse_bundle_name(p.name).exchange for p in drive.uploads] == ["BSE"]
