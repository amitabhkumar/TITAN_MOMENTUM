from datetime import date
from pathlib import Path

import pytest
from pydantic import ValidationError

from titan.common.calendar_gate import evaluate_calendar_gate, previous_trading_day
from titan.schemas.sop_v3_models import RunMode
from titan.storage.gdrive import GoogleDriveStateSync


def test_previous_trading_day_skips_weekend_and_holiday():
    # Monday Dec 7, 2026 -> Friday Dec 4, 2026
    assert previous_trading_day("2026-12-07") == "2026-12-04"
    # Monday Dec 28, 2026 -> Thursday Dec 24, 2026 (skips weekend + Christmas Dec 25)
    assert previous_trading_day("2026-12-28") == "2026-12-24"


def test_2027_provisional_and_uncovered_year_disclosure():
    rep_day = evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, "2027-01-26")
    assert rep_day.is_trading_day is False
    assert "Republic Day" in rep_day.notes
    assert "PROVISIONAL 2027" in rep_day.notes

    regular_2027 = evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, "2027-01-27")
    assert regular_2027.is_trading_day is True
    assert "PROVISIONAL 2027" in regular_2027.notes

    with pytest.raises(ValidationError, match="SOP-02"):
        evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, "2029-05-02")


class _FakeDriveClient:
    def __init__(self) -> None:
        self.uploaded: list[tuple[str, str, str]] = []
        self.trashed: list[str] = []
        self.folders: dict[str, list[dict[str, str]]] = {
            "staging": [{"id": "job_eod", "name": "ingest-eod"}],
            "job_eod": [
                {"id": "old_dt", "name": "2026-10-15"},
                {"id": "recent_dt", "name": "2026-12-04"},
            ],
        }

    def ensure_folder(self, name: str, parent_id: str | None = None) -> str:
        return name if parent_id is None else f"{parent_id}/{name}"

    def ensure_path(self, parts: list[str]) -> str:
        return "/".join(parts)

    def upsert_bytes(self, folder_id: str, filename: str, data: bytes, *, mimetype: str = "application/octet-stream"):
        self.uploaded.append((folder_id, filename, mimetype))
        return "id_1", "https://drive.google.com/file/d/id_1/view"

    def list_folders(self, folder_id: str) -> list[dict[str, str]]:
        return self.folders.get(folder_id, [])

    def trash_item(self, file_id: str) -> None:
        self.trashed.append(file_id)


def test_sync_up_uploads_raw_staging_files_and_prunes_over_30_days(tmp_path: Path):
    ledger_dir = tmp_path / "ledger"
    frozen_dir = tmp_path / "frozen"
    staging_dir = tmp_path / "staging"
    (staging_dir / "ingest-eod" / "2026-12-04" / "nse_market_data").mkdir(parents=True)
    (staging_dir / "ingest-eod" / "2026-12-04" / "ingest_summary.json").write_text("{}", encoding="utf-8")
    (staging_dir / "ingest-eod" / "2026-12-04" / "nse_market_data" / "bhavcopy.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    (staging_dir / "ingest-eod" / "2026-12-04" / "nse_market_data" / "raw.zip").write_bytes(b"PK\x03\x04")

    client = _FakeDriveClient()
    syncer = GoogleDriveStateSync(
        client=client,
        ledger_dir=ledger_dir,
        frozen_dir=frozen_dir,
        staging_dir=staging_dir,
    )
    res = syncer.sync_up(retention_days=30, reference_date=date(2026, 12, 6))

    assert res["manifests_pushed"] == 1
    assert res["staging_files_pushed"] == 3
    assert res["staging_folders_pruned"] == 1
    assert client.trashed == ["old_dt"]
    uploaded_names = {fname for _, fname, _ in client.uploaded}
    assert {"ingest_summary.json", "bhavcopy.csv", "raw.zip"} == uploaded_names
