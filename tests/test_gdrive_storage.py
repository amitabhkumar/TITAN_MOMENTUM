from __future__ import annotations

import io
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from titan.cli import VALID_JOBS, build_parser
from titan.storage.gdrive import (
    GDriveConfig,
    GoogleDriveArtifactStorage,
    GoogleDriveClient,
    GoogleDrivePdfStorage,
    GoogleDriveStateSync,
)


class _FakeDownload:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def execute(self) -> bytes:
        return self._payload


class _FakeFilesResource:
    def __init__(self) -> None:
        self.items: dict[str, dict[str, Any]] = {}
        self._seq = 0

    def _next_id(self) -> str:
        self._seq += 1
        return f"fid_{self._seq}"

    def list(self, *, q: str = "", fields: str = "", pageSize: int = 100, pageToken: str | None = None):
        items = self.items

        class _Exec:
            def execute(self_inner) -> dict[str, Any]:
                out = []
                for fid, rec in items.items():
                    if f"'{rec['parent']}' in parents" not in q:
                        continue
                    if "mimeType = 'application/vnd.google-apps.folder'" in q and rec["mimeType"] != "application/vnd.google-apps.folder":
                        continue
                    if "mimeType != 'application/vnd.google-apps.folder'" in q and rec["mimeType"] == "application/vnd.google-apps.folder":
                        continue
                    if "name = '" in q:
                        expected = q.split("name = '", 1)[1].split("'", 1)[0]
                        if rec["name"] != expected:
                            continue
                    out.append(
                        {
                            "id": fid,
                            "name": rec["name"],
                            "webViewLink": f"https://drive.google.com/file/d/{fid}/view",
                        }
                    )
                return {"files": out}

        return _Exec()

    def create(self, *, body: dict[str, Any], media_body: Any = None, fields: str = ""):
        fid = self._next_id()
        data = media_body._fd.getvalue() if media_body is not None else b""
        self.items[fid] = {
            "name": body["name"],
            "parent": body["parents"][0],
            "mimeType": body.get("mimeType", "application/octet-stream"),
            "data": data,
        }

        class _Exec:
            def execute(self_inner) -> dict[str, Any]:
                return {
                    "id": fid,
                    "webViewLink": f"https://drive.google.com/file/d/{fid}/view",
                }

        return _Exec()

    def update(self, *, fileId: str, media_body: Any, fields: str = ""):
        self.items[fileId]["data"] = media_body._fd.getvalue()

        class _Exec:
            def execute(self_inner) -> dict[str, Any]:
                return {
                    "id": fileId,
                    "webViewLink": f"https://drive.google.com/file/d/{fileId}/view",
                }

        return _Exec()


class _FakeDriveService:
    def __init__(self) -> None:
        self._files = _FakeFilesResource()

    def files(self) -> _FakeFilesResource:
        return self._files


def test_gdrive_artifact_pdf_and_state_sync(tmp_path: Path, monkeypatch) -> None:
    svc = _FakeDriveService()
    client = GoogleDriveClient(svc, root_folder_id="root_titan")
    monkeypatch.setattr(client, "download_bytes", lambda fid: svc._files.items[fid]["data"])
    monkeypatch.setattr(client, "_make_media_upload", lambda data, mimetype: SimpleNamespace(_fd=io.BytesIO(data)))

    frozen_dir = tmp_path / "frozen"
    pdf_dir = tmp_path / "pdf"
    ledger_dir = tmp_path / "ledger"
    staging_dir = tmp_path / "staging"

    art_store = GoogleDriveArtifactStorage(client, local_cache_dir=frozen_dir)
    fid = art_store.write_bytes("TITAN_V3.0_2026-12-04_EVENING_RUN123456.json", b'{"ok":true}')
    assert art_store.read_bytes(fid) == b'{"ok":true}'
    assert (frozen_dir / "TITAN_V3.0_2026-12-04_EVENING_RUN123456.json").exists()

    pdf_store = GoogleDrivePdfStorage(client, local_cache_dir=pdf_dir)
    pfid, link = pdf_store.write_pdf_bytes("TITAN_V3.0_2026-12-04_EVENING_RUN123456.pdf", b"%PDF-1.4")
    assert link.startswith("https://drive.google.com/file/d/")
    assert pdf_store.read_pdf_bytes(pfid) == b"%PDF-1.4"

    # Write local ledger + staging manifest, sync up, wipe local, sync down
    ledger_dir.mkdir(parents=True)
    (ledger_dir / "watermarks.jsonl").write_text('{"feed":"NSE"}\n', encoding="utf-8")
    manifest_dir = staging_dir / "ingest-eod" / "2026-12-04"
    manifest_dir.mkdir(parents=True)
    (manifest_dir / "routes_coverage.json").write_text("[]\n", encoding="utf-8")

    syncer = GoogleDriveStateSync(
        client,
        ledger_dir=ledger_dir,
        frozen_dir=frozen_dir,
        staging_dir=staging_dir,
    )
    pushed = syncer.sync_up()
    assert pushed == {
        "ledgers_pushed": 1,
        "manifests_pushed": 1,
        "staging_files_pushed": 1,
        "processed_files_pushed": 0,
        "staging_folders_pruned": 0,
    }

    (ledger_dir / "watermarks.jsonl").unlink()
    (frozen_dir / "TITAN_V3.0_2026-12-04_EVENING_RUN123456.json").unlink()

    pulled = syncer.sync_down()
    assert pulled == {"ledgers_pulled": 1, "frozen_pulled": 1, "processed_pulled": 0}
    assert (ledger_dir / "watermarks.jsonl").read_text(encoding="utf-8") == '{"feed":"NSE"}\n'


def test_sequential_jobs_registered_and_env_config(monkeypatch) -> None:
    for job_name in ("run-evening", "run-morning", "run-postmarket", "run-weekly"):
        assert job_name in VALID_JOBS
        args = build_parser().parse_args(["--job", job_name, "--dry-run"])
        assert args.job == job_name and args.dry_run

    for k in ("GDRIVE_ROOT_FOLDER_ID", "GDRIVE_CLIENT_ID", "GDRIVE_CLIENT_SECRET", "GDRIVE_REFRESH_TOKEN"):
        monkeypatch.delenv(k, raising=False)
    assert GDriveConfig.from_env() is None
