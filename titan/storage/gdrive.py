"""Google Drive OAuth 2.0 durable storage & state sync for TITAN MOMENTUM SOP V3.0.

Implements:
- ArtifactStorageBackend (SOP-14): uploads frozen JSON/receipts to Drive `frozen/`
  and reads bytes back directly from Google Drive for byte-level SHA-256 verification.
- PdfStorageBackend (SOP-15): uploads PDFs to Drive `pdf/`, returns clickable
  `webViewLink`, and reads PDF bytes back directly from Drive for readability verification.
- Pre/post state sync for append-only JSONL ledgers (`ledger/`), prior frozen JSONs
  (`frozen/`), and session JSON manifests (`staging/<job>/<date>/`).
"""
from __future__ import annotations

import hashlib
import io
import json
import mimetypes
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
import logging
import os
from dataclasses import dataclass
import fnmatch
import re
import time
from pathlib import Path
from typing import Any

from titan.common.calendar_gate import previous_trading_day
from titan.storage.eod_history import EOD_WINDOW_SESSIONS, session_window
from titan.storage.eod_sync import hydrate_eod_history, publish_eod_session
from titan.storage.frozen_history import sync_frozen_history


logger = logging.getLogger("titan.storage.gdrive")

DRIVE_SCOPES = ["https://www.googleapis.com/auth/drive"]
FOLDER_MIME = "application/vnd.google-apps.folder"
TOKEN_URI = "https://oauth2.googleapis.com/token"

LEDGER_FILES = (
    "watermarks.jsonl",
    "outcomes.jsonl",
    "failures.jsonl",
    "weekly_reviews.jsonl",
)

STAGING_MANIFEST_NAMES = (
    "ingest_summary.json",
    "routes_coverage.json",
    "same_cutoff_baseline.json",
    "recall_report.json",
)


@dataclass(frozen=True)
class GDriveConfig:
    root_folder_id: str
    client_id: str
    client_secret: str
    refresh_token: str

    @classmethod
    def from_env(cls) -> "GDriveConfig | None":
        root_id = os.getenv("GDRIVE_ROOT_FOLDER_ID", "").strip()
        client_id = os.getenv("GDRIVE_CLIENT_ID", "").strip()
        client_secret = os.getenv("GDRIVE_CLIENT_SECRET", "").strip()
        refresh_token = os.getenv("GDRIVE_REFRESH_TOKEN", "").strip()
        if not all([root_id, client_id, client_secret, refresh_token]):
            return None
        return cls(
            root_folder_id=root_id,
            client_id=client_id,
            client_secret=client_secret,
            refresh_token=refresh_token,
        )


def build_drive_service(config: GDriveConfig) -> Any:
    from google.auth.transport.requests import Request
    from google.oauth2.credentials import Credentials
    from googleapiclient.discovery import build

    creds = Credentials(
        token=None,
        refresh_token=config.refresh_token,
        token_uri=TOKEN_URI,
        client_id=config.client_id,
        client_secret=config.client_secret,
        scopes=DRIVE_SCOPES,
    )
    creds.refresh(Request())
    return build("drive", "v3", credentials=creds, cache_discovery=False)


class GoogleDriveClient:
    """Thin wrapper over Google Drive API v3 scoped to TITAN_MOMENTUM_STRATEGY root."""

    def __init__(self, service: Any, root_folder_id: str) -> None:
        self.service = service
        self.root_folder_id = root_folder_id
        self._folder_cache: dict[tuple[str, str], str] = {}

    @staticmethod
    def _escape_query(value: str) -> str:
        return value.replace("\\", "\\\\").replace("'", "\\'")

    def ensure_folder(self, name: str, parent_id: str | None = None) -> str:
        parent = parent_id or self.root_folder_id
        key = (parent, name)
        if key in self._folder_cache:
            return self._folder_cache[key]

        q = (
            f"name = '{self._escape_query(name)}' "
            f"and '{self._escape_query(parent)}' in parents "
            f"and mimeType = '{FOLDER_MIME}' "
            f"and trashed = false"
        )
        res = self.service.files().list(q=q, fields="files(id, name)", pageSize=5).execute()
        files = res.get("files", [])
        if files:
            folder_id = str(files[0]["id"])
        else:
            meta = {"name": name, "mimeType": FOLDER_MIME, "parents": [parent]}
            created = self.service.files().create(body=meta, fields="id").execute()
            folder_id = str(created["id"])
            logger.info("Created Drive folder '%s' (id=%s)", name, folder_id)

        self._folder_cache[key] = folder_id
        return folder_id

    def ensure_path(self, parts: tuple[str, ...] | list[str]) -> str:
        parent = self.root_folder_id
        for part in parts:
            parent = self.ensure_folder(part, parent_id=parent)
        return parent

    def list_files(self, folder_id: str) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        page_token: str | None = None
        q = (
            f"'{self._escape_query(folder_id)}' in parents "
            f"and mimeType != '{FOLDER_MIME}' "
            f"and trashed = false"
        )
        while True:
            res = (
                self.service.files()
                .list(
                    q=q,
                    fields="nextPageToken, files(id, name, webViewLink, modifiedTime, md5Checksum, version, description)",
                    pageSize=200,
                    pageToken=page_token,
                )
                .execute()
            )
            results.extend(res.get("files", []))
            page_token = res.get("nextPageToken")
            if not page_token:
                break
        return results

    def list_folders(self, folder_id: str) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        page_token: str | None = None
        q = (
            f"'{self._escape_query(folder_id)}' in parents "
            f"and mimeType = '{FOLDER_MIME}' "
            f"and trashed = false"
        )
        while True:
            res = (
                self.service.files()
                .list(
                    q=q,
                    fields="nextPageToken, files(id, name, modifiedTime)",
                    pageSize=200,
                    pageToken=page_token,
                )
                .execute()
            )
            results.extend(res.get("files", []))
            page_token = res.get("nextPageToken")
            if not page_token:
                break
        return results

    def trash_item(self, file_id: str) -> None:
        self.service.files().update(
            fileId=file_id,
            body={"trashed": True},
            fields="id, trashed",
        ).execute()

    def find_file(
        self, folder_id: str, filename: str, *, require_unique: bool = False
    ) -> dict[str, Any] | None:
        q = (
            f"name = '{self._escape_query(filename)}' "
            f"and '{self._escape_query(folder_id)}' in parents "
            f"and trashed = false"
        )
        res = (
            self.service.files()
            .list(q=q, fields="nextPageToken, files(id, name, webViewLink, modifiedTime, md5Checksum, version)", pageSize=5)
            .execute()
        )
        files = res.get("files", [])
        if require_unique and (len(files) > 1 or res.get("nextPageToken")):
            raise ValueError(f"Cannot verify a unique Drive file named {filename}")
        return files[0] if files else None

    @staticmethod
    def _make_media_upload(data: bytes, mimetype: str) -> Any:
        from googleapiclient.http import MediaIoBaseUpload

        return MediaIoBaseUpload(io.BytesIO(data), mimetype=mimetype, resumable=len(data) > 4 * 1024 * 1024)

    def upsert_bytes(
        self,
        folder_id: str,
        filename: str,
        data: bytes,
        *,
        mimetype: str = "application/octet-stream",
        description: str | None = None,
    ) -> tuple[str, str]:
        existing = self.find_file(folder_id, filename)
        metadata = {"description": description} if description is not None else {}
        if existing:
            updated = (
                self.service.files()
                .update(
                    fileId=existing["id"],
                    **({"body": metadata} if metadata else {}),
                    media_body=self._make_media_upload(data, mimetype),
                    fields="id, webViewLink",
                )
                .execute()
            )
            file_id = str(updated["id"])
            link = str(updated.get("webViewLink") or f"https://drive.google.com/file/d/{file_id}/view")
            return file_id, link

        file_id, link = self.create_bytes(folder_id, filename, data, mimetype=mimetype, description=description)
        return file_id, link or f"https://drive.google.com/file/d/{file_id}/view"

    def create_bytes(
        self, folder_id: str, filename: str, data: bytes, *, mimetype: str, description: str | None = None,
    ) -> tuple[str, str]:
        metadata = {"description": description} if description is not None else {}
        created = (
            self.service.files()
            .create(
                body={"name": filename, "parents": [folder_id], **metadata},
                media_body=self._make_media_upload(data, mimetype),
                fields="id, webViewLink",
            )
            .execute()
        )
        file_id = str(created["id"])
        link = str(created.get("webViewLink") or "")
        return file_id, link

    def download_bytes(self, file_id: str) -> bytes:
        from googleapiclient.http import MediaIoBaseDownload

        request = self.service.files().get_media(fileId=file_id)
        buf = io.BytesIO()
        downloader = MediaIoBaseDownload(buf, request)
        done = False
        while not done:
            _, done = downloader.next_chunk()
        return buf.getvalue()


class GoogleDriveArtifactStorage:
    """SOP-14 durable JSON storage backed by Google Drive `frozen/` + local read cache."""

    def __init__(self, client: GoogleDriveClient, local_cache_dir: Path = Path("output_local/frozen")) -> None:
        self.client = client
        self.base_dir = local_cache_dir
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.folder_id = client.ensure_folder("frozen")

    def write_bytes(self, filename: str, data: bytes) -> str:
        file_id, _ = self.client.upsert_bytes(
            self.folder_id,
            filename,
            data,
            mimetype="application/json",
        )
        (self.base_dir / filename).write_bytes(data)
        return file_id

    def read_bytes(self, file_id: str) -> bytes:
        return self.client.download_bytes(file_id)


class GoogleDrivePdfStorage:
    """SOP-15 durable PDF storage backed by Google Drive `pdf/` with clickable webViewLink."""

    def __init__(self, client: GoogleDriveClient, local_cache_dir: Path = Path("output_local/pdf")) -> None:
        self.client = client
        self.base_dir = local_cache_dir
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.folder_id = client.ensure_folder("pdf")

    def write_pdf_bytes(self, filename: str, data: bytes) -> tuple[str, str]:
        existing = self.find_pdf(filename)
        if existing is not None:
            from titan.render.pdf_delivery import ExistingPdf

            return ExistingPdf(*existing)
        file_id, link = self.client.create_bytes(self.folder_id, filename, data, mimetype="application/pdf")
        (self.base_dir / filename).write_bytes(data)
        return file_id, link

    def read_pdf_bytes(self, file_id: str) -> bytes:
        return self.client.download_bytes(file_id)

    def find_pdf(self, filename: str) -> tuple[str, str] | None:
        item = self.client.find_file(self.folder_id, filename, require_unique=True)
        if not item:
            return None
        return str(item["id"]), str(item.get("webViewLink") or "")


class GoogleDriveStateSync:
    """Pre-run pull and post-run push for JSONL ledgers, frozen history, and staging manifests."""

    def __init__(
        self,
        client: GoogleDriveClient,
        *,
        ledger_dir: Path = Path("data_local/ledger"),
        frozen_dir: Path = Path("output_local/frozen"),
        staging_dir: Path = Path("data_local/staging"),
    ) -> None:
        self.client = client
        self.ledger_dir = ledger_dir
        self.frozen_dir = frozen_dir
        self.staging_dir = staging_dir
        self._downloaded_eod_hashes: dict[Path, bytes] = {}
        self._processed_inputs = {}
        self.recovered_packages = {}
        self._job: str | None = None
        self._session_date: str | None = None

    DEFAULT_EOD_LOOKBACK = 0
    RETRY_MAX_ATTEMPTS = 3
    RETRY_BASE_DELAY_SECONDS = 0.5
    EOD_SYNC_PATTERNS: tuple[tuple[str, str], ...] = (
        (".", "ingest_summary.json"),
        ("nse_market_data", "sec_bhavdata_full_*.csv"),
        ("nse_market_data", "ind_close_all_*.csv"),
        ("nse_market_data", "manifest.json"),
        ("bse_bhavcopy", "BhavCopy_BSE_CM_*.csv"),
        ("bse_bhavcopy", "manifest.json"),
        ("reference_data", "EQUITY_L.csv"),
        ("reference_data", "fetch_reference_data_summary.json"),
    )

    def _call_with_retry(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
        last_exc: Exception | None = None
        for attempt in range(1, self.RETRY_MAX_ATTEMPTS + 1):
            try:
                return fn(*args, **kwargs)
            except Exception as exc:
                last_exc = exc
                if attempt < self.RETRY_MAX_ATTEMPTS:
                    delay = self.RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1))
                    logger.warning(
                        "Drive API call failed (attempt %d/%d): %s; retrying in %.2fs",
                        attempt,
                        self.RETRY_MAX_ATTEMPTS,
                        exc,
                        delay,
                    )
                    if delay > 0:
                        time.sleep(delay)
        assert last_exc is not None
        raise last_exc

    def _find_child_folder_id(self, parent_id: str, name: str) -> str | None:
        for folder in self._call_with_retry(self.client.list_folders, parent_id):
            if str(folder.get("name", "")) == name:
                return str(folder["id"])
        return None

    def _sync_down_prior_eod(
        self, *, lookback: int, dry_run: bool = False, through: date | None = None, indices_only: bool = False,
    ) -> int:
        if lookback <= 0 or not hasattr(self.client, "list_folders"):
            return 0
        root_id = getattr(self.client, "root_folder_id", None)
        if not root_id:
            return 0

        t0 = time.monotonic()
        staging_id = self._find_child_folder_id(str(root_id), "staging")
        if staging_id is None:
            logger.info("staging/ missing on Drive — proceeding without prior EOD")
            return 0

        eod_root_id = self._find_child_folder_id(staging_id, "ingest-eod")
        if eod_root_id is None:
            logger.info("staging/ingest-eod/ missing on Drive — proceeding without prior EOD")
            return 0

        dated_folders = sorted(
            [
                (str(f.get("name", "")), str(f["id"]))
                for f in self._call_with_retry(self.client.list_folders, eod_root_id)
                if re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(f.get("name", "")))
                and (through is None or f["name"] <= through.isoformat())
                and (not indices_only or f["name"] == through.isoformat())
            ],
            key=lambda x: x[0],
        )[-lookback:]

        if not dated_folders:
            logger.info("staging/ingest-eod/ has no dated session folders — proceeding without prior EOD")
            return 0

        pulled = 0
        for session_name, date_folder_id in reversed(dated_folders):
            subfolders = {
                str(f.get("name", "")): str(f["id"])
                for f in self._call_with_retry(self.client.list_folders, date_folder_id)
            }
            subfolders["."] = date_folder_id
            files_cache: dict[str, list[dict[str, Any]]] = {}
            files_to_pull: list[tuple[str, dict[str, Any]]] = []
            missing_patterns: list[str] = []
            session_hits: list[str] = []

            patterns = (
                (("nse_market_data", f"ind_close_all_{through:%d%m%Y}.csv"), ("nse_market_data", "manifest.json"))
                if indices_only else self.EOD_SYNC_PATTERNS
            )
            for subdir, pattern in patterns:
                subdir_id = subfolders.get(subdir)
                if subdir_id is None:
                    missing_patterns.append(f"{subdir}/{pattern}")
                    continue
                if subdir not in files_cache:
                    files_cache[subdir] = self._call_with_retry(self.client.list_files, subdir_id)
                matches = sorted(
                    [f for f in files_cache[subdir] if fnmatch.fnmatch(str(f.get("name", "")), pattern)],
                    key=lambda x: str(x.get("name", "")),
                )
                if not matches or (indices_only and len(matches) != 1):
                    missing_patterns.append(f"{subdir}/{pattern}")
                    continue
                files_to_pull.append((subdir, matches[-1]))

            # Keep the optional CA feed with the matching dated listing master.
            if not indices_only and "reference_data" in subfolders:
                ca_name = date.fromisoformat(session_name).strftime("ca_feed_%d%m%Y.csv")
                refs = files_cache.get(subfolders["reference_data"], [])
                feeds = [f for f in refs if f.get("name") == ca_name]
                if len(feeds) == 1:
                    files_to_pull.append(("reference_data", feeds[0]))

            if not indices_only and "bse_data" in subfolders:
                master_dir = self._find_child_folder_id(subfolders["bse_data"], "security_master")
                if master_dir is not None:
                    master = self._call_with_retry(self.client.find_file, master_dir, "security_master.csv")
                    if master is not None:
                        files_to_pull.append(("bse_data/security_master", master))

            for subdir, hit in files_to_pull:
                fname = str(hit["name"])
                session_hits.append(fname)
                if not dry_run:
                    raw = self._call_with_retry(self.client.download_bytes, str(hit["id"]))
                    local_dest = self.staging_dir / "ingest-eod" / session_name / subdir / fname
                    local_dest.parent.mkdir(parents=True, exist_ok=True)
                    local_dest.write_bytes(raw)
                    self._downloaded_eod_hashes[local_dest] = hashlib.sha256(raw).digest()
                pulled += 1

            if not session_hits:
                logger.warning(
                    "staging/ingest-eod/%s/ missing all %d EOD files — proceeding without it",
                    session_name,
                    len(self.EOD_SYNC_PATTERNS),
                )
            elif missing_patterns:
                logger.warning(
                    "Partial EOD staging for %s | found=%s | missing=%s",
                    session_name,
                    session_hits,
                    missing_patterns,
                )
            if dry_run:
                print(f"  {session_name}: {len(session_hits)} file(s) ({', '.join(session_hits) or 'none'})")

        elapsed = time.monotonic() - t0
        if dry_run:
            logger.info("Dry-run EOD sync | sessions=%d | files=%d in %.2fs", len(dated_folders), pulled, elapsed)
        else:
            logger.info("Downloaded %d EOD files across %d session(s) in %.2fs", pulled, len(dated_folders), elapsed)
        return pulled

    def sync_down(
        self,
        *,
        eod_lookback: int | None = None,
        dry_run: bool = False,
        job: str | None = None,
        session_date: str | None = None,
        cutoff: datetime | None = None,
        is_trading_day: bool = True,
    ) -> dict[str, int]:
        self._job = job
        self._session_date = session_date
        self.recovered_packages.clear()
        self._processed_inputs.clear()
        self._downloaded_eod_hashes.clear()
        clock = cutoff or datetime.now(ZoneInfo("Asia/Kolkata"))
        if clock.tzinfo is None:
            raise ValueError("Drive sync cutoff must include its timezone")
        target = date.fromisoformat(session_date) if session_date else clock.astimezone(ZoneInfo("Asia/Kolkata")).date()
        morning = job in {"run-morning", "pipeline-morning", "ingest-morning"}
        price_scan = job in {"run-evening", "pipeline-evening", "run-morning", "pipeline-morning"}
        closed_scan = price_scan and not is_trading_day
        through = target - timedelta(days=1) if morning or closed_scan else target
        legacy_through = through if job or session_date else None
        effective_lookback = (
            eod_lookback
            if eod_lookback is not None
            else int(os.getenv("SYNC_EOD_LOOKBACK", str(self.DEFAULT_EOD_LOOKBACK)))
        )
        legacy_args = {}
        context_session = None
        if closed_scan:
            context_session = date.fromisoformat(previous_trading_day(str(target)))
            legacy_through = context_session
            effective_lookback = int(session_window(through, 1) == [context_session])
            legacy_args["indices_only"] = True
        if dry_run:
            print(f"Would sync from staging/ingest-eod/ (lookback={effective_lookback}):")
            eod_pulled = self._sync_down_prior_eod(lookback=effective_lookback, dry_run=True, through=legacy_through, **legacy_args)
            print(f"Total: {eod_pulled} file(s)")
            return {
                "ledgers_pulled": 0,
                "frozen_pulled": 0,
                "processed_pulled": 0,
                "staging_eod_files": eod_pulled,
            }

        self.ledger_dir.mkdir(parents=True, exist_ok=True)
        self.frozen_dir.mkdir(parents=True, exist_ok=True)

        ledger_folder_id = self.client.ensure_folder("ledger")
        frozen_folder_id = self.client.ensure_folder("frozen")

        ledgers_pulled = 0
        for item in self.client.list_files(ledger_folder_id):
            name = str(item.get("name", ""))
            if name.endswith(".jsonl"):
                raw = self.client.download_bytes(str(item["id"]))
                (self.ledger_dir / name).write_bytes(raw)
                ledgers_pulled += 1

        formal_modes = ("morning", "postmarket", "evening", "weekly")
        mode = (job or "").split("-", 1)[-1]
        recovery_slot = None
        if job and job.startswith(("run-", "pipeline-")) and mode in formal_modes:
            recovery_slot = target.toordinal() + formal_modes.index(mode)
        frozen_pulled = sync_frozen_history(
            self.client, frozen_folder_id=frozen_folder_id, frozen_dir=self.frozen_dir, as_of_date=target,
            pdf_recovery_slot=recovery_slot, parent_cutoff=clock if morning else None,
        )

        processed_dir = self.staging_dir.parent / "processed"
        processed_dir.mkdir(parents=True, exist_ok=True)
        processed_pulled = 0
        processed_folder_id = self.client.ensure_folder("processed")
        if job:
            self._processed_inputs.update({p.name: hashlib.sha256(p.read_bytes()).digest()
                                           for p in processed_dir.glob("*.json") if p.is_file()})
        processed_items = self.client.list_files(processed_folder_id)
        for item in processed_items:
            name = str(item.get("name", ""))
            if not name.endswith(".json") or Path(name).name != name:
                continue
            if job:
                # A previous run's large exports are outputs. Never republish them from another job.
                if name not in {"sop_v3_recall_summary.json", "sop_v3_bse_filing_reviews.json",
                                "sop_v3_route8_reference.json", "sop_v3_route8_inputs.json", "sop_v3_classification_additions.json", "sop_v3_sme_profiles.json",
                                "sop_v3_route8_delivery_2026-12-16.json", "sop_v3_coverage_inputs.json"}:
                    continue
                if sum(it["name"] == name for it in processed_items) != 1:
                    continue
                try:
                    if datetime.fromisoformat(item["modifiedTime"]) > clock:
                        continue
                except (KeyError, ValueError, TypeError):
                    continue
            raw = self.client.download_bytes(str(item["id"]))
            if item.get("md5Checksum") and hashlib.md5(raw, usedforsecurity=False).hexdigest() != item["md5Checksum"]:
                raise ValueError(f"Processed input changed while restoring {name}")
            (processed_dir / name).write_bytes(raw)
            self._processed_inputs[name] = hashlib.sha256(raw).digest()
            processed_pulled += 1

        from googleapiclient.errors import HttpError

        index_error = None
        try:
            eod_pulled = (
                self._sync_down_prior_eod(lookback=effective_lookback, dry_run=False, through=legacy_through, **legacy_args)
                if effective_lookback > 0 else 0
            )
        except (OSError, HttpError) as exc:
            if not closed_scan:
                raise
            index_error = str(exc)
            eod_pulled = 0
        if price_scan:
            window = hydrate_eod_history(
                self.client, staging_dir=self.staging_dir, signal_session=through, cutoff=clock,
                **({"context_session": context_session} if closed_scan else {}),
            )
            if closed_scan and eod_pulled != 2:
                window["index_gap"] = index_error or "prior-session index file or its acquisition receipt unavailable on Drive"
            receipt = {
                "job_session_date": target.isoformat(), "mode": "morning" if morning else "evening",
                "cutoff": clock.isoformat(), "scope": "EOD archive restored before this run's ingest or formal pipeline",
                "window": window,
            }
            shadow = self.staging_dir.parent / "eod_history"
            shadow.mkdir(parents=True, exist_ok=True)
            pending = shadow / ".restore.tmp"
            pending.write_text(json.dumps(receipt), encoding="utf-8")
            pending.replace(shadow / ".restore.json")
            logger.info("EOD history restore | %s", window)

        if job and job.startswith(("run-", "pipeline-")) and mode in formal_modes:
            from titan.storage.scan_inputs import ScanInputs
            inputs = ScanInputs(self.client, self.staging_dir, clock, self._downloaded_eod_hashes)
            context = inputs.restore(job, target, is_trading_day)
            logger.info("Restored %d dated inputs with %d gaps", len(context["verified"]), len(context["gaps"]))

        logger.info(
            "Drive sync_down complete | ledgers=%d | prior_frozen=%d | processed=%d | staging_eod_files=%d",
            ledgers_pulled,
            frozen_pulled,
            processed_pulled,
            eod_pulled,
        )
        result = {
            "ledgers_pulled": ledgers_pulled,
            "frozen_pulled": frozen_pulled,
            "processed_pulled": processed_pulled,
        }
        if effective_lookback > 0:
            result["staging_eod_files"] = eod_pulled
        return result

    DEFAULT_STAGING_RETENTION_DAYS = 30

    @staticmethod
    def _guess_mimetype(path: Path) -> str:
        ext = path.suffix.lower()
        overrides = {
            ".json": "application/json",
            ".jsonl": "application/x-ndjson",
            ".csv": "text/csv",
            ".zip": "application/zip",
            ".pdf": "application/pdf",
            ".txt": "text/plain",
            ".xml": "application/xml",
            ".html": "text/html",
        }
        if ext in overrides:
            return overrides[ext]
        guessed, _ = mimetypes.guess_type(path.name)
        return guessed or "application/octet-stream"

    def _prune_old_staging_folders(
        self,
        *,
        retention_days: int,
        reference_date: date | None = None,
    ) -> int:
        if retention_days <= 0:
            return 0
        if not (hasattr(self.client, "list_folders") and hasattr(self.client, "trash_item")):
            return 0

        ref_dt = reference_date or datetime.now(ZoneInfo("Asia/Kolkata")).date()
        cutoff_dt = ref_dt - timedelta(days=retention_days)
        protected_eod = set(session_window(ref_dt))
        pruned = 0

        staging_root_id = self.client.ensure_folder("staging")
        for job_folder in self.client.list_folders(staging_root_id):
            job_folder_id = str(job_folder["id"])
            for date_folder in self.client.list_folders(job_folder_id):
                folder_name = str(date_folder.get("name", ""))
                if len(folder_name) == 10 and folder_name[4] == "-" and folder_name[7] == "-":
                    try:
                        folder_dt = date.fromisoformat(folder_name)
                    except ValueError:
                        continue
                    # Keep 60 normal EOD sessions even when holidays span more than 30 calendar days.
                    # If the calendar cannot establish the window, defer EOD pruning.
                    keep_eod = job_folder["name"] == "ingest-eod" and (
                        len(protected_eod) < EOD_WINDOW_SESSIONS or folder_dt in protected_eod
                    )
                    if (job_folder["name"] in ("pipeline-evening", "pipeline-postmarket")
                            and (len(protected_eod) < EOD_WINDOW_SESSIONS or folder_dt in protected_eod)):
                        # Dated learning snapshots are required beyond the staging retention period.
                        continue
                    if folder_dt < cutoff_dt and not keep_eod:
                        self.client.trash_item(str(date_folder["id"]))
                        pruned += 1
        return pruned

    def sync_up(
        self,
        *,
        retention_days: int | None = None,
        reference_date: date | None = None,
    ) -> dict[str, int]:
        eod_root = self.staging_dir / "ingest-eod"
        archive_failures: dict[str, str] = {}
        if self.recovered_packages:
            from titan.storage.recovery_store import publish_packages
            publish_packages(self.client, self.recovered_packages)
        if eod_root.is_dir() and self._job in (None, "run-evening", "ingest-eod"):
            sessions = [eod_root / self._session_date] if self._session_date else sorted(eod_root.iterdir())
            for directory in sessions:
                if directory.is_dir() and re.fullmatch(r"\d{4}-\d{2}-\d{2}", directory.name):
                    try:
                        publish_eod_session(self.client, directory)
                    except OSError as exc:
                        archive_failures[directory.name] = str(exc)
                        logger.error("Preserving remote staging for %s: %s", directory.name, exc)
        ledger_folder_id = self.client.ensure_folder("ledger")
        ledgers_pushed = 0
        if self.ledger_dir.exists():
            for p in sorted(self.ledger_dir.glob("*.jsonl")):
                self.client.upsert_bytes(
                    ledger_folder_id,
                    p.name,
                    p.read_bytes(),
                    mimetype="application/x-ndjson",
                )
                ledgers_pushed += 1

        manifests_pushed = 0
        staging_files_pushed = 0
        folder_cache: dict[tuple[str, ...], str] = {}
        if self.staging_dir.exists():
            for p in sorted(self.staging_dir.rglob("*")):
                if not p.is_file() or p.name.startswith(".") or p.name.endswith(".tmp"):
                    continue
                parts = p.relative_to(self.staging_dir).parts
                if len(parts) >= 3 and parts[0] == "ingest-eod" and parts[1] in archive_failures:
                    continue
                raw = p.read_bytes()
                previous = self._downloaded_eod_hashes.get(p)
                if previous is not None and hashlib.sha256(raw).digest() == previous:
                    continue  # This run consumed the archived input without producing a revision.
                rel_parts = parts[:-1]
                cache_key = ("staging", *rel_parts)
                target_folder = folder_cache.get(cache_key)
                if target_folder is None:
                    target_folder = self.client.ensure_path(list(cache_key))
                    folder_cache[cache_key] = target_folder
                if p.name == "same_cutoff_baseline.json":
                    existing = self.client.find_file(target_folder, p.name, require_unique=True)
                    if existing:
                        if self.client.download_bytes(existing["id"]) != raw:
                            raise ValueError("Refusing to overwrite a different frozen baseline")
                        continue
                    fid, _ = self.client.create_bytes(target_folder, p.name, raw, mimetype="application/json")
                    if self.client.download_bytes(fid) != raw:
                        raise ValueError("Baseline readback failed")
                    staging_files_pushed += 1
                    manifests_pushed += 1
                    continue
                self.client.upsert_bytes(
                    target_folder,
                    p.name,
                    raw,
                    mimetype=self._guess_mimetype(p),
                )
                staging_files_pushed += 1
                if p.name in STAGING_MANIFEST_NAMES:
                    manifests_pushed += 1

        processed_dir = self.staging_dir.parent / "processed"
        processed_files_pushed = 0
        if processed_dir.exists():
            processed_folder_id = self.client.ensure_folder("processed")
            from titan.storage.evidence_store import publish_index, INDEX
            index = processed_dir / INDEX
            evidence = None
            if (index.is_file() and self._processed_inputs.get(INDEX) != hashlib.sha256(index.read_bytes()).digest()
                    and self._job in ("run-evening", "run-morning", "pipeline-evening", "pipeline-morning")):
                evidence = publish_index(self.client, index)
            for p in sorted(processed_dir.glob("*.json")):
                if p.name == INDEX and evidence:
                    continue
                if p.name.startswith(".") or p.name.endswith(".tmp") or p.name in {
                    "sop_v3_bse_filing_reviews.json", "sop_v3_route8_reference.json", "sop_v3_route8_inputs.json", "sop_v3_classification_additions.json", "sop_v3_sme_profiles.json",
                                "sop_v3_route8_delivery_2026-12-16.json", "sop_v3_coverage_inputs.json"
                }:
                    continue
                if self._processed_inputs.get(p.name) == hashlib.sha256(p.read_bytes()).digest():
                    continue
                self.client.upsert_bytes(
                    processed_folder_id,
                    p.name,
                    p.read_bytes(),
                    mimetype="application/json",
                )
                processed_files_pushed += 1

            if evidence:
                self.client.upsert_bytes(processed_folder_id, INDEX, evidence, mimetype="application/json")
                processed_files_pushed += 1

        if archive_failures:
            raise OSError(f"EOD archive publication failed; pruning skipped: {archive_failures}")
        days = self.DEFAULT_STAGING_RETENTION_DAYS if retention_days is None else retention_days
        staging_folders_pruned = self._prune_old_staging_folders(
            retention_days=days,
            reference_date=reference_date,
        )

        logger.info(
            "Drive sync_up complete | ledgers=%d | staging_files=%d | staging_manifests=%d | processed_files=%d | staging_pruned=%d",
            ledgers_pushed,
            staging_files_pushed,
            manifests_pushed,
            processed_files_pushed,
            staging_folders_pruned,
        )
        return {
            "ledgers_pushed": ledgers_pushed,
            "manifests_pushed": manifests_pushed,
            "staging_files_pushed": staging_files_pushed,
            "processed_files_pushed": processed_files_pushed,
            "staging_folders_pruned": staging_folders_pruned,
        }


def _cli_main() -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="python -m titan.storage.gdrive")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_down = sub.add_parser("sync-down")
    p_down.add_argument("--dry-run", action="store_true")
    p_down.add_argument("--lookback", type=int, default=5)
    p_archive = sub.add_parser("archive-eod", help="Import original dated staging directories into EOD history")
    p_archive.add_argument("sessions", nargs="+", type=Path, metavar="YYYY-MM-DD")
    args = parser.parse_args()

    cfg = GDriveConfig.from_env()
    if cfg is None:
        print("ERROR: Drive env config not set (TITAN_GDRIVE_*).")
        return 2
    svc = build_drive_service(cfg)
    client = GoogleDriveClient(svc, cfg.root_folder_id)
    if args.cmd == "archive-eod":
        complete = True
        for directory in args.sessions:
            saved = publish_eod_session(client, directory)
            print(json.dumps({"directory": str(directory), "verified_exchanges": sorted(saved)}))
            if len(saved) != 2:
                complete = False
        return 0 if complete else 1
    sync = GoogleDriveStateSync(client)
    sync.sync_down(eod_lookback=args.lookback, dry_run=args.dry_run)
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli_main())
