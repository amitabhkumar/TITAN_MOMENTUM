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

from titan.common.calendar_gate import _load_calendar_year_metadata, load_exchange_calendar, previous_trading_day
from titan.storage.eod_history import EOD_WINDOW_SESSIONS, session_window
from titan.storage.eod_sync import hydrate_eod_history, publish_eod_session
from titan.storage.frozen_history import sync_frozen_history


logger = logging.getLogger("titan.storage.gdrive")

DRIVE_SCOPES = ["https://www.googleapis.com/auth/drive"]
ISOLATED_DRIVE_SCOPE = "https://www.googleapis.com/auth/drive.file"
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


def _isolated_drive() -> bool:
    from titan.pipeline.execution_identity import isolated_context
    return isolated_context(os.environ)


def _isolated_credentials(config: GDriveConfig, oauth):
    from google.auth.credentials import Credentials

    class IsolatedCredentials(Credentials):
        def __init__(self):
            super().__init__()
            self.refresh_token = config.refresh_token
            self.granted_scopes = None

        def refresh(self, request):
            # Reject reuse after a failed refresh. google-auth can retain the last
            # granted_scopes if a subsequent response omits scope, so each grant
            # is obtained on a fresh object before its token reaches the transport.
            previous = self.refresh_token
            self.token = self.expiry = self.granted_scopes = self.refresh_token = None
            if not previous or not _isolated_drive() or config != GDriveConfig.from_env():
                raise ValueError("Unverified isolated Drive credentials")
            candidate = oauth(
                token=None, refresh_token=previous, token_uri=TOKEN_URI,
                client_id=config.client_id, client_secret=config.client_secret,
                scopes=[ISOLATED_DRIVE_SCOPE],
            )
            candidate.refresh(request)
            if (candidate.granted_scopes != [ISOLATED_DRIVE_SCOPE]
                    or not candidate.token or not candidate.expiry or not candidate.valid):
                raise ValueError("Unverified isolated Drive grant")
            self.refresh_token = candidate.refresh_token
            self.granted_scopes = candidate.granted_scopes
            self.expiry = candidate.expiry
            self.token = candidate.token

    return IsolatedCredentials()


def build_drive_service(config: GDriveConfig) -> Any:
    from google.auth.transport.requests import Request
    from google.oauth2.credentials import Credentials
    from googleapiclient.discovery import build

    from requests import Session

    class DriveCredentials(Credentials):
        def refresh(self, request):
            # A long-lived upload transport may have a stale connection to the
            # token endpoint. Use a fresh, isolated transport before sending data.
            # Never replay the Drive operation on an auth failure.
            with Session() as session:
                return super().refresh(Request(session=session))

    if _isolated_drive():
        creds = _isolated_credentials(config, DriveCredentials)
    else:
        creds = DriveCredentials(
            token=None,
            refresh_token=config.refresh_token,
            token_uri=TOKEN_URI,
            client_id=config.client_id,
            client_secret=config.client_secret,
            scopes=DRIVE_SCOPES,
        )
    creds.refresh(None)
    return build("drive", "v3", credentials=creds, cache_discovery=False)


class GoogleDriveClient:
    """Thin wrapper over Google Drive API v3 scoped to TITAN_MOMENTUM_STRATEGY root."""

    def __init__(self, service: Any, root_folder_id: str) -> None:
        self.service = service
        self.root_folder_id = root_folder_id
        self._isolated = _isolated_drive()
        self._folder_cache: dict[tuple[str, str], str] = {}

    @staticmethod
    def _escape_query(value: str) -> str:
        return value.replace("\\", "\\\\").replace("'", "\\'")

    def _isolated_folders(self, parent: str, name: str | None = None) -> list[dict[str, Any]]:
        """Validate pre-provisioned children, including every dated staging ancestor.

        A drive.file listing can hide existing children. Never infer permission
        to create a replacement from an empty result or reuse a stale path.
        """
        from titan.pipeline.execution_identity import require_test_resource

        require_test_resource(parent)
        if parent != self.root_folder_id and parent not in self._folder_cache.values():
            raise ValueError("Unverified isolated Drive parent")
        # Include same-name files and shortcuts so collisions fail closed.
        query = (f"name = '{self._escape_query(name)}'" if name is not None else
                 f"(mimeType = '{FOLDER_MIME}' or mimeType = 'application/vnd.google-apps.shortcut')")
        query += f" and '{self._escape_query(parent)}' in parents and trashed = false"
        folders = []
        pending = {}
        seen = set()
        token = None
        while True:
            result = self.service.files().list(
                q=query, pageSize=2 if name is not None else 200, pageToken=token,
                fields="nextPageToken,incompleteSearch,files(id,name,mimeType,parents,trashed,"
                       "modifiedTime,shortcutDetails,isAppAuthorized,shared,ownedByMe)",
            ).execute(num_retries=0)
            if (not isinstance(result, dict) or result.get("incompleteSearch") is not False
                    or not isinstance(result.get("files"), list)):
                raise ValueError("Incomplete isolated Drive listing")
            token = result.get("nextPageToken")
            if name is not None and (token or len(result["files"]) != 1):
                raise ValueError("Missing or ambiguous isolated Drive folder")
            for item in result["files"]:
                if (not isinstance(item, dict) or not isinstance(item.get("name"), str)
                        or not item["name"] or (name is not None and item["name"] != name)
                        or item.get("parents") != [parent] or item.get("mimeType") != FOLDER_MIME
                        or item.get("trashed") is not False or "shortcutDetails" in item
                        or item.get("isAppAuthorized") is not True or item.get("shared") is not False
                        or item.get("ownedByMe") is not True):
                    raise ValueError("Unverified isolated Drive folder")
                ident = item.get("id")
                require_test_resource(ident)
                key = (parent, item["name"])
                if (ident in (parent, self.root_folder_id) or key in pending or ident in pending.values()
                        or self._folder_cache.get(key, ident) != ident
                        or (key not in self._folder_cache and ident in self._folder_cache.values())):
                    raise ValueError("Conflicting isolated Drive folder identity")
                pending[key] = ident
                folders.append(item)
            if not token:
                break
            if not isinstance(token, str) or token in seen:
                raise ValueError("Invalid isolated Drive page token")
            seen.add(token)
        self._folder_cache.update(pending)
        return folders

    def ensure_folder(self, name: str, parent_id: str | None = None) -> str:
        if self._isolated:
            if not isinstance(name, str) or not name:
                raise ValueError("Missing isolated Drive folder name")
            parent = self.root_folder_id if parent_id is None else parent_id
            return self._isolated_folders(parent, name)[0]["id"]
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
                    fields="nextPageToken, files(id, name, webViewLink, createdTime, modifiedTime, md5Checksum, sha256Checksum, version, description)",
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
        if self._isolated:
            return self._isolated_folders(folder_id)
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
        if self._isolated:
            raise ValueError("Isolated Drive runs cannot trash items")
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
            .list(q=q, fields="nextPageToken, files(id, name, webViewLink, modifiedTime, md5Checksum, sha256Checksum, version, description)", pageSize=5)
            .execute()
        )
        files = res.get("files", [])
        if require_unique and (len(files) > 1 or res.get("nextPageToken")):
            raise ValueError(f"Cannot verify a unique Drive file named {filename}")
        return files[0] if files else None

    def committed_archive_id(self, folder_id: str, name: str, body: bytes, tag: str) -> str | None:
        """Single metadata check after an uncertain create. The caller still verifies the bytes."""
        item = self.find_file(folder_id, name, require_unique=True)
        if (not item or item.get("name") != name or not item.get("id")
                or item.get("description") != tag
                or item.get("sha256Checksum") != hashlib.sha256(body).hexdigest()
                or item.get("md5Checksum") != hashlib.md5(body, usedforsecurity=False).hexdigest()):
            return None
        return item["id"]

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


def _eod_lookback(folders, lookback, through, indices_only):
    """Apply the calendar only to dated price restoration. Keep news ingestion independent."""
    if lookback <= 0:
        return []
    if through is None or indices_only:
        return folders[-lookback:]
    holidays, special, _ = load_exchange_calendar()
    years, provisional = _load_calendar_year_metadata()
    confirmed = years - provisional
    expected = set()
    cursor = through
    while len(expected) < lookback:
        if cursor.year not in confirmed:
            logger.warning("EOD calendar unverified for %s. Retaining dated folder fallback", cursor.year)
            return folders[-lookback:]
        day = cursor.isoformat()
        if day in special or (cursor.weekday() < 5 and day not in holidays):
            expected.add(day)
        cursor -= timedelta(days=1)
    chosen = [(day, ident) for day, ident in folders if day in expected]
    present = {day for day, _ in chosen}
    if len(chosen) != len(present):
        raise ValueError("Ambiguous prior EOD session folder")
    for day in sorted(expected - present):
        logger.warning("No prior EOD staging folder for eligible session %s", day)
    return chosen


def _delivery_sessions(job, through):
    """Restore the preceding close even when a holiday intervenes or the last publication was held."""
    if through is None:
        return ()
    if job in ("run-morning", "pipeline-morning"):
        close = previous_trading_day((through + timedelta(days=1)).isoformat())
        # After a blocked evening the last digest may predate BOTH of these sessions.
        return close, previous_trading_day(close)
    if job in ("run-evening", "pipeline-evening"):
        # The current session is acquired separately. Do not prefill today's collector.
        return (previous_trading_day(through.isoformat()),)
    return ()


def _delivery_pair(drive, bse_dir, session):
    """Select exactly the collector's dated archive and receipt. Never borrow another date."""
    folders = [obj["id"] for obj in drive.list_folders(bse_dir) if obj["name"] == "delivery"]
    if len(folders) != 1:
        return []
    names = (f"00_SCBSEALL{session:%d%m}.zip", "manifest.json")
    files = [v for v in drive.list_files(folders[0]) if v["name"] in names]
    if len(files) != 2 or {v["name"] for v in files} != set(names) or len({v["id"] for v in files}) != 2:
        return []
    return sorted(files, key=lambda v: v["name"] == "manifest.json")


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
        self._publication_versions = {}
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
        if _isolated_drive():
            return fn(*args, **kwargs)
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
        )
        if self._job in ("run-morning", "run-evening", "pipeline-morning", "pipeline-evening"):
            dated_folders = _eod_lookback(dated_folders, lookback, through, indices_only)
        else:
            dated_folders = dated_folders[-lookback:]

        if not dated_folders:
            logger.info("staging/ingest-eod/ has no dated session folders — proceeding without prior EOD")
            return 0

        delivery_sessions = () if indices_only else _delivery_sessions(self._job, through)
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

            if not indices_only and "bse_data" in subfolders:
                master_dir = self._find_child_folder_id(subfolders["bse_data"], "security_master")
                if master_dir is not None:
                    master = self._call_with_retry(self.client.find_file, master_dir, "security_master.csv")
                    if master is not None:
                        files_to_pull.append(("bse_data/security_master", master))

                # Restore delivery beside the existing BSE price inputs. The standard
                # bse_delivery reader still enforces the receipt, cutoff, date, hashes and volume.
                if session_name in delivery_sessions:
                    try:
                        delivery = _delivery_pair(self.client, subfolders["bse_data"], date.fromisoformat(session_name))
                        if not delivery:
                            logger.warning("No unique BSE delivery pair for %s", session_name)
                        elif not dry_run:
                            directory = self.staging_dir / "ingest-eod" / session_name / "bse_data" / "delivery"
                            # Read both objects once before exposing either. Never upload restored bytes.
                            saved = [(directory / obj["name"], self.client.download_bytes(obj["id"])) for obj in delivery]
                            if any(path.exists() and path.read_bytes() != data for path, data in saved):
                                raise ValueError("Local delivery conflict")
                            directory.mkdir(parents=True, exist_ok=True)
                            for path, data in saved:
                                if not path.exists():
                                    path.write_bytes(data)
                                self._downloaded_eod_hashes[path] = hashlib.sha256(data).digest()
                            pulled += len(saved)
                    except Exception as exc:
                        # Optional delivery never authorizes a signal. The downstream reader
                        # reports unavailable or held when a verified pair is absent.
                        logger.warning("BSE delivery restore unavailable for %s (%s)", session_name, type(exc).__name__)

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
        self._daily_snapshot = None
        self._job = job
        self._session_date = session_date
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
        from titan.pipeline.publication_sync import versions
        processed_items = self.client.list_files(processed_folder_id)
        self._publication_versions = versions(processed_items)
        self._restored_processed = {}
        for item in processed_items:
            name = str(item.get("name", ""))
            if name.endswith(".json"):
                raw = self.client.download_bytes(str(item["id"]))
                (processed_dir / name).write_bytes(raw)
                self._restored_processed[name] = hashlib.sha256(raw).digest()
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
        if retention_days <= 0 or _isolated_drive():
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
                    if folder_dt < cutoff_dt and not keep_eod:
                        self.client.trash_item(str(date_folder["id"]))
                        pruned += 1
        return pruned

    def _push_staging(self, tasks):
        """Use independent transports only for the large daily diagnostic batches.
        Parent creation is serial. Hold manifests until every content write has returned.
        """
        from concurrent.futures import ThreadPoolExecutor
        from threading import local

        def upload(client, item):
            folder, path = item
            client.upsert_bytes(folder, path.name, path.read_bytes(), mimetype=self._guess_mimetype(path))

        if (self._job not in ("run-evening", "run-morning", "run-postmarket", "run-weekly") or len(tasks) < 16
                or type(self.client) is not GoogleDriveClient):
            for item in tasks:
                upload(self.client, item)
            return
        config = GDriveConfig.from_env()
        if not config or config.root_folder_id != self.client.root_folder_id:
            for item in tasks:
                upload(self.client, item)
            return
        if hasattr(self.client, "list_files") and hasattr(self.client, "create_bytes"):
            from titan.storage.staging_transfer import transfer
            transfer(self.client, lambda: GoogleDriveClient(build_drive_service(config), config.root_folder_id),
                     tasks, STAGING_MANIFEST_NAMES, self._guess_mimetype)
            return
        workers = local()
        def send(item):
            if not hasattr(workers, "client"):
                workers.client = GoogleDriveClient(build_drive_service(config), config.root_folder_id)
            upload(workers.client, item)

        manifests = []
        batch = []
        # Only independent small staging objects use the wider window. Keep
        # large bodies serial and commit every manifest after its content.
        keys = {(folder, path.name) for folder, path in tasks}
        if len(keys) != len(tasks):
            raise ValueError("Ambiguous staging destinations")
        with ThreadPoolExecutor(max_workers=4) as pool:
            for item in tasks:
                if item[1].name in STAGING_MANIFEST_NAMES or item[1].name == "manifest.json":
                    manifests.append(item)
                    continue
                size = item[1].stat().st_size
                if size > 1024 * 1024 and batch:
                    for future in batch:
                        future.result()
                    batch.clear()
                batch.append(pool.submit(send, item))
                if size > 1024 * 1024 or len(batch) == 4:
                    for future in batch:
                        future.result()
                    batch.clear()
            for future in batch:
                future.result()
        for item in sorted(manifests, key=lambda pair: pair[1].name == "ingest_summary.json"):
            upload(self.client, item)

    def _needs_publication(self, folder: Path) -> bool:
        """An empty historical archive sync has no review. Never skip a live or partial set."""
        from titan.pipeline.publication_sync import NAMES
        job = self._job or ""
        if job.startswith("run-"):
            return True
        if not job.startswith("pipeline-"):
            return False
        if not self._session_date or self._session_date >= datetime.now(ZoneInfo("Asia/Kolkata")).date().isoformat():
            return True
        return bool(self._publication_versions or any((folder / name).exists() for name in NAMES)
                    or any(self.frozen_dir.glob(f"TITAN_V3.0_{self._session_date}_*.json")))

    def publish_daily(self, context):
        """Consume the staged daily snapshot once, only after the worker returns."""
        from titan.pipeline.filing_publication import authorize
        from titan.pipeline.publication_sync import commit
        pending, self._daily_snapshot = self._daily_snapshot, None
        if pending is None:
            if self._needs_publication(self.staging_dir.parent / "processed"):
                raise ValueError("Missing staged review")
            return 0
        parent, raw = pending
        verified = authorize(self.client, raw, self._job, self.staging_dir, context)
        written = commit(self.client, parent, verified, self._publication_versions)
        logger.info("TITAN_DAILY_REVIEW_VERIFIED job=%s writes=%d", self._job, written)
        return written

    def sync_up(
        self,
        *,
        retention_days: int | None = None,
        reference_date: date | None = None,
    ) -> dict[str, int]:
        self._daily_snapshot = None
        daily_snapshot = None
        eod_root = self.staging_dir / "ingest-eod"
        archive_failures: dict[str, str] = {}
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
        staging_tasks = []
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
                staging_tasks.append((target_folder, p))
                staging_files_pushed += 1
                if p.name in STAGING_MANIFEST_NAMES:
                    manifests_pushed += 1

        self._push_staging(staging_tasks)
        processed_dir = self.staging_dir.parent / "processed"
        processed_files_pushed = 0
        publish_review = self._needs_publication(processed_dir)
        if publish_review and not processed_dir.is_dir():
            raise ValueError("Missing review publication directory")
        if processed_dir.exists():
            processed_folder_id = self.client.ensure_folder("processed")
            from titan.pipeline.publication_sync import NAMES, commit, snapshot
            for p in sorted(processed_dir.glob("*.json")):
                if p.name in NAMES:
                    continue  # Only the formal publisher owns these files.
                if p.name.startswith(("sop_v3_review_seed_", "sop_v3_open_questions_", "sop_v3_admitted_", "sop_v3_primary_")):
                    continue  # Private inputs are immutable. Preserve their availability time.
                if p.name.startswith(".") or p.name.endswith(".tmp") or p.name == "sop_v3_bse_filing_reviews.json":
                    continue
                # An input read during sync_down is never a fresh producer receipt.
                # Re-uploading it can erase a newer source and reset its availability.
                if getattr(self, "_restored_processed", {}).get(p.name) == hashlib.sha256(p.read_bytes()).digest():
                    continue
                self.client.upsert_bytes(
                    processed_folder_id,
                    p.name,
                    p.read_bytes(),
                    mimetype="application/json",
                )
                processed_files_pushed += 1
            if publish_review:
                raw = snapshot(processed_dir, self.frozen_dir, job=self._job, session=self._session_date)
                if archive_failures:
                    raise OSError("EOD archive incomplete. Review publication withheld.")
                if self._job in ("run-morning", "run-evening", "run-postmarket", "run-weekly",
                                 "pipeline-morning", "pipeline-evening", "pipeline-postmarket", "pipeline-weekly"):
                    daily_snapshot = processed_folder_id, raw
                else:
                    processed_files_pushed += commit(self.client, processed_folder_id, raw,
                                                     self._publication_versions)

        if archive_failures:
            raise OSError(f"EOD archive publication failed; pruning skipped: {archive_failures}")
        days = self.DEFAULT_STAGING_RETENTION_DAYS if retention_days is None else retention_days
        staging_folders_pruned = self._prune_old_staging_folders(
            retention_days=days,
            reference_date=reference_date,
        )

        self._daily_snapshot = daily_snapshot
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

    # Only the scheduled dispatch verifies the isolated credentials and folders.
    # Even sync-down can publish restored EOD history.
    if _isolated_drive():
        logger.error("Isolated Drive storage requires verified evening dispatch")
        return 1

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
