"""Publish immutable EOD acquisitions and restore a cutoff-specific, bounded local history."""

from __future__ import annotations

import logging
import shutil
import zipfile
import tempfile
from collections import defaultdict
from datetime import date, datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

from titan.storage.eod_history import (
    EOD_WINDOW_SESSIONS, build_eod_bundle, bundle_paths, parse_bundle_name, prior_nse_price_receipt,
    restore_eod_bundle, session_window,
)

from titan.storage.eod_support import hydrate_support, roll_support

if TYPE_CHECKING:
    from titan.storage.gdrive import GoogleDriveClient

EXCHANGES = ("NSE", "BSE")
MAX_PACKAGE_READS = len(EXCHANGES) * EOD_WINDOW_SESSIONS
# A small, separate allowance for a second, equivalent v1 representation.
MAX_TWIN_READS = 8


def _files_by_name(items: list[dict]) -> dict[str, str]:
    """Legacy Drive permits duplicate names. A mutable path must resolve unambiguously."""
    result = {}
    duplicate = set()
    for item in items:
        name = item["name"]
        if name in result:
            duplicate.add(name)
        result[name] = item["id"]
    return {name: fid for name, fid in result.items() if name not in duplicate}


class _LegacyStaging:
    """Lazy metadata lookup restricted to the retained, exchange-specific source paths."""

    def __init__(self, client: GoogleDriveClient):
        self.client = client
        self.folders = {}
        self.files = {}

    def child(self, parent: str | None, name: str) -> str | None:
        if parent is None:
            return None
        if parent not in self.folders:
            self.folders[parent] = {}
            self.folders[parent] = _files_by_name(self.client.list_folders(parent))
        return self.folders[parent].get(name)

    def package(self, day: date, exchange: str) -> tuple[str, bytes] | None:
        staging = self.child(self.client.root_folder_id, "staging")
        day_id = self.child(self.child(staging, "ingest-eod"), day.isoformat())
        if day_id is None:
            return None
        required = bundle_paths(day, exchange)
        optional = (f"reference_data/ca_feed_{day:%d%m%Y}.csv",) if exchange == "NSE" else ()
        selected = {}
        for relative in required + optional:
            path = Path(relative)
            parent = self.child(day_id, path.parent.name) if path.parent.name else day_id
            if parent is not None and parent not in self.files:
                self.files[parent] = {}
                self.files[parent] = _files_by_name(self.client.list_files(parent))
            fid = self.files.get(parent, {}).get(path.name)
            if fid is None:
                if relative in required:
                    return None
            else:
                selected[relative] = fid

        with tempfile.TemporaryDirectory(prefix="titan-eod-seed-") as tmp:
            directory = Path(tmp) / day.isoformat()
            for relative, fid in selected.items():
                target = directory / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(self.client.download_bytes(fid))
            if exchange == "NSE":
                files = self.files[self.child(day_id, "nse_market_data")]
                prior = prior_nse_price_receipt(directory, files)
                if prior:
                    (directory / "nse_market_data" / prior).write_bytes(self.client.download_bytes(files[prior]))
            return build_eod_bundle(directory, exchange)


def publish_eod_session(client: GoogleDriveClient, directory: Path) -> dict:
    """Save each validated exchange independently, including later original-source revisions."""
    if not directory.is_dir():
        return {}
    try:
        day = date.fromisoformat(directory.name)
    except ValueError:
        return {}
    if session_window(day, 1) != [day]:
        return {}
    stored = {}
    failures = []
    folder = None
    for exchange in EXCHANGES:
        bundle = build_eod_bundle(directory, exchange)
        if bundle is None:
            continue
        name, raw = bundle
        from googleapiclient.errors import HttpError

        if folder is None:
            try:
                folder = client.ensure_folder("eod_history")
                existing = {item["name"] for item in client.list_files(folder)}
            except (OSError, HttpError) as exc:
                raise OSError(f"Could not open EOD archive for {day}: {exc}") from exc
        if name not in existing:
            try:
                client.upsert_bytes(folder, name, raw, mimetype="application/zip")
            except (OSError, HttpError) as exc:
                failures.append(f"{exchange}: {exc}")
                continue
        stored[exchange] = name
    if failures:
        # The other exchange was attempted; the caller must retain staging after an archive write failure.
        raise OSError(f"Could not archive EOD acquisition for {day}: {'; '.join(failures)}")
    if len(stored) == 2:
        try:
            extra = roll_support(directory, datetime.now(timezone.utc))
            if extra:
                client.upsert_bytes(folder, *extra, mimetype="application/zip")
        except (ValueError, OSError, HttpError, LookupError, TypeError, zipfile.BadZipFile) as exc:
            logging.getLogger(__name__).warning("Core supplement incomplete for %s: %s", day, exc)
    return stored


def restore_nse_twins(packages: dict[str, bytes], destination: Path) -> str:
    """Accept only a verified v1 package and its otherwise identical copy without optional CA."""
    if len(packages) != 2 or destination.parent.name != "NSE":
        raise ValueError("Expected two NSE acquisitions")
    day = date.fromisoformat(destination.name)
    ca = f"reference_data/ca_feed_{day:%d%m%Y}.csv"
    times = set()
    richer = None
    with tempfile.TemporaryDirectory(prefix="titan-eod-compare-") as tmp:
        folders = []
        for i, (name, raw) in enumerate(packages.items()):
            key = parse_bundle_name(name)
            if key is None or not name.startswith("eod-v1_"):
                raise ValueError("Only v1 has an optional corporate-action feed")
            folder = Path(tmp) / str(i) / "NSE" / str(day)
            restore_eod_bundle(name, raw, folder)
            times.add(key.available_at)
            folders.append(folder)
            if (folder / ca).is_file():
                if richer is not None:
                    raise ValueError("Both copies contain a corporate-action feed")
                richer = name
        left, right = folders
        if len(times) != 1 or richer is None or any(
            (left / path).read_bytes() != (right / path).read_bytes() for path in bundle_paths(day, "NSE")
        ):
            raise ValueError("Required members or acquisition times differ")
    restore_eod_bundle(richer, packages[richer], destination)
    return richer


def _restore_group(client, archive, versions, legacy, directory, exchange, cutoff, destination, max_reads, twin_budget=None):
    """Select by original availability, reserving transfer capacity for other exchange sessions."""
    from googleapiclient.errors import HttpError

    day = date.fromisoformat(directory.name)
    warnings = []
    prepared = {}
    reads = seeded = 0

    def add(bundle):
        nonlocal seeded
        if bundle is None:
            return
        name, raw = bundle
        prepared[name] = raw
        if name not in versions:
            key = parse_bundle_name(name)
            assert key is not None
            # Do not seed a thinner representation of an already indexed acquisition.
            same_time = any(at == key.available_at for at, _ in versions.values())
            versions[name] = (key.available_at, None)
            if same_time and exchange == "NSE" and name.startswith("eod-v1_"):
                return
            try:
                fid, _ = client.upsert_bytes(archive, name, raw, mimetype="application/zip")
            except (HttpError, OSError) as exc:
                warnings.append(f"Could not persist verified input: {exc}")
            else:
                versions[name] = (key.available_at, fid)
                seeded += 1

    if directory.is_dir():
        add(build_eod_bundle(directory, exchange))
    attempted = set()
    # The first pass uses already indexed or local bytes. Only a gap opens legacy staging.
    for legacy_pass in (False, True):
        if legacy_pass:
            try:
                add(legacy.package(day, exchange))
            except (HttpError, OSError) as exc:
                warnings.append(f"Legacy acquisition unavailable: {exc}")

        by_time = defaultdict(list)
        for name, (at, _) in versions.items():
            if at <= cutoff:
                by_time[at].append(name)
        times = sorted(by_time, reverse=True)
        for at in (times if legacy_pass else times[:1]):
            names = by_time[at]
            if len(names) == 2 and exchange == "NSE" and all(n.startswith("eod-v1_") for n in names):
                needed = sum(n not in prepared for n in names)
                allow_extra = bool(twin_budget and twin_budget[0] > 0 and needed == 2)
                if needed <= max_reads + int(allow_extra):
                    try:
                        copies = {}
                        for n in names:
                            if n in prepared:
                                copies[n] = prepared[n]
                            else:
                                reads += 1
                                if allow_extra and reads == 2:
                                    twin_budget[0] -= 1
                                copies[n] = client.download_bytes(versions[n][1])
                        chosen = restore_nse_twins(copies, destination)
                    except (HttpError, OSError, ValueError) as exc:
                        warnings.append(f"Cannot prove equivalent NSE inputs: {exc}")
                    else:
                        warnings.append(f"Identical required members, retained optional CA: {chosen}")
                        return True, reads, seeded, warnings, None
            if len(names) != 1:
                warnings.append("Conflicting archive revisions at the same acquisition time")
                return False, reads, seeded, warnings, at.isoformat()
            name = names[0]
            source = (name, name in prepared)
            if source in attempted:
                continue
            attempted.add(source)
            try:
                if name in prepared:
                    raw = prepared[name]
                else:
                    if reads >= max_reads:
                        warnings.append("Archive package read budget reached")
                        continue
                    reads += 1
                    raw = client.download_bytes(versions[name][1])
                restore_eod_bundle(name, raw, destination)
            except (HttpError, OSError, ValueError) as exc:
                warnings.append(f"Could not restore acquisition {at.isoformat()}: {exc}")
            else:
                return True, reads, seeded, warnings, None
    return False, reads, seeded, warnings or ["No verified acquisition available at cutoff"], None


def hydrate_eod_history(
    client: GoogleDriveClient, *, staging_dir: Path, signal_session: date, cutoff: datetime,
    context_session: date | None = None,
) -> dict:
    """Restore a verified window with 120 ordinary reads and up to eight additional twin checks."""
    if cutoff.utcoffset() is None:
        raise ValueError("Historical EOD cutoff must include its timezone")
    days = (session_window(signal_session) if context_session is None
            else [day for day in session_window(signal_session, 1) if day == context_session])
    shadow = staging_dir.parent / "eod_history"
    # Cloud Run may reuse its local disk. A later run's shadow must never supply a backdated run.
    for exchange in EXCHANGES:
        cache = shadow / exchange
        if cache.exists():
            shutil.rmtree(cache)

    from googleapiclient.errors import HttpError

    by_pair = defaultdict(dict)
    archive_error = ""
    files = []
    try:
        archive = client.ensure_folder("eod_history")
        files = client.list_files(archive)
        for item in files:
            key = parse_bundle_name(item["name"])
            if key is not None and key.session in days:
                by_pair[key.session, key.exchange][item["name"]] = (key.available_at, item["id"])
    except (HttpError, OSError) as exc:
        archive_error = f"Could not list immutable EOD archive: {exc}"

    support = hydrate_support(client, files, days if not context_session else [], shadow, cutoff)
    if not context_session:
        from titan.storage.recovery_store import restore_extras
        restore_extras(client, files, shadow, days, cutoff)
    legacy = _LegacyStaging(client)
    restored = dict.fromkeys(EXCHANGES, 0)
    missing = {}
    if context_session is not None and not days:
        missing[str(context_session)] = dict.fromkeys(EXCHANGES, "Last trading session is outside the confirmed normal-session archive")
    recovery = {}
    conflicts = {}
    full_dates = []
    partial_dates = []
    remote_reads = seeded = 0
    twin_budget = [MAX_TWIN_READS]
    indexed = {pair for pair, versions in by_pair.items() if any(at <= cutoff for at, _ in versions.values())}
    for day in days:
        day_gaps = {}
        local = staging_dir / "ingest-eod" / day.isoformat()
        for exchange in EXCHANGES:
            if archive_error:
                day_gaps[exchange] = "Archive index unavailable"
                continue
            pair = (day, exchange)
            indexed.discard(pair)
            ok, reads, added, issues, conflict_time = _restore_group(
                client, archive, by_pair[pair], legacy, local, exchange, cutoff,
                shadow / exchange / day.isoformat(), MAX_PACKAGE_READS + MAX_TWIN_READS - twin_budget[0] - remote_reads - len(indexed),
                twin_budget,
            )
            remote_reads += reads
            seeded += added
            if not ok:
                day_gaps[exchange] = "; ".join(issues)
                if conflict_time is not None:
                    conflicts.setdefault(day.isoformat(), {})[exchange] = conflict_time
            else:
                restored[exchange] += 1
                if issues:
                    recovery.setdefault(day.isoformat(), {})[exchange] = issues
        if day_gaps:
            missing[day.isoformat()] = day_gaps
            if len(day_gaps) == 1:
                partial_dates.append(day.isoformat())
        else:
            full_dates.append(day.isoformat())

    return {
        "signal_session": days[0].isoformat() if days else (str(context_session) if context_session else None),
        "cutoff": cutoff.isoformat(), "requested_sessions": 1 if context_session else EOD_WINDOW_SESSIONS,
        "confirmed_calendar_sessions": len(days), "support": support,
        "verified_dates": full_dates, "partial_dates": partial_dates,
        "restored_by_exchange": restored, "archive_packages_read": remote_reads,
        "twin_reads": MAX_TWIN_READS - twin_budget[0], "packages_seeded": seeded, "missing": missing, "recovery": recovery,
        "conflicts": conflicts, "archive_error": archive_error,
    }
