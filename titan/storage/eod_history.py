"""Immutable, independently verified NSE and BSE session bundles for the EOD archive."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import re
import tempfile
import zipfile
import zlib
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from titan.common.calendar_gate import IST, _load_calendar_year_metadata, load_exchange_calendar
from titan.common.nse_sources import corporate_action_source
from titan.ingest.bse_bhavcopy import validate as validate_bse
from titan.ingest.nse_market_data import market_attempt_name, validate as validate_nse
from titan.storage import dated_sme
from titan.storage.nse_historical_identity import identity_master, udiff_name

logger = logging.getLogger(__name__)
EOD_WINDOW_SESSIONS = 60
MAX_MEMBER = 50_000_000  # Same ceiling as the BSE source collector.
MAX_BUNDLE = 80_000_000
_NAME = re.compile(r"eod-v([12])_(\d{4}-\d{2}-\d{2})_(NSE|BSE)_(\d{8}T\d{12}Z)_([a-f0-9]{64})\.zip")


@dataclass(frozen=True)
class BundleKey:
    session: date
    exchange: str
    available_at: datetime
    digest: str


def parse_bundle_name(name: str) -> BundleKey | None:
    match = _NAME.fullmatch(name)
    if not match:
        return None
    version, session, exchange, stamp, digest = match.groups()
    if version == "2" and exchange != "NSE":
        return None
    try:
        at = datetime.strptime(stamp, "%Y%m%dT%H%M%S%fZ").replace(tzinfo=timezone.utc)
        return BundleKey(date.fromisoformat(session), exchange, at, digest)
    except ValueError:
        return None


def session_window(end: date, limit: int = EOD_WINDOW_SESSIONS) -> list[date]:
    """Most recent confirmed normal sessions ending on or before end, newest first."""
    holidays, special, _ = load_exchange_calendar()
    covered, provisional = _load_calendar_year_metadata()
    confirmed = covered - provisional
    dates = []
    cursor = end
    while len(dates) < limit and cursor.year in confirmed:
        if cursor.weekday() < 5 and cursor.isoformat() not in holidays and cursor.isoformat() not in special:
            dates.append(cursor)
        cursor -= timedelta(days=1)
    return dates


def bundle_paths(session: date, exchange: str) -> tuple[str, ...]:
    """Required paths relative to staging/ingest-eod/YYYY-MM-DD."""
    if exchange == "NSE":
        return (f"nse_market_data/sec_bhavdata_full_{session:%d%m%Y}.csv", "nse_market_data/manifest.json",
                "reference_data/EQUITY_L.csv", "reference_data/fetch_reference_data_summary.json", "ingest_summary.json")
    if exchange == "BSE":
        return (f"bse_bhavcopy/BhavCopy_BSE_CM_0_0_0_{session:%Y%m%d}_F_0000.csv", "bse_bhavcopy/manifest.json")
    raise ValueError(f"Unknown EOD exchange: {exchange}")


def _ca_path(session: date) -> str:
    return f"reference_data/ca_feed_{session:%d%m%Y}.csv"


def _receipt(raw: bytes) -> dict:
    result = json.loads(raw)
    if not isinstance(result, dict):
        raise ValueError("Expected a source receipt object")
    return result


def _timestamp(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError("Missing acquisition timezone")
    return stamp.astimezone(timezone.utc)


def _check_file(record: dict, path: str, body: bytes, status: str) -> None:
    if (not isinstance(record, dict) or record.get("status") != status
            or (record.get("file") or record.get("filename")) != Path(path).name
            or record.get("sha256") != hashlib.sha256(body).hexdigest()):
        raise ValueError(f"Failed status, filename or SHA-256 check on {path}")


def _check_ca(reference: dict, path: str, body: bytes) -> None:
    record = reference["fetches"]["ca_feed"]
    _check_file(record, path, body, "ok")
    if not corporate_action_source(record.get("source_url", "")):
        raise ValueError("Unexpected corporate-action source")
    reader = csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
    if not {"symbol", "isin", "ex_date", "price_factor", "ca_type", "needs_manual_review"}.issubset(reader.fieldnames or []):
        raise ValueError("Invalid corporate-action CSV schema")


def _verified_time(day: date, exchange: str, members: dict[str, bytes]) -> datetime:
    required = bundle_paths(day, exchange)
    price_name, manifest_name = required[:2]
    prices = members[price_name]
    price_manifest = _receipt(members[manifest_name])
    if price_manifest.get("report_date", day.isoformat()) != day.isoformat():
        raise ValueError("Receipt report date differs from session")
    price_time = _timestamp(price_manifest["finished_at"])
    if price_time < datetime.combine(day, time(15, 30), IST):
        raise ValueError("EOD receipt predates the market close")
    if exchange == "BSE":
        _check_file(price_manifest, price_name, prices, "VALIDATED_DOWNLOAD")
        _, info = validate_bse(prices, day)
        if any(k in price_manifest and price_manifest[k] != info[k] for k in ("rows", "bytes")):
            raise ValueError("Conflicting BSE BhavCopy receipt")
        return price_time

    matches = [r for r in price_manifest["datasets"] if isinstance(r, dict) and r.get("file") == Path(price_name).name]
    if len(matches) != 1:
        raise ValueError("Expected a single NSE equity-delivery receipt")
    _check_file(matches[0], price_name, prices, "VALIDATED_DATED_CSV")
    price_info = validate_nse(prices, "equity_delivery", day)
    if any(k in matches[0] and matches[0][k] != price_info[k] for k in ("rows", "bytes", "source_date")):
        raise ValueError("Conflicting NSE equity-delivery receipt")
    identity_path = "nse_market_data/" + udiff_name(day)
    if identity_path in members:
        receipt = price_manifest["historical_identity"]
        identity_master(day, members[identity_path], prices, receipt, price_time)
        return price_time
    master_name, ref_name, ingest_name = required[2:]
    reference = _receipt(members[ref_name])
    ingest = _receipt(members[ingest_name])
    if ingest.get("date_tag", day.isoformat()) != day.isoformat() or ingest.get("job", "ingest-eod") != "ingest-eod":
        raise ValueError("Wrong reference acquisition job/session")
    started = _timestamp(reference["generated_at_ist"])
    completed = _timestamp(ingest["finished_at_ist"])
    if started.astimezone(IST).date() != day or started > completed:
        raise ValueError("Invalid listing-master acquisition times")
    master = members[master_name]
    _check_file(reference["fetches"]["equity_l"], master_name, master, "ok")
    reader = csv.DictReader(io.StringIO(master.decode("utf-8-sig")))
    reader.fieldnames = [(k or "").strip().upper() for k in reader.fieldnames or ()]
    if (not {"SYMBOL", "SERIES"}.issubset(reader.fieldnames)
            or not {"ISIN NUMBER", "ISIN"}.intersection(reader.fieldnames)
            or not any((r.get("SYMBOL") or "").strip() and (r.get("ISIN NUMBER") or r.get("ISIN") or "").strip() for r in reader)):
        raise ValueError("Empty or invalid NSE listing master")
    ca = _ca_path(day)
    if ca in members:
        _check_ca(reference, ca, members[ca])
    return max(price_time, completed)


def _read_member(path: Path) -> bytes:
    if path.stat().st_size > MAX_MEMBER:
        raise ValueError(f"Oversized EOD source {path.name}")
    with path.open("rb") as stream:
        raw = stream.read(MAX_MEMBER + 1)
    if len(raw) > MAX_MEMBER:
        raise ValueError(f"Oversized EOD source {path.name}")
    return raw


def prior_nse_price_receipt(directory: Path, names: Iterable[str]) -> str | None:
    """After a failed acquisition, find the first preserved receipt for the same CSV bytes."""
    price, manifest = bundle_paths(date.fromisoformat(directory.name), "NSE")[:2]
    try:
        latest = _receipt(_read_member(directory / manifest))
        if latest.get("status") not in ("BLOCKED", "PARTIAL_OR_BLOCKED"):
            return None
        if any(isinstance(r, dict) and r.get("file") == Path(price).name and r.get("status") == "VALIDATED_DATED_CSV"
               for r in latest.get("datasets", [])):
            return None
        prefix = "attempt-" + hashlib.sha256(_read_member(directory / price)).hexdigest() + "-"
        return min((name for name in names if name.startswith(prefix)
                    and re.fullmatch(r"\d{8}T\d{12}Z-[a-f0-9]{64}\.json", name[len(prefix):])), default=None)
    except (OSError, TypeError, ValueError):
        return None


def verified_eod_members(directory: Path, exchange: str) -> tuple[datetime, dict[str, bytes]]:
    """Verify the dated prices and required identity receipts, including preserved acquisitions."""
    day = date.fromisoformat(directory.name)
    required = bundle_paths(day, exchange)
    identity_path = "nse_market_data/" + udiff_name(day)
    if (exchange == "NSE" and not (directory / required[2]).is_file()
            and (directory / identity_path).is_file()):
        required = (*required[:2], identity_path)
    members = {p: _read_member(directory / p) for p in required}
    if exchange == "NSE":
        market = directory / "nse_market_data"
        prior = prior_nse_price_receipt(directory, (path.name for path in market.iterdir()))
        if prior:
            receipt = _read_member(market / prior)
            if market_attempt_name(_receipt(receipt), receipt) != prior:
                raise ValueError("NSE acquisition receipt identity mismatch")
            members[required[1]] = receipt
    return _verified_time(day, exchange, members), members


def build_eod_bundle(directory: Path, exchange: str) -> tuple[str, bytes] | None:
    """A failed acquisition yields no bundle. A failed optional CA feed leaves intact NSE prices."""
    day = date.fromisoformat(directory.name)
    if session_window(day, 1) != [day]:
        return None
    try:
        available, members = verified_eod_members(directory, exchange)
        ca = _ca_path(day)
        recovered = "nse_market_data/" + udiff_name(day) in members
        if exchange == "NSE" and not recovered and (directory / ca).is_file():
            try:
                optional = _read_member(directory / ca)
                _check_ca(_receipt(members["reference_data/fetch_reference_data_summary.json"]), ca, optional)
                members[ca] = optional
            except (OSError, LookupError, TypeError, ValueError, csv.Error) as exc:
                logger.warning("Omitting unverified %s/%s: %s", day, ca, exc)
        extra = dated_sme.filename(day)
        if exchange == "NSE" and not recovered and (directory / extra).is_file():
            try:
                raw_cm = _read_member(directory / extra)
                dated_sme.verified(day, raw_cm, _receipt(members["ingest_summary.json"]), available)
                members[extra] = raw_cm
            except (OSError, LookupError, TypeError, AttributeError, ValueError, csv.Error) as exc:
                logger.warning("Ignoring unverified optional SME master %s: %s", day, exc)
        if sum(map(len, members.values())) > MAX_BUNDLE:
            raise ValueError("Oversized EOD source group")
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w") as archive:
            for name in sorted(members):
                # Fixed timestamp/order keep the immutable filename stable on repeated runs.
                info = zipfile.ZipInfo(name)
                archive.writestr(info, members[name], compress_type=zipfile.ZIP_DEFLATED)
        raw = output.getvalue()
        if len(raw) > MAX_BUNDLE:
            raise ValueError("Oversized compressed EOD bundle")
        digest = hashlib.sha256(raw).hexdigest()
        version = 2 if recovered else 1
        return f"eod-v{version}_{day}_{exchange}_{available:%Y%m%dT%H%M%S%fZ}_{digest}.zip", raw
    except (OSError, LookupError, TypeError, ValueError, csv.Error, zipfile.BadZipFile) as exc:
        logger.warning("EOD archive gap for %s %s: %s", day, exchange, exc)
        return None


def restore_eod_bundle(name: str, raw: bytes, directory: Path) -> None:
    """Verify the complete acquisition before publishing its dedicated per-exchange shadow directory."""
    key = parse_bundle_name(name)
    if (key is None or session_window(key.session, 1) != [key.session] or len(raw) > MAX_BUNDLE
            or hashlib.sha256(raw).hexdigest() != key.digest
            or directory.name != key.session.isoformat() or directory.parent.name != key.exchange):
        raise ValueError("Invalid archive identity, size, destination date or digest")
    required = set(bundle_paths(key.session, key.exchange))
    allowed = required | ({_ca_path(key.session), dated_sme.filename(key.session)} if key.exchange == "NSE" else set())
    if name.startswith("eod-v2_"):
        required = set(bundle_paths(key.session, "NSE")[:2]) | {"nse_market_data/" + udiff_name(key.session)}
        allowed = required
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            infos = archive.infolist()
            names = {i.filename for i in infos}
            if (len(names) != len(infos) or not required <= names <= allowed
                    or any(i.compress_type != zipfile.ZIP_DEFLATED or i.file_size > MAX_MEMBER or i.flag_bits & 1
                           for i in infos)
                    or sum(i.file_size for i in infos) > MAX_BUNDLE):
                raise ValueError("Unexpected EOD archive members or sizes")
            members = {i.filename: archive.read(i) for i in infos}
        if dated_sme.filename(key.session) in members:
            dated_sme.verified(key.session, members[dated_sme.filename(key.session)],
                               _receipt(members["ingest_summary.json"]), key.available_at)
        if _verified_time(key.session, key.exchange, members) != key.available_at:
            raise ValueError("Bundle acquisition time disagrees with source receipts")
    except (OSError, LookupError, TypeError, ValueError, csv.Error, zipfile.BadZipFile, zlib.error, EOFError) as exc:
        raise ValueError(f"Invalid {key.exchange} archive for {key.session}: {exc}") from exc

    directory.parent.mkdir(parents=True, exist_ok=True)
    if directory.is_symlink():
        raise ValueError("EOD shadow target is a symlink")
    if directory.is_dir():
        files = {str(p.relative_to(directory)) for p in directory.rglob("*") if p.is_file()}
        if files == set(members) and all((directory / k).read_bytes() == v for k, v in members.items()):
            return
    with tempfile.TemporaryDirectory(prefix=".eod-", dir=directory.parent) as tmp:
        prepared = Path(tmp) / "ready"
        for rel, payload in members.items():
            target = prepared / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
        previous = Path(tmp) / "previous"
        if directory.exists():
            # Quarantine the previous complete group, or an incomplete extraction from an older release.
            directory.rename(previous)
        try:
            prepared.rename(directory)
        except OSError:
            if previous.exists() and not directory.exists():
                previous.rename(directory)
            raise
