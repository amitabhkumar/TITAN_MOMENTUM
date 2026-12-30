"""Offline, prior-session-only NSE recovery. No current scan, access or publication authority.

An independently pinned private build supplies the original price file and manifest,
a separate ingest-morning security master with both original receipts, and a dated
recovery inventory. No synthetic EQUITY_L, combined source receipt or new download.
"""
from __future__ import annotations

import argparse
import csv
import gzip
from hashlib import sha256
import io
import json
from pathlib import Path
import re
import zlib
from datetime import date, datetime, time

from titan.common.calendar_gate import IST, load_exchange_calendar, next_trading_day
from titan.ingest.nse_access import populate_universe_from_nse_master
from titan.ingest.nse_market_data import _archive_urls, parse_equity_delivery_csv, validate
from titan.pipeline.primary_evidence import _object, instant
from titan.pipeline.reference_checks import dated_master
from titan.storage.eod_history import session_window, verified_eod_members
from titan.storage.nse_historical_identity import udiff_name

CALENDARS = Path(__file__).resolve().parents[1] / "calendars"


def _require(condition, reason):
    if not condition:
        raise ValueError("NSE history: " + reason)


def _json(path):
    return json.loads(path.read_bytes(), object_pairs_hook=_object)


def _hash(path):
    with path.open("rb") as src:
        digest = sha256()
        while block := src.read(1024 * 1024):
            digest.update(block)
        return digest.hexdigest()


def eligible(day, signal_day, venue, local, archive, conflict_at):
    """A recovery is never a source for a signal date or a competing archive revision."""
    if venue != "NSE" or day >= signal_day or conflict_at is not None or archive.exists() or archive.is_symlink():
        return False
    recovery = CALENDARS / "history" / str(day)
    if not recovery.is_dir():
        return False
    for p in (local / "reference_data/EQUITY_L.csv", local / "nse_market_data" / udiff_name(day)):
        if p.exists() or p.is_symlink():
            return False
    return True


def recover(day: date, cutoff: datetime, local: Path | None = None, *, quarantined=None):
    """Read one complete supplemental group. Require an unambiguous identity for each admitted price."""
    base = CALENDARS / "history" / str(day)
    _require(session_window(day, 1) == [day], "not a confirmed normal session")
    following = next_trading_day(str(day))
    morning = base / "ingest-morning" / following
    market = base / "nse_market_data"
    name = f"sec_bhavdata_full_{day:%d%m%Y}.csv"
    master = morning / "nse_reports" / f"NSE_CM_security_{day:%d%m%Y}.csv.gz"
    manifest = master.parent / "manifest.json"
    summary = morning / "ingest_summary.json"
    receipt = base / "recovery.json"
    required = {market/name, market/"manifest.json", master, manifest, summary}
    paths = set(base.rglob("*"))
    _require(not any(p.is_symlink() for p in paths | {base, base.parent})
             and {p for p in paths if not p.is_dir()} == required | {receipt}
             and all(p.is_file() and 0 < p.stat().st_size <= 50_000_000 for p in required | {receipt})
             and receipt.stat().st_size < 64_000, "missing, extra, symlinked or oversized file")
    recovery = _json(receipt)
    hashes = {str(p.relative_to(base)): _hash(p) for p in sorted(required)}
    _require(recovery["session"] == str(day) and recovery["scope"] == "PRIOR_NORMAL_SESSION_ONLY"
             and recovery["sha256"] == hashes, "recovery identity or digest mismatch")
    available = instant(recovery["prepared_at"])
    _require(cutoff.utcoffset() is not None and available <= cutoff, "recovery unavailable at cutoff")
    price = _json(market / "manifest.json")
    [rec] = [r for r in price["datasets"] if r.get("dataset") == "equity_delivery" or r.get("file") == name]
    observed = rec["observation"]
    urls = _archive_urls("equity_delivery", name, rec["planned_source"])
    _require(rec["dataset"] == "equity_delivery" and rec["file"] == name
             and rec["status"] == "VALIDATED_DATED_CSV" and rec["required_date"] == price["report_date"] == str(day)
             and observed["state"] == "RECEIVED" and observed["exact_url"] is True
             and observed["exact_filename"] is True and observed["download_url"] == rec["source"] in urls
             and observed["archive_host"] == rec["source"].split("/")[2], "price source, filename or date")
    close = datetime.combine(day, time(15, 30), IST)
    _require(close <= instant(price["started_at"]) <= instant(observed["clicked_at_utc"])
             <= instant(observed["received_at_utc"]) == instant(rec["retrieval_utc"])
             <= instant(price["finished_at"]) <= available, "price acquisition times")
    raw = (market / name).read_bytes()
    info = validate(raw, "equity_delivery", day)
    _require(all(rec[k] == info[k] for k in ("bytes", "rows", "source_date", "sha256")), "price receipt")
    if local is not None:
        other = local / "nse_market_data" / name
        _require(not other.is_symlink() and (not other.exists() or _hash(other) == info["sha256"]),
                 "conflicting local prices")
    meta, report = _json(summary), _json(manifest)
    [item] = [r for r in report["datasets"] if r.get("filename") == master.name]
    _require(meta["steps"]["nse_reports"]["manifest"] == report
             and report["requested_date"] == report["report_date"] == str(day)
             and close <= instant(report["started_at"]) <= instant(item["retrieved_at"])
             <= instant(report["finished_at"]) <= instant(meta["finished_at_ist"]) <= available,
             "master acquisition or receipt mismatch")
    try:
        # Original production trust route checks job/date, source, active listings, both
        # compressed and expanded digests, bounded decompression and unique listing keys.
        ids = dated_master(morning, str(day), available, active_only=True)
        prices = parse_equity_delivery_csv(raw)
        keys = {(r.symbol, r.series) for r in prices}
        _require(len(keys) == len(prices), "duplicate price key")
        # An opt-in recovery inventory can explicitly quarantine a price whose ticker
        # is entirely absent. Never infer an alias, discard a damaged listing or
        # normalize a series mismatch. Unmodified receipts retain all-or-nothing checks.
        missing = keys - ids.keys()
        declared = recovery.get("quarantined_absent_keys", [])
        _require(declared == [list(k) for k in sorted(missing)],
                 "missing, ambiguous or deleted price identity; invalid quarantine")
        excluded = {symbol for symbol, series in missing}
        if missing:
            _require(quarantined is not None and len(excluded) == len(missing)
                     and all(symbol and series for symbol, series in missing),
                     "missing quarantine sink or ambiguous ticker")
        kept = keys - missing
        _require(kept and len({ids[k] for k in kept}) == len(kept),
                 "missing or ambiguous price identity")
        with gzip.open(master, "rt", encoding="utf-8-sig", newline="") as source:
            reader = csv.DictReader(source, strict=True)
            _require(reader.fieldnames and len(set(reader.fieldnames)) == len(reader.fieldnames)
                     and {"FinInstrmId", "FinInstrmNm", "DelFlg"} <= set(reader.fieldnames), "master headers")
            matched = []
            for row in reader:
                key = row["TckrSymb"].strip(), row["SctySrs"].strip()
                _require(key[0] not in excluded, "quarantined ticker exists in master")
                if key not in kept:
                    continue
                _require(None not in row and None not in row.values() and row["DelFlg"] == "N"
                         and row["ISIN"].strip() == ids[key] and row["FinInstrmId"].isdigit()
                         and row["FinInstrmNm"].strip(), "master row")
                # Exclude entitlements, funds and other instruments from ordinary price history.
                if re.fullmatch(r"INE[A-Z0-9]{4}01[A-Z0-9]{2}[0-9]", ids[key]) and not key[0].endswith(("-RE", "-RT")):
                    matched.append(row)
    except (EOFError, zlib.error) as exc:
        raise ValueError("NSE history: damaged master") from exc
    registry = populate_universe_from_nse_master(matched)
    _require(registry._by_isin, "no ordinary matched listings")
    hashes["recovery.json"] = _hash(receipt)
    if missing:
        prices = [p for p in prices if (p.symbol, p.series) in kept]
        quarantined.extend(sorted(missing))
    return prices, registry, available, hashes


def verify_release(through: date, required: list[date], cutoff: datetime):
    """Run against the actual private build and image. Reject missing continuity inputs."""
    days = session_window(through, 51)
    _require(len(days) == 51 and days[0] == through, "unconfirmed release window")
    _, special, _ = load_exchange_calendar()
    result = {"through": str(through), "special": {}, "history": {}}
    for s in sorted(special):
        if not days[-1] < date.fromisoformat(s) < through:
            continue
        folder = CALENDARS / "continuity" / s
        proof = {}
        for venue in ("NSE", "BSE"):
            at, members = verified_eod_members(folder, venue)
            _require(at <= cutoff, "continuity unavailable at cutoff")
            proof.update({k: sha256(v).hexdigest() for k, v in members.items()})
        _require(not any(p.is_symlink() for p in [folder, folder.parent, *folder.rglob("*")])
                 and {str(p.relative_to(folder)) for p in folder.rglob("*") if p.is_file()} == set(proof),
                 "unexpected continuity contents")
        result["special"][s] = proof
    for d in required:
        _require(d in days[1:], "recovery outside prior-only window")
        held = []
        prices, registry, at, hashes = recover(d, cutoff, quarantined=held)
        result["history"][str(d)] = dict(rows=len(prices), ordinary=len(registry._by_isin),
                                          prepared_at=at.isoformat(), hashes=hashes)
        if held:
            result["history"][str(d)]["quarantined"] = held
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--through", required=True, type=date.fromisoformat)
    parser.add_argument("--require", action="append", default=[], type=date.fromisoformat)
    args = parser.parse_args()
    print(json.dumps(verify_release(args.through, args.require, datetime.now(IST)), sort_keys=True))
