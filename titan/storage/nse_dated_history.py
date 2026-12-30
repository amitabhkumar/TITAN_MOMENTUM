"""Offline, prior-session-only NSE recovery. No current scan, access or publication authority.

An independently pinned private build supplies the original price file and manifest,
a separate ingest-morning security master with both original receipts, and a dated
recovery inventory. No synthetic EQUITY_L, combined source receipt or new download.
"""
from __future__ import annotations

import argparse
from collections import Counter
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
from titan.storage.listing_history import bridges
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
        counts = Counter((p.symbol, p.series) for p in prices)
        keys = set(counts)
        absent = keys - ids.keys()
        # A declared quarantine is a signed-off description of the original
        # mismatch. It must match exactly even after a later correction.
        if "quarantined_absent_keys" in recovery:
            _require(recovery["quarantined_absent_keys"] == [list(k) for k in sorted(absent)],
                     "missing, ambiguous or deleted price identity; invalid quarantine")
        excluded = {symbol for symbol, series in absent}
        _require(all(symbol and series for symbol, series in absent), "empty listing")
        aliases, prepared, pin = bridges(CALENDARS, day, cutoff, info["sha256"],
                                         item["sha256"], ids, prices) if absent else ({}, None, None)
        held = {k for k, n in counts.items() if n != 1}
        # Do not take the first of two labels for one security and series.
        # Two different trading series must never be collapsed together.
        resolved = {k: ids[k] for k in keys - absent}
        targets = {}
        for old, (new, series, instrument) in aliases.items():
            key = new, series
            if old in absent and old[1] == series and key in ids:
                resolved[old] = ids[key]
                targets[key] = old, instrument
        duplicates = Counter((isin, k[1]) for k, isin in resolved.items())
        held.update(k for k, isin in resolved.items() if duplicates[isin, k[1]] != 1)
        held.update(keys - resolved.keys())
        included = set()
        used = False
        with gzip.open(master, "rt", encoding="utf-8-sig", newline="") as source:
            reader = csv.DictReader(source, strict=True)
            _require(reader.fieldnames and len(set(reader.fieldnames)) == len(reader.fieldnames)
                     and {"FinInstrmId", "FinInstrmNm", "DelFlg"} <= set(reader.fieldnames), "master headers")
            matched = []
            for row in reader:
                key = row["TckrSymb"].strip(), row["SctySrs"].strip()
                if key[0] in excluded:
                    _require("quarantined_absent_keys" not in recovery,
                             "missing, ambiguous or deleted price identity; ticker exists in master")
                if key not in resolved and key not in targets:
                    continue
                original = key
                if key in targets:
                    key, instrument = targets[key]
                    if row["FinInstrmId"] != instrument:
                        held.add(key)
                        continue
                if key in held:
                    continue
                _require(None not in row and None not in row.values() and row["DelFlg"] == "N"
                         and row["ISIN"].strip() == resolved[key] and row["FinInstrmId"].isdigit()
                         and row["FinInstrmNm"].strip(), "master row")
                included.add(key)
                # Keep the historical label in the derived registry. No mutation
                # of the master, original price, or its recovery inventory.
                if original != key:
                    row = dict(row, TckrSymb=key[0])
                    used = True
                if re.fullmatch(r"INE[A-Z0-9]{4}01[A-Z0-9]{2}[0-9]", resolved[key]) and not key[0].endswith(("-RE", "-RT")):
                    matched.append(row)
        _require(included and keys == included | held and not included & held,
                 "missing, ambiguous or deleted price identity")
        _require(not held or quarantined is not None, "missing quarantine sink")
        if used:
            hashes["symbol_history.json"] = pin
            available = max(available, prepared)
    except (EOFError, zlib.error) as exc:
        raise ValueError("NSE history: damaged master") from exc
    registry = populate_universe_from_nse_master(matched)
    _require(registry._by_isin, "no ordinary matched listings")
    hashes["recovery.json"] = _hash(receipt)
    if held:
        prices = [p for p in prices if (p.symbol, p.series) in included]
        quarantined.extend(sorted(held))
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
