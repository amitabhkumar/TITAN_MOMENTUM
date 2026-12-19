"""Cutoff-aware inventory. A missing file never shortens the 60-session denominator."""
import csv
from datetime import date, datetime, time
import hashlib
import json
import math
from zipfile import BadZipFile

from titan.common.calendar_gate import IST
from titan.ingest.nse_market_data import parse_indices_close_csv, validate
from titan.ingest.prior_close import checked_price_file
from titan.ingest import sector_closes
from titan.storage.eod_history import bundle_paths, session_window, verified_eod_members
from titan.storage.eod_support import delivery_rows, staged_supplement, reviewed_delivery

ERRORS = (csv.Error, OSError, LookupError, TypeError, ValueError, AttributeError, BadZipFile, OverflowError)
FEEDS = ("NSE", "BSE", "indices", "delivery")


def supplemental(base, day, kind, cutoff, receipts, available):
    name = day.strftime("SCBSEALL%d%m.zip" if kind == "delivery" else "ind_close_all_%d%m%Y.csv")
    key = f"{day}/{name}"
    if not available or available > cutoff or available < datetime.combine(day, time(15, 30), IST):
        raise ValueError("Not available at cutoff")
    body = (base / key).read_bytes()
    if hashlib.sha256(body).hexdigest() != receipts[key]["sha256"]:
        raise ValueError("Supplement checksum mismatch")
    return available, body


def inventory(data, signal, cutoff):
    root = data.staging_dir.parent.parent
    archive = root.parent / "eod_history"
    base = archive / "support"
    days = session_window(date.fromisoformat(signal))
    data.index_history.clear()
    data.verified_delivery = {}
    try:
        restore = json.loads((archive / ".restore.json").read_bytes())
        conflicts = restore["window"].get("conflicts", {}) if (
            restore["job_session_date"] == data.session_date and
            datetime.fromisoformat(restore["cutoff"]) <= cutoff) else {}
    except ERRORS:
        conflicts = {}
    try:
        receipts = json.loads((base / "sources.json").read_bytes())
        available = datetime.fromisoformat((base / "available_at").read_text())
    except ERRORS:
        receipts, available = {}, None
    rows, gaps = {}, {feed: [] for feed in FEEDS}
    for day in days:
        raw = root / "ingest-eod" / str(day)
        row = rows[str(day)] = {}
        for feed in FEEDS:
            def read(folder):
                if feed in ("NSE", "BSE"):
                    acquired, members = verified_eod_members(folder, feed)
                    return acquired, members[bundle_paths(day, feed)[0]]
                if folder == root.parent / "processed":
                    recovery = reviewed_delivery(folder, day, cutoff)
                    if recovery is None:
                        raise ValueError("No reviewed recovery")
                    at = json.loads((folder / f"sop_v3_route8_delivery_{day}.json").read_bytes())["received_at"]
                    return datetime.fromisoformat(at), recovery
                if folder == archive:
                    from titan.ingest.market_recovery import verify_extra
                    return verify_extra((archive / feed / str(day)).read_bytes(), day, feed, cutoff)
                if folder == base:
                    return supplemental(base, day, feed, cutoff, receipts, available)
                if feed == "indices":
                    body, when = checked_price_file(folder / "nse_market_data",
                        day.strftime("ind_close_all_%d%m%Y.csv"), "indices", day, cutoff)
                    return datetime.fromisoformat(when), body
                body, = staged_supplement(folder, cutoff).values()
                feeds = json.loads((folder / "ingest_summary.json").read_bytes())["steps"]["bse_data"]
                receipt, = [x for x in feeds["manifest"]["datasets"] if x["dataset"] == "delivery"]
                return datetime.fromisoformat(receipt["finished_at"]), body

            options = [archive / feed / str(day), raw] if feed in ("NSE", "BSE") else [base, raw]
            if feed in ("indices", "delivery") and (archive / feed / str(day)).is_file():
                options.append(archive)
            if feed == "delivery" and (root.parent / "processed" / f"sop_v3_route8_delivery_{day}.json").is_file():
                options.append(root.parent / "processed")
            if feed == "indices" and str(day) == signal:
                options.append(data.staging_dir)
            valid, errors = [], []
            for folder in dict.fromkeys(options):
                if not folder.is_dir():
                    continue
                try:
                    at, body = read(folder)
                    if not datetime.combine(day, time(15, 30), IST) <= at <= cutoff:
                        raise ValueError("Outside cutoff")
                    if feed == "indices":
                        validate(body, "indices", day)
                    if feed == "delivery":
                        delivery_rows(body, day)
                    valid.append((at, hashlib.sha256(body).hexdigest(), body))
                except ERRORS as exc:
                    errors.append(type(exc).__name__ if isinstance(exc, OSError) else str(exc))
            if feed == "delivery" and len({x[1] for x in valid}) > 1:
                errors.append("Conflicting original delivery copies")
                valid.clear()
            disputed = conflicts.get(str(day), {}).get(feed)
            if disputed:
                valid = [entry for entry in valid if entry[0] > datetime.fromisoformat(disputed)]
                if not valid:
                    gaps[feed].append(str(day))
                    row[feed] = {"gap": "conflicting archive revisions"}
                    continue
            if not valid or len({digest for _, digest, _ in valid}) != 1:
                gaps[feed].append(str(day))
                row[feed] = {"gap": "Conflicting copies" if valid else ", ".join(errors) or "Missing"}
                continue
            at, digest, body = min(valid)
            row[feed] = dict(available_at=at.astimezone(IST).isoformat(), sha256=digest)
            if feed == "delivery":
                data.verified_delivery[str(day)] = body
            if feed == "indices":
                data.index_history[str(day)] = {name: index.close_value
                    for name, index in parse_indices_close_csv(body).items()
                    if index.close_value and index.close_value > 0 and math.isfinite(index.close_value)}
    data.history_health = dict(cutoff=cutoff.isoformat(), signal_session=signal, required=60,
        sessions=list(rows), confirmed_calendar_sessions=len(days), gaps=gaps,
        counts={key: len(days)-len(value) for key, value in gaps.items()},
        core_files_verified=len(days) == 60 and not any(gaps.values()), receipts=rows)
    sector_closes.include(data, root.parent / "issuer_reference" / sector_closes.FILE, cutoff)


def comparisons(data, metrics, sector_indices=None):
    sessions = data.history_health.get("sessions", [])
    for record in metrics:
        if (len(sessions) < 21 or len(set(sessions[:21])) != 21
                or record.get("signal_session", sessions[0]) != sessions[0]
                or record["adjustment_status"] != "Verified"):
            continue
        sector = (sector_indices.get(record["listing_id"]) if sector_indices is not None
                  else record["sector"])
        for kind, name in [("Index", "Nifty 50"), ("Sector", sector)]:
            if not name:
                continue
            values = []
            end = sessions[0]
            last = data.index_history.get(end, {}).get(name.upper())
            for n in (1, 3, 5, 20):
                first = data.index_history.get(sessions[n], {}).get(name.upper())
                valid = all(type(v) in (int, float) and math.isfinite(v) and v > 0 for v in (first, last))
                pct = 100 * (last / first - 1) if valid else None
                stock = record["values"].get(f"return_{n}_pct")
                excess = (stock - pct if pct is not None and type(stock) in (int, float)
                          and math.isfinite(stock) else None)
                values.append(dict(sessions=n, start_session=sessions[n], end_session=end,
                    comparator_pct=pct, excess_pp=excess, gap=None if excess is not None else "Comparable closes missing"))
            if any(v["excess_pp"] is not None for v in values):
                record["comparisons"].append(dict(kind=kind, name=name, peer_listing_id=None,
                    evidence_ids=["history-index"] + (["sector-map"] if kind == "Sector" else []),
                    returns=values, peer_results_status="N/A"))
