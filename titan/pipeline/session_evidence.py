"""Audit dated NSE snapshots separately from research and trading permissions."""
from collections import Counter
from datetime import datetime
import hashlib
import json
import re

from titan.common.calendar_gate import previous_trading_day
from titan.ingest.nse_access import reconciled_record_to_access_status


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def _index(symbol, series, isin):
    return json.dumps([symbol, series, isin], separators=(",", ":"))


def session_rows(payload, signal, target):
    """Don't allow a different date, venue, ISIN or duplicate to support reuse."""
    try:
        return _checked_rows(payload, signal, target)
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError, RecursionError):
        return {}, {"Malformed snapshot": 1}


def _checked_rows(payload, signal, target):
    entries = {}
    rejected = Counter()
    if payload.get("report_date") != signal or payload.get("target_date") != target:
        return {}, {"Wrong report or target date": 1}
    master = payload.get("master") or {}
    if master.get("file_date") != signal or master.get("status") != "VALIDATED_DOWNLOAD":
        return {}, {"Unverified master": 1}
    seen, duplicates = set(), set()
    for row in payload.get("records") or []:
        key = row.get("symbol"), row.get("series")
        if key in seen:
            duplicates.add(key)
        seen.add(key)
    for row in payload.get("records") or []:
        master = row.get("master_snapshot") or {}
        gs = row.get("gsm_esm_constraints") or {}
        sym, ser, isin = row.get("symbol"), row.get("series"), master.get("isin")
        if (sym, ser) in duplicates:
            rejected["Duplicate symbol and series"] += 1
        elif (not isinstance(sym, str) or not isinstance(ser, str) or not sym or not ser
              or (sym, ser) != (master.get("symbol"), master.get("series"))
              or not re.fullmatch("IN[A-Z0-9]{9}[0-9]", str(isin or ""))):
            rejected["Unverified identity"] += 1
        elif any(t != target for t in (row.get("target_date"), row.get("reg1_effective_date"),
                                       gs.get("effective_date"))):
            rejected["Effective date mismatch"] += 1
        else:
            mode = master.get("session_mode") or "UNKNOWN"
            normal = reconciled_record_to_access_status(row).label.value
            if (master.get("normal_market_eligible") is False or master.get("blockers")
                    or gs.get("blockers") or mode in {"PERIODIC_CALL_AUCTION", "IPO_SPECIAL_PREOPEN",
                                                       "RELIST_SPECIAL_PREOPEN"}):
                normal = "Unavailable"
            elif normal not in {"Constrained", "Unavailable"}:
                normal = "Unknown"
            entries[_index(sym, ser, isin)] = {
                "sha": digest(row), "normal_market": normal, "mode": mode,
                "open": row.get("pending_checks") or [],
            }
    return entries, dict(rejected)


def _distinct(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate field")
    return result


def prior_snapshot(file, freeze, session, cutoff):
    # Read the last digest before normal replacement. A stale or missing
    # receipt yields no matches. Do not infer a parent from a filename.
    if not freeze or not freeze.durably_frozen or not re.fullmatch("[0-9a-f]{64}", freeze.json_sha256):
        return None
    if file.stat().st_size > 32 * 1024 * 1024:
        return None
    doc = json.loads(file.read_bytes(), object_pairs_hook=_distinct)
    rec = doc["run_metadata"]
    saved = doc["pdf_delivery"]
    anchor = doc["nse_session_evidence"]["anchor"]
    if (rec["mode"] != "EVENING_DISCOVERY" or rec["session_date"] != previous_trading_day(session)
            or rec["artifact_basename"] != freeze.artifact_basename
            or saved["frozen_sha256"] != freeze.json_sha256 or saved["durably_frozen"] is not True
            or anchor["parent"] != freeze.json_sha256 or anchor["target"] != session
            or anchor["signal"] != rec["session_date"]
            or anchor["rows_sha256"] != digest(anchor["rows"])
            or not isinstance(anchor["rows"], dict)
            or not (datetime.fromisoformat(freeze.verified_at_ist)
                    <= datetime.fromisoformat(doc["generated_at_ist"]) <= cutoff)):
        return None
    return anchor["rows"]


def audit(staged, report, signal, target, prior_file, prior_freeze, cutoff, evening, research):
    result = {"access_clearance": False, "forecast_credit": False, "target": target,
              "signal": signal, "status": "NO_DATA", "scope": "Dated NSE snapshots only. "
              "No live trading eligibility, alternate-session permission or research closure."}
    if staged is None or not staged.nse_access_comparison:
        return result
    entries, issues = staged.nse_access_comparison
    result.update(validated_rows=len(entries), held=issues, normal_market_counts=dict(Counter(
        x["normal_market"] for x in entries.values())))
    if not entries:
        return result
    result["special_and_unavailable"] = [
        {"listing": json.loads(k), "mode": v["mode"], "normal_market": v["normal_market"]}
        for k, v in entries.items() if v["normal_market"] == "Unavailable"]
    if evening:
        rows = {k: v["sha"] for k, v in entries.items()}
        rec = report.freeze_record
        if rec.durably_frozen and re.fullmatch("[0-9a-f]{64}", rec.json_sha256):
            result.update(status="SNAPSHOT_ONLY", anchor={"signal": signal, "target": target,
                          "parent": rec.json_sha256, "rows": rows, "rows_sha256": digest(rows)})
        else:
            result["status"] = "UNVERIFIED_PARENT"
        return result
    try:
        old = prior_snapshot(prior_file, prior_freeze, target, cutoff)
    except (ValueError, AttributeError, KeyError, OSError, TypeError, OverflowError, RecursionError):
        old = None
    unchanged = {k for k, v in entries.items() if old and old.get(k) == v["sha"]}
    result["status"] = "COMPARED" if old else "PRIOR_UNVERIFIED"
    if old:
        result.update(unchanged=len(unchanged), changed=len(old.keys() & entries.keys()) - len(unchanged),
                      missing=len(old.keys() - entries.keys()), new=len(entries.keys() - old.keys()))
    access_only = set()
    if (research and research.get("status") == "INTEGRATED" and prior_freeze
            and research.get("parent_sha256") == prior_freeze.json_sha256):
        work = research.get("current_worklist") or {}
        access_only = {k for k in work.get("access_only_ids", [])
                       if work.get("review_required", {}).get(k) == ["check access"]}
    details = {}
    for item in report.pending_items:
        if item.pending_id not in access_only:
            continue
        sec = item.security
        key = _index(sec.ticker, sec.series, sec.isin)
        row = entries.get(key) if sec.exchange == "NSE" else None
        if row:
            details[item.pending_id] = {**row, "unchanged": key in unchanged}
        else:
            details[item.pending_id] = {"unchanged": False, "normal_market": "Unknown",
                                        "open": ["Exact NSE target listing unverified"]}
    result.update(access_only=details, unmatched_access_ids=sorted(access_only - details.keys()))
    return result
