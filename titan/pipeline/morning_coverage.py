"""Audit same-day BSE publications without changing research, clocks or forecasts."""
from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import datetime
from pathlib import Path

from titan.common.calendar_gate import IST, MODE_CUTOFF_TIMES, RunMode
from titan.pipeline.staged_loader import (
    StagedSessionData, _announcement_public_time, _load_bse_announcements,
)

log = logging.getLogger(__name__)
ANCHOR = "sop_v3_bse_morning_capture.json"
SCHEMA = "TITAN_BSE_WINDOW_1"


def _digest(data) -> str:
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _stamp(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("Missing receipt timezone")
    return stamp.astimezone(IST)


def _cutoff(day: str) -> datetime:
    return _stamp(day + "T" + MODE_CUTOFF_TIMES[RunMode.MORNING_SCAN])


def _require(test, reason):
    if not test:
        raise ValueError(reason)


def _verify_mixed_eod(folder, summary, record, daily, rows):
    """Replay the collector's dated evidence. Never certify the morning cutoff."""
    from titan.ingest.bse_data import MAX_BYTES, _verify_deferred_pages, observe_announcement_count
    from titan.pipeline.review_contract import parse

    day = daily["date"]
    plan = summary["steps"]["bse_data"]["manifest"]["date_plan"]
    standalone = folder / "manifest.json"
    _require(summary["job"] == "ingest-eod" and summary["is_trading_day"] is True
             and day == plan["event_date"] == record["execution_calendar_date"]
             and plan["historical_replay"] is plan["announcement_window_truncated"] is False
             and record["pagination_stable"] is daily["pagination_stable"] is False
             and daily["mixed_count_verified"] is True and not daily.get("return_increase_at")
             and record["status"] == "VALIDATED_DATED_RECORDS"
             and record["unique_ids"] is record["record_dates_match"] is True
             and record["duplicate_records"] == 0 and record["access_errors"] == []
             and record["page_http_status"] == 200 and not record.get("error")
             and record["source_url"] == "https://www.bseindia.com/corporates/ann.html"
             and record["response_clock"] == "RESPONSE_AND_BODY_V1"
             and not standalone.is_symlink()
             and _digest(parse(standalone.read_bytes())) == _digest({
                 k: v for k, v in record.items() if k not in ("execution_calendar_date", "date_policy")}),
             "Unverified mixed announcement provenance")
    previous, end = _stamp(record["started_at"]), _stamp(record["finished_at"])
    _require(previous.date().isoformat() == day and _cutoff(day) <= previous <= end
             and _stamp(summary["started_at_ist"]) <= previous
             and end <= _stamp(summary["finished_at_ist"]) <= datetime.now(IST)
             and record["daily_reconciliation"][-1] == daily
             and record["requests"] == [q for d in record["daily_reconciliation"] for q in d["requests"]]
             and all(s["http_status"] == 200 for s in record["responses"]),
             "Incomplete or inconsistent mixed announcement run")
    by_hash = {}
    for response in record["responses"]:
        by_hash.setdefault(response.get("sha256"), []).append(response)
    for q in record["requests"]:
        stamp = _stamp(q["retrieved_at"])
        matches = [s for s in by_hash.get(q["sha256"], []) if
                   s["method"] == "GET" and (s["url"], s["bytes"]) == (q["url"], q["bytes"])
                   and previous < _stamp(s["response_observed_at"]) <= _stamp(s["retrieved_at"]) <= stamp]
        _require(q["http_status"] == 200 and stamp <= end and len(matches) == 1,
                 "No unique chronological announcement response")
        previous = stamp
    total, visits = daily["expected_rows"], daily["requests"]
    _require(type(total) is int and 100 < total <= 50000 and len(visits) == 2*((total+49)//50)-1,
             "Incomplete mixed announcement traversal")
    state, batches = {"requests": []}, []
    for i, request in enumerate(visits):
        back = i >= (total+49)//50
        page = len(visits)-i if back else i+1
        path = folder / (day + ("_ann_recheck_" if back else "_ann_page_") + f"{page:03d}.json")
        _require(path.name == request["file"] and not path.is_symlink() and path.is_file()
                 and 0 < path.stat().st_size == request["bytes"] <= MAX_BYTES,
                 "Unverified mixed announcement page")
        batch = parse(path.read_bytes())["Table"]
        batches.append(batch)
        state["requests"].append(request)
        count = request["official_rows"]
        observe_announcement_count(state, page, back, count, state.setdefault("expected_rows", count))
        state.setdefault("first_page_rows", len(batch))
    _require("deferred_count_at" in state and "return_increase_at" not in state,
             "Unsupported mixed announcement path")
    recovered, stable, counts = _verify_deferred_pages(folder, day, state, batches)
    outward = [row["NEWSID"] for page in batches[:(total+49)//50] for row in page]
    state.update(complete_stable_return=stable, observed_counts=counts,
                 prefix_count=total-counts[0], boundary_overlaps=len(outward)-len(set(outward)))
    keys = set(state) | {"initial_rows", "row_count_changes", "lower_count", "additional_reversals",
                         "return_growth_pages", "return_increase_at", "return_lag_evidence"}
    _require(_digest(state) == _digest({key: daily[key] for key in keys if key in daily})
             and _digest(recovered) == _digest(rows), "Mixed announcement replay disagrees")


def snapshot(directory: Path, job: str, day: str) -> dict:
    """Use the dated page, its own clock and the loader's hash-checked exports."""
    summary = json.loads((directory / "ingest_summary.json").read_bytes())
    _require(job in ("ingest-morning", "ingest-eod") and summary["job"] == job
             and summary["date_tag"] == day, "Unrelated ingestion")
    manifest = summary["steps"]["bse_data"]["manifest"]
    record, = [r for r in manifest["datasets"] if r["dataset"] == "announcements"]
    _require(not record.get("announcement_window_truncated")
             and not manifest.get("date_plan", {}).get("announcement_window_truncated"),
             "Truncated source window")
    daily, = [d for d in record["daily_reconciliation"] if d["date"] == day]
    if not daily.get("status"):
        reason = str(record.get("error") or "")
        shift = re.search(r"Announcement ROWCNT changed from [0-9]+ to [0-9]+ on page [0-9]+", reason)
        raise ValueError(shift.group() if shift else "Incomplete dated announcement receipt")
    if daily.get("return_increase_at") and not daily.get("pagination_stable"):
        raise ValueError("Late prefix recorded separately. The original cutoff cannot be certified.")
    mixed = job == "ingest-eod" and daily["pagination_stable"] is False and daily.get("mixed_count_verified") is True
    stable = daily["pagination_stable"] is True and not any(
        key in daily for key in ("mixed_count_verified", "deferred_count_at", "observed_counts"))
    _require(daily["status"] == "VALIDATED_DATED_RECORDS" and (stable or mixed)
             and daily["unique_ids"] is True and daily["record_dates_match"] is True
             and daily["duplicate_records"] == 0 and daily["expected_rows"] == daily["captured_unique_rows"],
             "Unstable dated receipt")
    page = daily["requests"][0]
    received = _stamp(page["retrieved_at"])
    finished = _stamp(record["finished_at"])
    _require(page["http_status"] == 200 and received.date().isoformat() == day
             and received <= finished and finished.date() == received.date(), "Bad page receipt")
    data = StagedSessionData(session_date=day, staging_dir=directory)
    _load_bse_announcements(directory / "bse_data" / "announcements", data,
                            cutoff=finished, allow_legacy=False)
    evidence = data.bse_announcement_evidence
    _require(evidence["status"] in ("VERIFIED_EXPORT", "VERIFIED_ZERO")
             and not evidence["excluded_after_cutoff"], "Unverified announcement export")
    cutoff = _cutoff(day)
    records, ids, dated = [], set(), []
    for row in data.bse_announcements:
        public = _announcement_public_time(row).astimezone(IST)
        if public.date() != cutoff.date():
            continue
        dated.append(row)
        key = str(row.get("NEWSID") or "").strip().lower()
        code = str(row.get("SCRIP_CD") or "").strip()
        _require(key and key not in ids and re.fullmatch(r"[0-9]{6}", code), "Ambiguous announcement")
        ids.add(key)
        if public <= cutoff:
            records.append(dict(news_id=key, public_ist=public.isoformat(), code=code,
                                subject=str(row.get("NEWSSUB") or ""),
                                attachment=str(row.get("ATTACHMENTNAME") or "")))
    _require(len(ids) == daily["expected_rows"], "Dated row count mismatch")
    if mixed:
        _verify_mixed_eod(directory / "bse_data" / "announcements", summary, record, daily, dated)
    return dict(schema=SCHEMA, source=job, session=day, cutoff_ist=cutoff.isoformat(),
                received_ist=received.isoformat(), finished_ist=finished.isoformat(),
                receipt_sha256=_digest(record), rows=sorted(records, key=lambda t: t["news_id"]),
                source_count=len(ids), excluded_later=len(ids)-len(records))


def audit(current: dict, earlier: dict | None = None) -> dict:
    cutoff = _cutoff(current["session"])
    result = dict(schema=SCHEMA, session=current["session"], cutoff_ist=cutoff.isoformat(),
                  source=current["source"], received_ist=current["received_ist"],
                  receipt_sha256=current["receipt_sha256"], count=len(current["rows"]),
                  excluded_later=current["excluded_later"], route_complete=False,
                  forecast_credit=False, pending_review=[], revisions=[], absent_ids=[])
    if current["source"] == "ingest-morning":
        result["status"] = ("EARLY_CAPTURE" if _stamp(current["received_ist"]) < cutoff
                            else "DATED_METADATA_ONLY")
        return result
    _require(current["source"] == "ingest-eod" and _stamp(current["received_ist"]) >= cutoff,
             "No later observation")
    if earlier is None:
        return dict(result, status="MORNING_RECEIPT_MISSING", unpaired=current["rows"])
    prior = earlier["snapshot"]
    _require(earlier["sha256"] == _digest(prior) and prior["schema"] == SCHEMA
             and prior["source"] == "ingest-morning" and prior["session"] == current["session"]
             and prior["cutoff_ist"] == cutoff.isoformat()
             and _stamp(prior["finished_ist"]) <= _stamp(current["received_ist"]),
             "Wrong, stale or altered morning receipt")
    before = {r["news_id"]: r for r in prior["rows"]}
    after = {r["news_id"]: r for r in current["rows"]}
    _require(len(before) == len(prior["rows"]) and len(after) == len(current["rows"]),
             "Duplicate news identifier")
    result.update(status="RETROSPECTIVE_METADATA", morning_sha256=earlier["sha256"],
                  morning_count=len(before), morning_received_ist=prior["received_ist"])
    result["pending_review"] = [after[k] for k in sorted(after.keys()-before.keys())]
    result["absent_ids"] = sorted(before.keys()-after.keys())
    result["revisions"] = [dict(previous=before[k], latest=after[k])
                           for k in sorted(before.keys() & after.keys()) if before[k] != after[k]]
    if result["absent_ids"] or result["revisions"]:
        result["status"] = "CONFLICT_REVIEW"
    return result


def _write(path: Path, data: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def record_window(staging: Path, job: str, day: str) -> None:
    """One local pass. A missing or invalid receipt never becomes a zero gap."""
    if job not in ("ingest-morning", "ingest-eod"):
        return
    directory = staging / job / day
    anchor = staging.parent / "processed" / ANCHOR
    errors = (ValueError, TypeError, KeyError, IndexError, OSError, AttributeError, OverflowError)
    try:
        snap = snapshot(directory, job, day)
        prior = None
        if job == "ingest-morning":
            _write(anchor, dict(snapshot=snap, sha256=_digest(snap)))
        elif anchor.is_file():
            prior = json.loads(anchor.read_bytes())
        result = audit(snap, prior)
    except errors as exc:
        log.warning("BSE morning coverage unavailable: %s", exc)
        result = dict(schema=SCHEMA, session=day, source=job, status="UNAVAILABLE",
                      reason=str(exc), route_complete=False, forecast_credit=False)
        if job == "ingest-morning":
            try:
                _write(anchor, result)
            except OSError:
                log.exception("Morning anchor could not be invalidated")
    try:
        _write(directory / "bse_morning_coverage.json", result)
    except OSError:
        log.exception("BSE coverage audit could not be saved")
    else:
        log.info("BSE morning coverage %s | session=%s", result["status"], day)
