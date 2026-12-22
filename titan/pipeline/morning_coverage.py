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
    _require(daily["status"] == "VALIDATED_DATED_RECORDS" and daily["pagination_stable"] is True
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
    records, ids = [], set()
    for row in data.bse_announcements:
        public = _announcement_public_time(row).astimezone(IST)
        if public.date() != cutoff.date():
            continue
        key = str(row.get("NEWSID") or "").strip().lower()
        code = str(row.get("SCRIP_CD") or "").strip()
        _require(key and key not in ids and re.fullmatch(r"[0-9]{6}", code), "Ambiguous announcement")
        ids.add(key)
        if public <= cutoff:
            records.append(dict(news_id=key, public_ist=public.isoformat(), code=code,
                                subject=str(row.get("NEWSSUB") or ""),
                                attachment=str(row.get("ATTACHMENTNAME") or "")))
    _require(len(ids) == daily["expected_rows"], "Dated row count mismatch")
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
