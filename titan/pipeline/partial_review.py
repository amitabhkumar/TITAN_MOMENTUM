"""Read-only questions from individually evidenced BSE observations after a failed traversal."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from titan.pipeline.bse_triage import classify_bse_notice
from titan.pipeline.review_contract import IST, parse, require

_JOBS = {
    "POST_MARKET_REVIEW": ("ingest-postmarket", "bse_postmarket_snapshots"),
    "MORNING_SCAN": ("ingest-morning", "bse_data"),
    "EVENING_DISCOVERY": ("ingest-eod", "bse_data"),
}
_LIMIT = 512 * 1024
_HOLDS = dict(publishable=False, forecast_credit=False, trade_clearance=False,
              watermark_advance=False, coverage_complete=False, changes_current_queue=False)


def _load(path):
    require(path.is_file() and not path.is_symlink() and 0 < path.stat().st_size <= 50_000_000)
    data = path.read_bytes()
    return parse(data), sha256(data).hexdigest()


def _time(value):
    when = datetime.fromisoformat(value)
    require(when.utcoffset() is not None)
    return when.astimezone(IST)


def _review(doc, folder, *, inventory=False):
    from titan.ingest.partial_announcements import read_partial

    run = doc["run_metadata"]
    day, mode, coverage = run["session_date"], run["mode"], run["source_coverage"]
    job, name = _JOBS[mode]
    step = folder / name
    child = step / "announcements"
    require(folder.parts[-2:] == (job, day) and not any(
        p.is_symlink() for p in (folder.parent, folder, step, child)))
    summary, summary_hash = _load(folder / "ingest_summary.json")
    top, top_hash = _load(step / "manifest.json")
    m, child_hash = _load(child / "manifest.json")
    parent = summary["steps"][name]
    plan = top["date_plan"]
    require(summary["job"] == job and summary["date_tag"] == day
            and summary["is_trading_day"] is True
            and summary["status"] in ("PARTIAL", "PARTIAL_OR_BLOCKED")
            and Path(summary["staging_dir"]).parts[-2:] == (job, day)
            and Path(parent["staging_dir"]) == Path(summary["staging_dir"]) / name
            and parent["ok"] is False and parent["manifest"] == top
            and parent["status"] == top["status"] == "PARTIAL" and top["schema_version"] == 2
            and plan["historical_replay"] is False and plan["announcement_window_truncated"] is False
            and plan["event_date"] == top["requested_report_date"] == day)
    [nested] = [item for item in top["datasets"] if item["dataset"] == "announcements"]
    require(not {"execution_calendar_date", "date_policy"}.intersection(m)
            and nested == dict(m, execution_calendar_date=day, date_policy=plan["policy"]))
    observed = _time(coverage["observed_at"])
    require(coverage["through_cutoff_verified"] is False
            and observed.date().isoformat() == day
            and _time(summary["started_at_ist"]) <= _time(top["started_at"]) <= _time(m["started_at"])
            <= _time(m["finished_at"]) <= _time(top["finished_at"]) <= _time(summary["finished_at_ist"])
            <= observed <= _time(coverage["scheduled_cutoff"]) == _time(run["cutoff_time_ist"])
            and _time(run["cutoff_time_ist"]).date().isoformat() == day
            and observed <= _time(run["completion_time_ist"]) <= _time(doc["generated_at_ist"]))
    if mode == "POST_MARKET_REVIEW":
        snapshot = doc["postmarket_bse_observations"]
        require(snapshot["summary_sha256"] == summary_hash and snapshot["session"] == day
                and _time(snapshot["cutoff_ist"]) == observed)
    result = read_partial(child, day, observed)
    require(result["session"] == day and result["manifest_sha256"] == child_hash
            and result["source_error"] == m["error"] and result["status"] == "PARTIAL"
            and result["scope"] == "OBSERVED_ROWS_ONLY" and result["rows"]
            and _time(result["available_at"]) == _time(m["finished_at"])
            and all(result[k] is False for k in ("publishable", "trade_clearance", "forecast_credit",
                                                "watermark_advance")))
    item = dict(_HOLDS, status="PARTIAL", scope="OBSERVED_ROWS_ONLY",
                session=day, run_id=run["run_id"], observed_at=observed.isoformat(),
                source_error=result["source_error"], summary_sha256=summary_hash,
                collector_sha256=top_hash, manifest_sha256=child_hash,
                source_folder=f"{job}/{day}/{name}/announcements",
                observed_count=len(result["rows"]), reported_peak=result["reported_peak"],
                unobserved_position_count=len(result["unobserved_positions"]),
                quarantined_count=len(result["quarantined"]),
                limitation="Questions only. Counts changed. Positions are diagnostic. No inference of "
                           "missing identities, absence, attachment review, continuity or complete coverage.")
    sources, questions, rows, seen = {}, {}, [], set()
    for rec in m["daily_reconciliation"][-1]["requests"]:
        key = rec["sha256"], rec["retrieved_at"]
        require(key not in sources)
        sources[key] = dict(index=len(sources), file=rec["file"], url=rec["url"],
                            sha256=rec["sha256"], retrieved_at=rec["retrieved_at"])
    for row in result["rows"]:
        nid = row["NEWSID"]
        require(nid.lower() not in seen and nid.lower() not in result["quarantined"])
        seen.add(nid.lower())
        src = sources[result["page_hash"][nid], result["retrieved_at"][nid]]
        question = classify_bse_notice(row)[1] or "Does the original filing or an amendment add a material fact?"
        rows.append([nid, str(row["SCRIP_CD"]), row["DissemDT"], src["index"],
                     questions.setdefault(question, len(questions))])
    detail = dict(item, detail="ALL_OBSERVED", page_counts=result["page_counts"],
                  unobserved_positions=result["unobserved_positions"],
                  columns=["NEWSID", "SCRIP_CD", "DissemDT_IST", "source_index", "question_index"],
                  sources=list(sources.values()), questions=list(questions), rows=rows)
    if inventory:
        # Reuse the exact verified pages. No truncation and no second exchange request.
        require(not result["quarantined"])
        records = []
        for values, original in zip(rows, result["rows"], strict=True):
            nid, code, public, index, question = values
            when = datetime.fromisoformat(public)
            if when.utcoffset() is None:
                when = when.replace(tzinfo=IST)
            records.append(dict(news_id=nid.lower(), code=code, issuer=original["SLONGNAME"],
                                public_ist=when.astimezone(IST).isoformat(),
                                subject_sha256=sha256(original["NEWSSUB"].strip().encode()).hexdigest(),
                                file_name=original.get("ATTACHMENTNAME") or "", source_index=index,
                                question=detail["questions"][question]))
        return dict(session=day, mode=mode, target=doc["handoff"]["target"], run_id=run["run_id"],
                    observed=detail["observed_at"], cutoff=run["cutoff_time_ist"],
                    manifest_sha256=child_hash, peak=detail["reported_peak"],
                    positions_unobserved=detail["unobserved_positions"], sources=detail["sources"],
                    rows=records, current_frozen_count=len(doc["triage_summary"]["pending_items"]),
                    queue_sha256=doc["handoff"]["queue_sha256"])
    if len(json.dumps(detail, indent=2, ensure_ascii=True).encode()) > _LIMIT:
        return dict(item, detail="MANIFEST_ONLY", reason="Full list exceeds review size limit")
    return detail


def attach(digest_payload, staged_data):
    """Keep this separate from accepted evidence, worklists and every publication decision."""
    try:
        run = digest_payload["run_metadata"]
        if (staged_data is None or run["mode"] not in _JOBS or run["is_trading_day"] is not True
                or run["completeness"] != "PRELIMINARY" or "partial_announcement_review" in digest_payload):
            return
        current = digest_payload["incoming_evidence"]["bse_announcements"]
        if (current["rows"] != [] or current["total_raw"] != 0 or current["total_unique"] != 0
                or current["acquisition"]["status"] != "UNAVAILABLE"
                or current["acquisition"]["reason"] != "BSE announcement acquisition status: FAILED"):
            return
        digest_payload["partial_announcement_review"] = _review(digest_payload, Path(staged_data.staging_dir))
    except (OSError, LookupError, ValueError, TypeError, AttributeError, OverflowError, RecursionError):
        # The original failure remains authoritative. Never supply an empty success.
        return
