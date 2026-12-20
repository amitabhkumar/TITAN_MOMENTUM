"""TITAN MOMENTUM SOP V3.0 (Rev 1) — Unified Multi-Exchange Ingestion Orchestrator.

Coordinates all live NSE and BSE connectors across the four scheduled ingest windows:
- ingest-eod        (20:45-21:20 IST): Full settled NSE/BSE EOD Bhavcopies, MTO, REG1, Deals, Filings, Reference
- ingest-morning    (07:20-07:55 IST): Overnight filings, REG1/bands, deals check, corporate actions
- ingest-postmarket (16:02-16:10 IST): Post-16:00 close snapshots; EOD Bhavcopies stay fail-closed (SOP-03/04/16)
- ingest-weekly     (06:50-07:20 Sat): Weekly shareholding, pledges, VaR margin, exchange calendar, reference refresh
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, time
from pathlib import Path
from typing import Any, Callable

from titan.ingest import (
    bse_bhavcopy,
    bse_data,
    nse_deals,
    nse_market_data,
    nse_reports,
    reference_data,
)
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ingest.prior_close import morning_close
from titan.ingest.nse_reports import IST
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus

logger = logging.getLogger("titan.ingest.orchestrator")

ConnectorFn = Callable[[Path], dict[str, Any]]

# Datasets fetched per scheduled BSE window
BSE_EOD_DATASETS = [
    "announcements",
    "delivery",
    "bulk_block",
    "asm",
    "gsm",
    "breadth",
    "high_low",
    "regulatory_files",
    "security_master",
    "corporate_actions",
]

BSE_MORNING_DATASETS = [
    "announcements",
    "asm",
    "gsm",
    "corporate_actions",
]

BSE_POSTMARKET_DATASETS = [
    "market_quotes",
    "announcements",
    "high_low",
]

BSE_WEEKLY_DATASETS = [
    "calendar",
    "var_margin",
    "pledges",
    "shareholding",
    "corporate_actions",
    "security_master",
]

POSTMARKET_AWAITING_EOD_FEEDS = [
    "NSE_BHAVCOPY_EOD",
    "BSE_BHAVCOPY_EOD",
    "NSE_INDEX_CLOSES",
]


def _connector_succeeded(result: dict[str, Any]) -> bool:
    status = str(result.get("status") or "").upper()
    return status in {
        "COMPLETE",
        "VALIDATED_DOWNLOAD",
        "VALIDATED_DOWNLOADS",
        "ALL_SELECTED_DOWNLOADS_VALIDATED",
        "OK",
    }


def _build_default_plan(
    job: str,
    *,
    now_ist: datetime,
    explicit_date: str | None,
    watermark_ledger: WatermarkLedger,
    coverage_builder: NineRouteCoverageBuilder | None,
    is_trading_day: bool = True,
) -> list[tuple[str, str, int | None, ConnectorFn]]:
    """
    Return ordered list of (step_name, fallback_watermark_feed, fallback_route_id, callable).
    Each callable takes its dedicated staging subdirectory and returns its manifest dict.
    """
    if not is_trading_day and job == "ingest-postmarket":
        return []
    if not is_trading_day and job in {"ingest-eod", "ingest-morning"}:
        datasets = ["announcements"]
        if explicit_date is None or explicit_date == now_ist.date().isoformat():
            datasets.append("corporate_actions")
        return [(
            "bse_data", "BSE_CORPORATE_ANNOUNCEMENTS", 5,
            lambda d: bse_data.run_bse_data_ingest(
                datasets=datasets, explicit_date=explicit_date, now_ist=now_ist, output_dir=d,
                closure_disclosures=True, watermark_ledger=watermark_ledger, coverage_builder=coverage_builder,
            ),
        )]

    if job == "ingest-eod":
        return [
            (
                "nse_market_data",
                "NSE_BHAVCOPY_EOD",
                2,
                lambda d: nse_market_data.collect(
                    now_ist,
                    d,
                    explicit=explicit_date,
                    allow_nonempty=True,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                ),
            ),
            (
                "nse_reports",
                "NSE_REG1_RESTRICTIONS",
                9,
                lambda d: nse_reports.fetch_nse_all_reports(
                    explicit_date=explicit_date,
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                ),
            ),
            (
                "nse_deals",
                "NSE_BULK_BLOCK_DEALS",
                6,
                lambda d: nse_deals.run_nse_deals_ingest(
                    explicit_date=explicit_date,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                    now_ist=now_ist,
                ),
            ),
            (
                "bse_bhavcopy",
                "BSE_BHAVCOPY_EOD",
                1,
                lambda d: bse_bhavcopy.run_bse_bhavcopy_ingest(
                    explicit_date=explicit_date,
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                    allow_nonempty=True,
                ),
            ),
            (
                "bse_data",
                "BSE_CORPORATE_ANNOUNCEMENTS",
                5,
                lambda d: bse_data.run_bse_data_ingest(
                    datasets=(BSE_MORNING_DATASETS if now_ist.time() < time(19)
                             and explicit_date in (None, now_ist.date().isoformat()) else BSE_EOD_DATASETS),
                    explicit_date=explicit_date,
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                    allow_nonempty=True,
                ),
            ),
            (
                "reference_data",
                "NSE_CORPORATE_ACTIONS",
                9,
                lambda d: reference_data.run_reference_data_ingest(
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                ),
            ),
        ]

    if job == "ingest-morning":
        recovery = []
        if explicit_date in (None, now_ist.date().isoformat()):
            explicit_date = None  # The scan date and the prior price date have different meanings.
            if now_ist.time() <= time(8, 30):
                recovery = [
                    ("nse_market_data", "NSE_BHAVCOPY_EOD", 1, lambda d: morning_close(d, "NSE", now_ist)),
                    ("bse_bhavcopy", "BSE_BHAVCOPY_EOD", 1, lambda d: morning_close(d, "BSE", now_ist)),
                ]
        return [*recovery,
            (
                "nse_reports",
                "NSE_REG1_RESTRICTIONS",
                9,
                lambda d: nse_reports.fetch_nse_all_reports(
                    explicit_date=explicit_date,
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                ),
            ),
            (
                "nse_deals",
                "NSE_BULK_BLOCK_DEALS",
                6,
                lambda d: nse_deals.run_nse_deals_ingest(
                    explicit_date=explicit_date,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                    now_ist=now_ist,
                ),
            ),
            (
                "bse_data",
                "BSE_CORPORATE_ANNOUNCEMENTS",
                5,
                lambda d: bse_data.run_bse_data_ingest(
                    datasets=BSE_MORNING_DATASETS,
                    explicit_date=explicit_date,
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                    allow_nonempty=True,
                ),
            ),
            (
                "reference_data",
                "NSE_CORPORATE_ACTIONS",
                9,
                lambda d: reference_data.run_reference_data_ingest(
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                ),
            ),
        ]

    if job == "ingest-postmarket":
        return [
            (
                "bse_postmarket_snapshots",
                "BSE_MARKET_QUOTES",
                1,
                lambda d: bse_data.run_bse_data_ingest(
                    datasets=BSE_POSTMARKET_DATASETS,
                    explicit_date=explicit_date,
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                    allow_nonempty=True,
                ),
            ),
        ]

    if job == "ingest-weekly":
        if explicit_date and explicit_date != now_ist.date().isoformat():
            return []  # A current ownership/reference snapshot cannot establish historical state.
        if not is_trading_day:
            explicit_date = None  # Select the last eligible reports when Saturday is named explicitly.
        return [
            (
                "reference_data",
                "NSE_EQUITY_L_MASTER",
                9,
                lambda d: reference_data.run_reference_data_ingest(
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                ),
            ),
            (
                "bse_weekly",
                "BSE_SHAREHOLDING",
                6,
                lambda d: bse_data.run_bse_data_ingest(
                    datasets=BSE_WEEKLY_DATASETS,
                    explicit_date=explicit_date,
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                    allow_nonempty=True,
                ),
            ),
            (
                "nse_reports",
                "NSE_REG1_RESTRICTIONS",
                9,
                lambda d: nse_reports.fetch_nse_all_reports(
                    explicit_date=explicit_date,
                    now_ist=now_ist,
                    output_dir=d,
                    watermark_ledger=watermark_ledger,
                    coverage_builder=coverage_builder,
                ),
            ),
        ]

    raise ValueError(f"Unsupported ingest job: {job}")


def run_ingest_job(
    job: str,
    *,
    explicit_date: str | None = None,
    staging_root: Path = Path("data_local/staging"),
    watermark_ledger: WatermarkLedger | None = None,
    coverage_builder: NineRouteCoverageBuilder | None = None,
    now_ist: datetime | None = None,
    connectors_override: dict[str, ConnectorFn] | None = None,
    is_trading_day: bool = True,
) -> dict[str, Any]:
    """
    Execute a scheduled SOP V3.0 ingest job with isolated connector error boundaries,
    fail-closed SOP-03 watermark retention, and SOP-04 coverage updates.
    """
    clock = (now_ist or datetime.now(IST)).astimezone(IST)
    date_tag = explicit_date or clock.strftime("%Y-%m-%d")
    run_dir = staging_root / job / date_tag
    run_dir.mkdir(parents=True, exist_ok=True)

    wl = watermark_ledger or WatermarkLedger(Path("data_local/ledger/watermarks.jsonl"))
    plan = _build_default_plan(
        job,
        now_ist=clock,
        explicit_date=explicit_date,
        watermark_ledger=wl,
        coverage_builder=coverage_builder,
        is_trading_day=is_trading_day,
    )

    summary: dict[str, Any] = {
        "job": job,
        "started_at_ist": clock.isoformat(),
        "date_tag": date_tag,
        "is_trading_day": is_trading_day,
        "staging_dir": str(run_dir),
        "steps": {},
    }

    # A collection checkpoint is an operating policy. Exchange publication time is unknown.
    deferred = {}
    if is_trading_day and job == "ingest-postmarket":
        for feed in POSTMARKET_AWAITING_EOD_FEEDS:
            deferred[feed] = "Verified EOD inputs are collected by the evening job."
        summary["awaiting_eod_feeds"] = list(deferred)
        if coverage_builder:
            for route in (1, 2, 3, 4):
                coverage_builder.record_route(
                    route, status=RouteStatus.PARTIAL if route <= 2 else RouteStatus.UNAVAILABLE,
                    source="Post-market snapshot scope; official EOD verification scheduled for the evening scan.",
                )
    elif is_trading_day and job == "ingest-eod" and date_tag == clock.date().isoformat():
        # Do not let an early EOD invocation silently select yesterday's files.
        held_steps = set()
        if clock.time() < nse_reports.EOD_COLLECTION_TIME:
            held_steps.update(("nse_market_data", "nse_reports", "nse_deals"))
            for feed in ("NSE_BHAVCOPY_EOD", "NSE_INDEX_CLOSES", "NSE_REG1_RESTRICTIONS", "NSE_BULK_BLOCK_DEALS"):
                deferred[feed] = "Before TITAN's 20:35 IST same-session NSE collection window."
        if clock.time() < time(19):
            held_steps.add("bse_bhavcopy")
            deferred["BSE_BHAVCOPY_EOD"] = "Before TITAN's 19:00 IST same-session BSE price window."
            for dataset in BSE_EOD_DATASETS:
                if dataset not in BSE_MORNING_DATASETS:
                    deferred[bse_data.BSE_DATASET_TO_FEED[dataset]] = "Scheduled for the evening BSE collection."
        plan = [step for step in plan if step[0] not in held_steps]
    if deferred:
        summary["deferred_feeds"] = {
            feed: {"status": "DEFERRED_TO_EVENING", "report_date": date_tag, "attempted": False,
                   "exchange_published_at": None, "next_scheduled_check_ist": f"{date_tag}T20:45:00+05:30",
                   "reason": reason}
            for feed, reason in deferred.items()
        }

    overrides = connectors_override or {}
    succeeded = 0

    for step_name, fallback_feed, fallback_route, default_fn in plan:
        step_dir = run_dir / step_name
        step_dir.mkdir(parents=True, exist_ok=True)
        fn = overrides.get(step_name, default_fn)
        try:
            logger.info("Running ingest step '%s' for job='%s' -> %s", step_name, job, step_dir)
            step_res = fn(step_dir)
            ok = _connector_succeeded(step_res)
            step_status = step_res.get("status", "UNKNOWN")
            if ok:
                succeeded += 1
                logger.info("Ingest step '%s' OK | status=%s", step_name, step_status)
            else:
                diag = json.dumps(step_res, default=str)[:1500]
                logger.warning(
                    "Ingest step '%s' NOT OK | status=%s | detail=%s",
                    step_name,
                    step_status,
                    diag,
                )
            summary["steps"][step_name] = {
                "status": step_res.get("status", "UNKNOWN"),
                "ok": ok,
                "staging_dir": str(step_dir),
                "manifest": step_res,
            }
        except Exception as exc:
            err_msg = f"{type(exc).__name__}: {exc}"
            logger.exception("Ingest step '%s' failed (isolated; continuing): %s", step_name, err_msg)
            fail_ts = datetime.now(IST).isoformat()
            failed_sources = [(fallback_feed, fallback_route)]
            if (not is_trading_day and step_name == "bse_data"
                    and date_tag == clock.date().isoformat()):
                # Browser bootstrap can fail before either disclosure receipt exists.
                failed_sources.append((bse_data.BSE_DATASET_TO_FEED["corporate_actions"], 9))
            for feed, route_id in failed_sources:
                wl.record_attempt(
                    feed,
                    status=RouteStatus.UNAVAILABLE,
                    new_covered_through_ist=None,
                    overlap_minutes=30,
                    attempted_at_ist=fail_ts,
                )
                if coverage_builder and route_id is not None:
                    coverage_builder.record_route(
                        route_id,
                        status=RouteStatus.UNAVAILABLE,
                        source=f"{step_name} failed ({err_msg})",
                    )
            summary["steps"][step_name] = {
                "status": "FAILED",
                "ok": False,
                "staging_dir": str(step_dir),
                "error": err_msg,
            }

    if job == "ingest-weekly" and not plan:
        summary["status"] = "UNAVAILABLE"
        summary["reason"] = "A weekly replay requires contemporaneous reference and ownership snapshots."
    elif not is_trading_day and job == "ingest-postmarket":
        summary["status"] = "NO_SESSION"
    elif not is_trading_day and job in {"ingest-eod", "ingest-morning"}:
        summary["status"] = "PRELIMINARY" if succeeded == len(plan) else "PARTIAL_OR_BLOCKED"
    elif deferred or job == "ingest-postmarket":
        # SOP-04 / SOP-16: Post-market is always PRELIMINARY until EOD bhavcopies settle.
        summary["status"] = "PRELIMINARY" if succeeded == len(plan) else "PARTIAL_OR_BLOCKED"
    elif succeeded == len(plan):
        summary["status"] = "COMPLETE"
    elif succeeded > 0:
        summary["status"] = "PARTIAL"
    else:
        summary["status"] = "FAILED"

    if connectors_override is None and job in {"ingest-eod", "ingest-morning"}:
        from titan.common.calendar_gate import evaluate_calendar_gate
        from titan.ingest.announcements import current_filings
        from titan.schemas.sop_v3_models import RunMode
        mode = RunMode.MORNING_SCAN if job == "ingest-morning" else RunMode.EVENING_DISCOVERY
        try:
            cutoff = datetime.fromisoformat(evaluate_calendar_gate(mode, date_tag).cutoff_time_ist)
            summary["filing_evidence"] = current_filings(run_dir, summary, wl, cutoff)
        except Exception as exc:
            summary["filing_evidence"] = {"status": "Unavailable", "gap": type(exc).__name__}
        if summary["status"] == "COMPLETE" and summary["filing_evidence"]["status"] != "Done":
            summary["status"] = "PRELIMINARY"
    if (connectors_override is None and explicit_date in (None, datetime.now(IST).date().isoformat()) and is_trading_day
            and job in {"ingest-eod", "ingest-morning"} and "reference_data" in summary["steps"]):
        from titan.ingest.issuer_profiles import acquire
        try:
            end = datetime.fromisoformat(evaluate_calendar_gate(mode, date_tag).cutoff_time_ist)
            summary["industry_master"] = acquire(run_dir, end)
        except Exception as exc:
            summary["industry_master"] = dict(status="Unavailable", gap=type(exc).__name__)
        if summary["status"] == "COMPLETE":
            summary["status"] = "PRELIMINARY"
    if job == "ingest-weekly":
        from titan.ingest.var_margin import weekly_issues
        incidents = weekly_issues(summary)
        if incidents:
            if summary["status"] == "COMPLETE":
                summary["status"] = "PARTIAL"
            summary["weekly_issues"] = incidents
            logger.warning("TITAN_WEEKLY_EVIDENCE_GAP %s", json.dumps({
                "job": job, "date": date_tag, "status": summary["status"], "issues": incidents,
            }, sort_keys=True))
    summary["finished_at_ist"] = datetime.now(IST).isoformat()
    (run_dir / "ingest_summary.json").write_text(
        json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8"
    )
    return summary
