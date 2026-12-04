from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from titan.common.calendar_gate import evaluate_calendar_gate, mark_completed
from titan.freeze.freezer import (
    LocalFilesystemStorage,
    build_artifact_basename,
    freeze_and_verify_report,
)
from titan.ingest.coverage import (
    NineRouteCoverageBuilder,
    determine_report_completeness,
)
from titan.ledger.watermarks import WatermarkLedger
from titan.outcomes.failures import FailureLedger, summarize_failures_by_category
from titan.outcomes.recall import MarketMoverEntry, evaluate_missed_mover_recall
from titan.outcomes.reconcile import OutcomeLedger, summarize_cohort_performance
from titan.pipeline.morning import PreOpenObservation, resolve_parent_evening_run
from titan.pipeline.weekly import (
    V3OutcomeObservation,
    WeeklyReviewLedger,
    generate_weekly_strategy_review,
)
from titan.render.pdf_delivery import (
    LocalPdfStorage,
    deliver_and_verify_pdf,
    extract_carry_forward_deliveries,
)
from titan.schemas.sop_v3_models import (
    FreezeRecord,
    JsonFreezeState,
    RouteStatus,
    RunMode,
    SOP_VERSION_LOCK,
    SetupType,
    TitanRunReport,
    UniqueItemAccounting,
)

IST = ZoneInfo("Asia/Kolkata")

DEFAULT_FROZEN_DIR = Path("output_local/frozen")
DEFAULT_PDF_DIR = Path("output_local/pdf")
DEFAULT_STAGING_DIR = Path("data_local/staging")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("titan.cli")

VALID_JOBS = {
    # Scheduled SOP V3.0 Cloud Run Jobs (5-10 min pre-window)
    "ingest-eod": "21:20 IST | Fetch NSE/BSE EOD, REG1, Deals, Announcements, Global Cues",
    "pipeline-evening": "21:50 IST | Build Evening Digest + Same-Cutoff Baseline + Prep PDF",
    "ingest-morning": "08:05 IST | Fetch Overnight Announcements, Bands, fo_secban, Global Cues",
    "pipeline-morning": "08:20 IST | Build Morning Digest + Inherited Evening Warnings + Prep PDF",
    "ingest-postmarket": "16:05 IST | Fetch Final NSE/BSE Bhavcopies + Official Index Closes",
    "pipeline-postmarket": "16:22 IST | Run H1-H5 Reconciliation, Top-20 Recall, Failure Queue + PDF",
    "ingest-weekly": "07:15 Sat | Refresh Weekly Shareholding, VaR Margin, Exchange Calendar",
    "pipeline-weekly": "07:50 Sat | Run Weekly & Cumulative Strategy Review JSON + PDF",
    # Manual SOP V3.0 Commands
    "reconcile": "Manual | Reconcile specific date (--date YYYY-MM-DD)",
    "audit-missed-mover": "Manual | Independent Top-20 missed-mover audit (--date YYYY-MM-DD)",
    "trace-source": "Manual | Trace source lineage (--ticker SYMBOL --date YYYY-MM-DD)",
}

JOB_TO_MODE: dict[str, RunMode] = {
    "ingest-eod": RunMode.EVENING_DISCOVERY,
    "pipeline-evening": RunMode.EVENING_DISCOVERY,
    "ingest-morning": RunMode.MORNING_SCAN,
    "pipeline-morning": RunMode.MORNING_SCAN,
    "ingest-postmarket": RunMode.POST_MARKET_REVIEW,
    "pipeline-postmarket": RunMode.POST_MARKET_REVIEW,
    "ingest-weekly": RunMode.WEEKLY_REVIEW,
    "pipeline-weekly": RunMode.WEEKLY_REVIEW,
    "reconcile": RunMode.MANUAL_AUDIT,
    "audit-missed-mover": RunMode.MANUAL_AUDIT,
    "trace-source": RunMode.MANUAL_AUDIT,
}

INGEST_FEEDS_BY_JOB: dict[str, tuple[str, ...]] = {
    "ingest-eod": (
        "NSE_BHAVCOPY_EOD",
        "BSE_BHAVCOPY_EOD",
        "NSE_REG1_RESTRICTIONS",
        "NSE_BULK_BLOCK_DEALS",
        "BSE_BULK_BLOCK_DEALS",
        "NSE_CORPORATE_ANNOUNCEMENTS",
        "BSE_CORPORATE_ANNOUNCEMENTS",
        "GLOBAL_SECTOR_CUES",
    ),
    "ingest-morning": (
        "NSE_CORPORATE_ANNOUNCEMENTS",
        "BSE_CORPORATE_ANNOUNCEMENTS",
        "NSE_REG1_RESTRICTIONS",
        "NSE_FO_SECBAN",
        "GLOBAL_SECTOR_CUES",
    ),
    "ingest-postmarket": (
        "NSE_BHAVCOPY_FINAL",
        "BSE_BHAVCOPY_FINAL",
        "NSE_INDEX_CLOSES",
    ),
    "ingest-weekly": (
        "EXCHANGE_TRADING_CALENDAR",
        "NSE_WEEKLY_SHAREHOLDING_VAR",
        "BSE_WEEKLY_CORPORATE_ACTIONS",
    ),
}


def _load_prior_frozen_reports(frozen_dir: Path) -> list[TitanRunReport]:
    if not frozen_dir.exists():
        return []
    reports: list[TitanRunReport] = []
    for p in sorted(frozen_dir.glob("TITAN_V3.0_*.json")):
        if p.name.endswith(".freeze_receipt.json"):
            continue
        try:
            reports.append(TitanRunReport.model_validate_json(p.read_text(encoding="utf-8")))
        except Exception as exc:
            logger.warning("Skipping unreadable historical JSON '%s': %s", p.name, exc)
    return reports


def _run_ingest_job(
    job: str,
    target_date: str | None,
    *,
    watermark_ledger: WatermarkLedger,
) -> int:
    mode = JOB_TO_MODE[job]
    gate = evaluate_calendar_gate(mode, target_date)
    now_ist = datetime.now(IST)

    watermark_ledger.record_attempt(
        "EXCHANGE_CALENDAR",
        status=RouteStatus.DONE,
        new_covered_through_ist=now_ist.isoformat(),
        overlap_minutes=0,
    )

    if not gate.is_trading_day and job != "ingest-weekly":
        completed_gate = mark_completed(gate)
        logger.info(
            "SOP-02 Non-Trading Session (%s): %s | Market-data watermarks untouched.",
            completed_gate.session_date,
            completed_gate.notes,
        )
        return 0

    feeds = INGEST_FEEDS_BY_JOB[job]
    for feed in feeds:
        resume_from = watermark_ledger.get_resume_window_start(
            feed, overlap_minutes=30, reference_now_ist=now_ist
        )
        # Fail-closed SOP-03: until Phase 3 live exchange connectors are attached,
        # record attempt as Unavailable so last_successful_coverage never advances prematurely.
        wm = watermark_ledger.record_attempt(
            feed,
            status=RouteStatus.UNAVAILABLE,
            overlap_minutes=30,
            attempted_at_ist=now_ist.isoformat(),
        )
        logger.info(
            "SOP-03 Feed='%s' | resume_from=%s | status=%s | retained_coverage=%s",
            feed,
            resume_from.isoformat(),
            wm.status.value,
            wm.last_successful_coverage,
        )

    completed_gate = mark_completed(gate)
    logger.info(
        "Completed '%s' for %s | start=%s | end=%s",
        job,
        completed_gate.session_date,
        completed_gate.start_time_ist,
        completed_gate.completion_time_ist,
    )
    return 0


def _run_formal_pipeline_job(
    job: str,
    target_date: str | None,
    *,
    watermark_ledger: WatermarkLedger,
    frozen_storage: LocalFilesystemStorage,
    pdf_storage: LocalPdfStorage,
    outcome_ledger: OutcomeLedger,
    failure_ledger: FailureLedger,
    weekly_ledger: WeeklyReviewLedger,
) -> int:
    mode = JOB_TO_MODE[job]
    gate = evaluate_calendar_gate(mode, target_date)
    now_ist = datetime.now(IST)
    run_id = f"RUN{now_ist.strftime('%H%M%S')}"
    session_date = gate.session_date

    cov_builder = NineRouteCoverageBuilder(default_window=gate.cutoff_time_ist)
    if not gate.is_trading_day and mode != RunMode.WEEKLY_REVIEW:
        for route_id in range(1, 10):
            cov_builder.record_route(
                route_id,
                status=RouteStatus.DONE,
                source=f"Exchange Calendar Gate ({gate.notes})",
            )
    elif mode == RunMode.WEEKLY_REVIEW:
        for route_id in range(1, 10):
            cov_builder.record_route(
                route_id,
                status=RouteStatus.DONE,
                source="Append-Only V3.0 Outcome, Recall, Failure & Freeze Ledgers",
            )
    # Otherwise unrecorded routes fail-closed to Unavailable -> PRELIMINARY completeness (SOP-04)

    routes_matrix = cov_builder.build_matrix()
    completeness = determine_report_completeness(routes_matrix, pending_items=[])

    # Morning continuity check (SOP-13)
    if mode == RunMode.MORNING_SCAN and gate.is_trading_day:
        prev_day = (date.fromisoformat(session_date) - timedelta(days=1)).isoformat()
        parent_res = resolve_parent_evening_run(
            expected_parent_date=prev_day,
            archive_dir=frozen_storage.base_dir,
        )
        if not parent_res.found:
            logger.warning("%s", parent_res.continuity_warning)
        pre_open = PreOpenObservation(
            cutoff_time_ist=gate.cutoff_time_ist,
            pre_open_observed=False,
        )
        logger.info("SOP-13 Pre-Open Gate: %s", pre_open.notes)

    # Weekly strategy review ledger generation (SOP-19)
    if mode == RunMode.WEEKLY_REVIEW:
        sat_dt = date.fromisoformat(session_date)
        week_start = (sat_dt - timedelta(days=5)).isoformat()
        week_end = (sat_dt - timedelta(days=1)).isoformat()
        latest_outcomes = list(outcome_ledger.load_latest_by_decision_event().values())
        observations = [
            V3OutcomeObservation(
                setup_type=SetupType.EVENT,
                confidence="Medium",
                outcome=o,
            )
            for o in latest_outcomes
        ]
        all_dates = sorted({o.signal_date for o in latest_outcomes})
        all_failures = failure_ledger.load_all_records()
        prior_reports = _load_prior_frozen_reports(frozen_storage.base_dir)
        all_freeze_recs = [r.freeze_record for r in prior_reports]

        weekly_report = generate_weekly_strategy_review(
            review_run_id=run_id,
            review_date_saturday=session_date,
            week_start_date=week_start,
            week_end_date=week_end,
            all_session_dates=all_dates,
            all_observations=observations,
            all_baselines=[],
            all_recall_reports=[],
            all_failures=all_failures,
            all_freeze_records=all_freeze_recs,
        )
        weekly_ledger.append_report(weekly_report)
        logger.info(
            "SOP-19 Weekly Review Saved | tier=%s | calls=%d | opps=%d | sessions=%d",
            weekly_report.governance_floors.governance_tier,
            weekly_report.governance_floors.cumulative_pre_open_scored,
            weekly_report.governance_floors.cumulative_top20_opportunities,
            weekly_report.governance_floors.cumulative_sessions,
        )

    basename = build_artifact_basename(session_date=session_date, mode=mode, run_id=run_id)
    latest_watermarks = list(watermark_ledger.load_latest_by_source().values())
    completed_gate = mark_completed(gate)

    report = TitanRunReport(
        run_id=run_id,
        mode=mode,
        calendar_gate=completed_gate,
        watermarks=latest_watermarks,
        routes_coverage=routes_matrix,
        completeness=completeness,
        accounting=UniqueItemAccounting(
            raw_items=0,
            unique_items=0,
            routine_items=0,
            assessed_items=0,
            pending_items=0,
            candidate_signals_separate=0,
        ),
        freeze_record=FreezeRecord(
            artifact_basename=basename,
            json_state=JsonFreezeState.UNVERIFIED,
            durably_frozen=False,
        ),
    )

    # SOP-14: Freeze JSON & verify readback integrity
    frozen_report, freeze_res = freeze_and_verify_report(report, storage=frozen_storage)
    logger.info(
        "SOP-14 Freeze Result | basename=%s | status=%s | sha256=%s",
        freeze_res.artifact_basename,
        freeze_res.status_label,
        freeze_res.json_sha256[:16],
    )

    # SOP-15: Carry forward any prior undelivered PDFs and deliver mandatory readable PDF
    prior_reports = _load_prior_frozen_reports(frozen_storage.base_dir)
    carry_forward_ids = [
        cid
        for cid in extract_carry_forward_deliveries(prior_reports)
        if cid != basename
    ]
    final_report, pdf_res = deliver_and_verify_pdf(
        frozen_report,
        storage=pdf_storage,
        carry_forward_ids=carry_forward_ids,
    )
    logger.info(
        "SOP-15 PDF Delivery | state=%s | %s",
        pdf_res.pdf_state.value,
        pdf_res.final_response_footer,
    )

    if not freeze_res.durably_frozen or pdf_res.pdf_state.value != "Linked":
        return 1
    return 0


def _run_manual_command(
    job: str,
    target_date: str | None,
    ticker: str | None,
    *,
    watermark_ledger: WatermarkLedger,
    outcome_ledger: OutcomeLedger,
    failure_ledger: FailureLedger,
    frozen_dir: Path,
) -> int:
    gate = evaluate_calendar_gate(RunMode.MANUAL_AUDIT, target_date)
    session_date = gate.session_date

    if job == "reconcile":
        latest_map = outcome_ledger.load_latest_by_decision_event()
        day_records = [
            rec for rec in latest_map.values() if rec.signal_date == session_date
        ]
        cohort_summary = summarize_cohort_performance(day_records)
        logger.info(
            "SOP-16 Manual Reconcile (%s) | records=%d | cohort_summary=%s",
            session_date,
            len(day_records),
            json.dumps({k.value: v for k, v in cohort_summary.items()}),
        )
        return 0

    if job == "audit-missed-mover":
        staging_file = DEFAULT_STAGING_DIR / session_date / "market_entries.json"
        entries: list[MarketMoverEntry] = []
        if staging_file.exists():
            raw_list = json.loads(staging_file.read_text(encoding="utf-8"))
            entries = [MarketMoverEntry.model_validate(item) for item in raw_list]
        recall_rep = evaluate_missed_mover_recall(
            session_date=session_date,
            market_entries=entries,
            assessed_decisions=[],
        )
        logger.info(
            "SOP-17 Missed-Mover Audit (%s) | issuers=%d | Top20_Gainers=%s | Top20_Losers=%s",
            session_date,
            recall_rep.eligible_unique_issuers,
            recall_rep.top20_gainers_recall.headline_recall_display,
            recall_rep.top20_losers_recall.headline_recall_display,
        )
        return 0

    if job == "trace-source":
        if not ticker or not ticker.strip():
            logger.error("SOP-20: --ticker SYMBOL is required for --job trace-source.")
            return 2
        clean_ticker = ticker.strip().upper()
        matched_outcomes = [
            r
            for r in outcome_ledger.load_all_records()
            if r.ticker == clean_ticker and r.signal_date == session_date
        ]
        matched_failures = [
            f
            for f in failure_ledger.load_all_records()
            if f.ticker == clean_ticker and f.session_date == session_date
        ]
        watermarks = watermark_ledger.load_latest_by_source()
        logger.info(
            "SOP-20 Trace Source | ticker=%s | date=%s | watermarks_tracked=%d | outcomes=%d | failures=%d | archive_dir=%s",
            clean_ticker,
            session_date,
            len(watermarks),
            len(matched_outcomes),
            len(matched_failures),
            frozen_dir,
        )
        return 0

    return 2


def dispatch(job: str, target_date: str | None, ticker: str | None, dry_run: bool) -> int:
    start_ist = datetime.now(IST)
    logger.info(
        "TITAN SOP %s | Starting job='%s' | start_ist=%s | target_date=%s | dry_run=%s",
        SOP_VERSION_LOCK,
        job,
        start_ist.isoformat(),
        target_date or "AUTO",
        dry_run,
    )

    if dry_run:
        logger.info("Dry-run verified for job='%s' (%s).", job, VALID_JOBS[job])
        return 0

    watermark_ledger = WatermarkLedger()
    frozen_storage = LocalFilesystemStorage(DEFAULT_FROZEN_DIR)
    pdf_storage = LocalPdfStorage(DEFAULT_PDF_DIR)
    outcome_ledger = OutcomeLedger()
    failure_ledger = FailureLedger()
    weekly_ledger = WeeklyReviewLedger()

    if job.startswith("ingest-"):
        return _run_ingest_job(
            job,
            target_date,
            watermark_ledger=watermark_ledger,
        )

    if job.startswith("pipeline-"):
        return _run_formal_pipeline_job(
            job,
            target_date,
            watermark_ledger=watermark_ledger,
            frozen_storage=frozen_storage,
            pdf_storage=pdf_storage,
            outcome_ledger=outcome_ledger,
            failure_ledger=failure_ledger,
            weekly_ledger=weekly_ledger,
        )

    return _run_manual_command(
        job,
        target_date,
        ticker,
        watermark_ledger=watermark_ledger,
        outcome_ledger=outcome_ledger,
        failure_ledger=failure_ledger,
        frozen_dir=DEFAULT_FROZEN_DIR,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="titan.cli",
        description=f"TITAN MOMENTUM Master SOP {SOP_VERSION_LOCK} Cloud Run Control Plane",
    )
    parser.add_argument(
        "--job",
        required=True,
        choices=sorted(VALID_JOBS.keys()),
        help="SOP V3.0 job to execute.",
    )
    parser.add_argument(
        "--date",
        dest="target_date",
        default=None,
        help="Optional explicit session date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--ticker",
        default=None,
        help="Optional ticker symbol (for trace-source).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate CLI, schema lock, and environment without executing external calls.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return dispatch(
        job=args.job,
        target_date=args.target_date,
        ticker=args.ticker,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    sys.exit(main())
