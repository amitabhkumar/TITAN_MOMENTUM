from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from time import time_ns
from typing import Any
from zoneinfo import ZoneInfo

from titan.common.calendar_gate import next_trading_day
from titan.common.calendar_gate import evaluate_calendar_gate, mark_completed, previous_trading_day
from titan.freeze.freezer import (
    ArtifactStorageBackend,
    LocalFilesystemStorage,
    build_artifact_basename,
    freeze_and_verify_report,
)
from titan.ingest.coverage import (
    NineRouteCoverageBuilder,
    determine_report_completeness,
    momentum_route_coverage,
)
from titan.ingest.orchestrator import ConnectorFn, run_ingest_job
from titan.ledger.watermarks import WatermarkLedger
from titan.outcomes.failures import FailureLedger
from titan.outcomes.recall import MarketMoverEntry, evaluate_missed_mover_recall
from titan.outcomes.reconcile import OutcomeLedger, summarize_cohort_performance
from titan.pipeline.morning import PreOpenObservation, resolve_parent_evening_run
from titan.pipeline.digest_exporter import export_sop_v3_processed_artifacts
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.filing_reviews import load_bse_filing_reviews
from titan.pipeline.staged_loader import load_staged_session_data
from titan.pipeline.weekly import (
    V3OutcomeObservation,
    WeeklyReviewLedger,
    build_same_cutoff_rvol20_baseline,
    generate_weekly_strategy_review,
)
from titan.render.pdf_delivery import (
    LocalPdfStorage,
    PdfStorageBackend,
    deliver_and_verify_pdf,
    is_delivery_link,
)
from titan.storage.frozen_history import load_frozen_history, save_final_frozen_summary, unverified_legacy_link
from titan.storage.gdrive import (
    GDriveConfig,
    GoogleDriveArtifactStorage,
    GoogleDriveClient,
    GoogleDrivePdfStorage,
    GoogleDriveStateSync,
    build_drive_service,
)
from titan.schemas.sop_v3_models import (
    ARTIFACT_NAME_PATTERN,
    FreezeRecord,
    JsonFreezeState,
    PdfDeliveryState,
    ReportCompleteness,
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
    # Scheduled SOP V3.0 Cloud Run Jobs (Downloads start AFTER exchange release; 100% ready 12-15m BEFORE scan)
    "ingest-eod": "20:45-21:20 IST (35m) | Fetch settled NSE/BSE EOD Bhavcopy, MTO Delivery, REG1, Deals, Filings",
    "pipeline-evening": "21:20-21:45 IST (Ready 15m before 22:00) | Evening Digest + Same-Cutoff Baseline + Freeze/PDF",
    "ingest-morning": "07:20-07:55 IST (35m) | Fetch Overnight Filings, Bands, fo_secban, Global Cues",
    "pipeline-morning": "07:55-08:15 IST (Ready 15m before 08:30) | Morning Digest + Continuity + Freeze/PDF",
    "ingest-postmarket": "16:02-16:10 IST (Post-16:00 close) | Fetch Official Index Closes + Close Snapshots",
    "pipeline-postmarket": "16:10-16:18 IST (Ready 12m before 16:30) | H1-H5 Reconcile + Top-20 Recall + Freeze/PDF",
    "ingest-weekly": "06:50-07:20 Sat (30m) | Refresh Weekly Shareholding, VaR Margin, Exchange Calendar",
    "pipeline-weekly": "07:20-07:45 Sat (Ready 15m before 08:00) | Weekly & Cumulative Review + Freeze/PDF",
    # Sequential Composite Cloud Run Jobs (ADR 0000: ingest-* immediately followed by pipeline-*)
    "run-evening": "20:45 IST | Sequential ingest-eod -> pipeline-evening + Drive sync",
    "run-morning": "07:20 IST | Sequential ingest-morning -> pipeline-morning + Drive sync",
    "run-postmarket": "16:02 IST | Sequential ingest-postmarket -> pipeline-postmarket + Drive sync",
    "run-weekly": "06:50 Sat IST | Sequential ingest-weekly -> pipeline-weekly + Drive sync",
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

SEQUENTIAL_JOBS: dict[str, tuple[str, str]] = {
    "run-evening": ("ingest-eod", "pipeline-evening"),
    "run-morning": ("ingest-morning", "pipeline-morning"),
    "run-postmarket": ("ingest-postmarket", "pipeline-postmarket"),
    "run-weekly": ("ingest-weekly", "pipeline-weekly"),
}

PIPELINE_TO_INGEST_JOB: dict[str, str] = {
    "pipeline-evening": "ingest-eod",
    "pipeline-morning": "ingest-morning",
    "pipeline-postmarket": "ingest-postmarket",
    "pipeline-weekly": "ingest-weekly",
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


def _serialize_route_matrix(cov_builder: NineRouteCoverageBuilder) -> list[dict[str, Any]]:
    matrix = cov_builder.build_matrix()
    serialized: list[dict[str, Any]] = []
    for idx, entry in enumerate(matrix, start=1):
        dumped = entry.model_dump(mode="json")
        serialized.append(
            {
                "route_id": idx,
                "status": entry.status.value,
                "source": dumped.get("source") or dumped.get("source_used") or "",
            }
        )
    return serialized


def _load_staged_route_coverage(
    cov_builder: NineRouteCoverageBuilder,
    *,
    staging_dir: Path,
    ingest_job: str,
    session_date: str,
) -> bool:
    cov_file = staging_dir / ingest_job / session_date / "routes_coverage.json"
    if not cov_file.exists():
        return False
    try:
        items = json.loads(cov_file.read_text(encoding="utf-8"))
        for item in items:
            route_id = int(item["route_id"])
            status = RouteStatus(item["status"])
            source = str(item.get("source") or f"Staged {ingest_job}")
            cov_builder.record_route(route_id, status=status, source=source)
        return True
    except Exception as exc:
        logger.warning("Failed to load staged route coverage '%s': %s", cov_file, exc)
        return False


def _run_ingest_job(
    job: str,
    target_date: str | None,
    *,
    watermark_ledger: WatermarkLedger,
    staging_dir: Path = DEFAULT_STAGING_DIR,
    connectors_override: dict[str, ConnectorFn] | None = None,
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

    cov_builder = NineRouteCoverageBuilder(default_window=gate.cutoff_time_ist)
    summary = run_ingest_job(
        job,
        explicit_date=target_date,
        staging_root=staging_dir,
        watermark_ledger=watermark_ledger,
        coverage_builder=cov_builder,
        now_ist=now_ist,
        connectors_override=connectors_override,
    )

    # Persist 9-route coverage matrix under session_date for the paired pipeline-* job
    cov_dir = staging_dir / job / gate.session_date
    cov_dir.mkdir(parents=True, exist_ok=True)
    (cov_dir / "routes_coverage.json").write_text(
        json.dumps(_serialize_route_matrix(cov_builder), indent=2) + "\n",
        encoding="utf-8",
    )

    completed_gate = mark_completed(gate)
    logger.info(
        "Completed '%s' for %s | status=%s | staging=%s | start=%s | end=%s",
        job,
        completed_gate.session_date,
        summary["status"],
        summary["staging_dir"],
        completed_gate.start_time_ist,
        completed_gate.completion_time_ist,
    )
    return 0 if summary["status"] in ("COMPLETE", "PRELIMINARY") else 1


def _run_formal_pipeline_job(
    job: str,
    target_date: str | None,
    *,
    watermark_ledger: WatermarkLedger,
    frozen_storage: ArtifactStorageBackend,
    pdf_storage: PdfStorageBackend,
    outcome_ledger: OutcomeLedger,
    failure_ledger: FailureLedger,
    weekly_ledger: WeeklyReviewLedger,
    staging_dir: Path = DEFAULT_STAGING_DIR,
) -> int:
    mode = JOB_TO_MODE[job]
    gate = evaluate_calendar_gate(mode, target_date)
    now_ist = datetime.now(IST)
    # Distinct invocations within a second must not overwrite the original freeze or PDF.
    run_id = f"RUN{now_ist:%H%M%S}-{time_ns()}"
    session_date = gate.session_date
    drive_client = getattr(frozen_storage, "client", None)
    history = load_frozen_history(frozen_storage.base_dir) if drive_client is not None else None
    if drive_client is not None and (history is None or history.target_date != session_date):
        raise ValueError(f"Missing bounded frozen-history snapshot for {session_date}")
    if history is not None and history.recovery_basename:
        from titan.render.pdf_recovery import recover_cached_pdfs

        candidate = history.recovery_basename
        by_name = {r.artifact_basename: r for r in history.freeze_records}
        recovered, issues = recover_cached_pdfs(
            drive_client, frozen_storage.base_dir, pdf_storage, [by_name.get(candidate, candidate)],
        )
        history.pdf_recovery.update(issues)
        for record in recovered:
            name = record.artifact_basename
            by_name[name] = record
            if record.pdf_recovered_at_ist and name not in issues:
                history.pdf_recovery[name] = record.pdf_recovered_at_ist
            history.unknown_pdf = [item for item in history.unknown_pdf if item != name]
            history.unverified_link_claims = [item for item in history.unverified_link_claims if item != name]
            history.unknown_json = [item for item in history.unknown_json if item != name]
            history.unindexed = [item for item in history.unindexed if item != name]
        history.freeze_records = list(by_name.values())
    history_notes: list[str] = []
    recall_unavailable_reason = ""
    missing_morning_parent = False
    if history is not None and (history.unknown_json or history.unknown_pdf or history.unindexed):
        history_notes.append(
            f"Prior frozen history: {len(history.unindexed)} unindexed reports, "
            f"{len(history.unknown_json)} unknown JSON freeze states and {len(history.unknown_pdf)} unknown PDF states."
        )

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
    else:
        paired_ingest = PIPELINE_TO_INGEST_JOB.get(job)
        if paired_ingest:
            loaded = _load_staged_route_coverage(
                cov_builder,
                staging_dir=staging_dir,
                ingest_job=paired_ingest,
                session_date=session_date,
            )
            if loaded:
                logger.info(
                    "SOP-04 Loaded staged route coverage from '%s' for %s.",
                    paired_ingest,
                    session_date,
                )
        # Unrecorded or failed routes remain fail-closed Unavailable -> PRELIMINARY (SOP-04)

    routes_matrix = cov_builder.build_matrix()
    completeness = determine_report_completeness(routes_matrix, pending_items=[])

    # Phase 4: Hydrate staged exchange data for live trading sessions
    staged_data = None
    paired_ingest = PIPELINE_TO_INGEST_JOB.get(job)
    if gate.is_trading_day and paired_ingest:
        staged_data = load_staged_session_data(
            staging_root=staging_dir,
            ingest_job=paired_ingest,
            session_date=session_date,
        )
        if staged_data.loaded_sources:
            logger.info(
                "Phase 4 Staged Data (%s) | sources=%d | unique_issuers=%d | deals=%d | bse_ann=%d",
                paired_ingest,
                len(staged_data.loaded_sources),
                staged_data.universe.unique_issuer_count(),
                len(staged_data.nse_deals),
                len(staged_data.bse_announcements),
            )

    triage = None
    if mode in (RunMode.EVENING_DISCOVERY, RunMode.MORNING_SCAN) and staged_data is not None:
        triage = run_discovery_triage(
            staged_data, session_date=session_date, run_id=run_id,
            reviews=load_bse_filing_reviews(staging_dir.parent / "processed"),
            cutoff=min(now_ist, datetime.fromisoformat(gate.cutoff_time_ist)),
            observed_at=now_ist,
        )
        if triage.momentum_scan is not None:
            routes_matrix = momentum_route_coverage(routes_matrix, triage.momentum_scan)
        completeness = determine_report_completeness(routes_matrix, pending_items=triage.pending_items)
        logger.info(
            "Phase 5A Discovery Triage | raw=%d | unique=%d | routine=%d | headline=%d | flagged=%d | pending=%d",
            triage.accounting.raw_items,
            triage.accounting.unique_items,
            triage.accounting.routine_items,
            len(triage.headline_decisions),
            len(triage.flagged_decisions),
            len(triage.pending_items),
        )

    # SOP-19: Build same-cutoff RVOL20 baseline for next trading session strictly before its pre-open cutoff
    if mode == RunMode.EVENING_DISCOVERY and staged_data and staged_data.loaded_sources:
        next_session = next_trading_day(session_date)
        next_gate = evaluate_calendar_gate(RunMode.MORNING_SCAN, next_session)
        cutoff_dt = datetime.fromisoformat(next_gate.cutoff_time_ist)
        candidates = staged_data.build_baseline_candidates()
        if now_ist <= cutoff_dt and any(c.rvol20 is not None for c in candidates):
            baseline = build_same_cutoff_rvol20_baseline(
                session_date=next_session,
                cutoff_time_ist=next_gate.cutoff_time_ist,
                created_at_ist=now_ist.isoformat(),
                candidates=candidates,
            )
            out_dir = staging_dir / job / session_date
            out_dir.mkdir(parents=True, exist_ok=True)
            (out_dir / "same_cutoff_baseline.json").write_text(
                baseline.model_dump_json(indent=2) + "\n", encoding="utf-8"
            )
            logger.info(
                "SOP-19 Same-Cutoff Baseline Saved | id=%s | candidates=%d",
                baseline.baseline_id,
                len(candidates),
            )

    # SOP-17: Top-20 missed-mover recall once official EOD Bhavcopies are staged (16:02 post-market or 20:45 evening)
    recall_rep = None
    if mode in (RunMode.POST_MARKET_REVIEW, RunMode.EVENING_DISCOVERY) and gate.is_trading_day:
        if mode == RunMode.EVENING_DISCOVERY and staged_data and staged_data.loaded_sources:
            recall_source = staged_data
        else:
            eod_staged = load_staged_session_data(
                staging_root=staging_dir,
                ingest_job="ingest-eod",
                session_date=session_date,
            )
            recall_source = eod_staged if eod_staged.loaded_sources else staged_data
        market_entries = recall_source.build_market_mover_entries() if recall_source else []
        if history is not None and history.missing_target:
            recall_unavailable_reason = (
                f"Recall withheld for {session_date}: {len(history.missing_target)} same-session frozen "
                "reports lack decision evidence at cutoff."
            )
            history_notes.append(recall_unavailable_reason)
        elif market_entries:
            assessed_today = history.target_decisions if history is not None else [
                d for r in _load_prior_frozen_reports(frozen_storage.base_dir)
                if r.calendar_gate.session_date == session_date
                for d in (r.headline_decisions + r.flagged_decisions)
            ]
            recall_rep = evaluate_missed_mover_recall(
                session_date=session_date,
                market_entries=market_entries,
                assessed_decisions=assessed_today,
            )
            out_dir = staging_dir / "pipeline-postmarket" / session_date
            out_dir.mkdir(parents=True, exist_ok=True)
            (out_dir / "recall_report.json").write_text(
                recall_rep.model_dump_json(indent=2) + "\n", encoding="utf-8"
            )
            logger.info(
                "SOP-17 Post-Market Recall Saved | issuers=%d | Top20_Gainers=%s | Top20_Losers=%s",
                recall_rep.eligible_unique_issuers,
                recall_rep.top20_gainers_recall.headline_recall_display,
                recall_rep.top20_losers_recall.headline_recall_display,
            )

    # Morning continuity check (SOP-13)
    if mode == RunMode.MORNING_SCAN and gate.is_trading_day:
        prev_day = previous_trading_day(session_date)
        logger.info("SOP-13 Morning Continuity | session=%s | expected_parent_evening=%s", session_date, prev_day)
        if history is None:
            parent_res = resolve_parent_evening_run(expected_parent_date=prev_day, archive_dir=frozen_storage.base_dir)
        else:
            parents = []
            if history.parent_filename:
                parent_file = frozen_storage.base_dir / history.parent_filename
                parents.append(TitanRunReport.model_validate_json(parent_file.read_bytes()))
            parent_res = resolve_parent_evening_run(expected_parent_date=prev_day, candidate_reports=parents)
        if not parent_res.found:
            logger.warning("%s", parent_res.continuity_warning)
            if history is not None:
                missing_morning_parent = True
                history_notes.append(parent_res.continuity_warning)
        pre_open = PreOpenObservation(
            cutoff_time_ist=gate.cutoff_time_ist,
            pre_open_observed=False,
        )
        logger.info("SOP-13 Pre-Open Gate: %s", pre_open.notes)

    # Read the operational PDF state before freezing this run.
    if history is None:
        raw_records = [r.freeze_record for r in _load_prior_frozen_reports(frozen_storage.base_dir)]
        unverified_claims = {r.artifact_basename for r in raw_records if r.pdf_state == PdfDeliveryState.LINKED}
        prior_records = [unverified_legacy_link(r) for r in raw_records]
        unknown_pdf = unverified_claims
    else:
        prior_records = history.freeze_records
        unknown_pdf = set(history.unknown_pdf)
        unverified_claims = set(history.unverified_link_claims)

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
            all_freeze_records=prior_records,
            unknown_json=frozenset(history.unknown_json) if history is not None else frozenset(),
            unknown_pdf=frozenset(unknown_pdf),
            unindexed=frozenset(history.unindexed) if history is not None else frozenset(),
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
    if history_notes:
        completed_gate.notes += " " + " ".join(history_notes)
        if mode == RunMode.WEEKLY_REVIEW or recall_unavailable_reason or missing_morning_parent:
            completeness = ReportCompleteness.PRELIMINARY

    report = TitanRunReport(
        run_id=run_id,
        mode=mode,
        calendar_gate=completed_gate,
        watermarks=latest_watermarks,
        routes_coverage=routes_matrix,
        completeness=completeness,
        accounting=(
            triage.accounting
            if triage
            else UniqueItemAccounting(
                raw_items=0,
                unique_items=0,
                routine_items=0,
                assessed_items=0,
                pending_items=0,
                candidate_signals_separate=0,
            )
        ),
        momentum_scan=triage.momentum_scan if triage else None,
        routine_items=triage.routine_items if triage else [],
        pending_items=triage.pending_items if triage else [],
        headline_decisions=triage.headline_decisions if triage else [],
        flagged_decisions=triage.flagged_decisions if triage else [],
        developing_restriction_items=triage.developing_restriction_items if triage else [],
        rejected_thesis_items=triage.rejected_thesis_items if triage else [],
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
    outstanding = [
        r for r in prior_records
        if r.pdf_state != PdfDeliveryState.LINKED and r.artifact_basename != basename
        and (r.artifact_basename not in unknown_pdf or r.artifact_basename in unverified_claims)
    ]
    _final_report, pdf_res = deliver_and_verify_pdf(
        frozen_report,
        storage=pdf_storage,
        carry_forward_ids=[r.carry_forward_record_id or r.artifact_basename for r in outstanding],
    )
    logger.info(
        "SOP-15 PDF Delivery | state=%s | %s",
        pdf_res.pdf_state.value,
        pdf_res.final_response_footer,
    )

    processed_dir = staging_dir.parent / "processed"
    digest_path, recall_summary_path = export_sop_v3_processed_artifacts(
        processed_dir=processed_dir,
        report=_final_report,
        staged_data=staged_data,
        staging_dir=staging_dir,
        outcome_ledger=outcome_ledger,
        failure_ledger=failure_ledger,
        recall_report=recall_rep,
        recall_unavailable_reason=recall_unavailable_reason,
        frozen_history=history,
        outstanding_pdfs=outstanding,
    )
    logger.info(
        "SOP V3 Processed Digest Exported | digest=%s (%d B) | recall=%s (%d B)",
        digest_path.name,
        digest_path.stat().st_size,
        recall_summary_path.name,
        recall_summary_path.stat().st_size,
    )

    if drive_client is not None and freeze_res.durably_frozen:
        if not save_final_frozen_summary(drive_client, frozen_storage.base_dir, _final_report):
            logger.error("Could not verify frozen source for compact summary: %s", basename)
            return 1
    if (not freeze_res.durably_frozen or pdf_res.pdf_state not in (PdfDeliveryState.SAVED, PdfDeliveryState.LINKED)
            or not is_delivery_link(pdf_res.pdf_link, pdf_res.pdf_file_id)):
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
    staging_dir: Path = DEFAULT_STAGING_DIR,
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
        staged_eod = load_staged_session_data(
            staging_root=staging_dir,
            ingest_job="ingest-eod",
            session_date=session_date,
        )
        entries: list[MarketMoverEntry] = staged_eod.build_market_mover_entries()
        if not entries:
            staging_file = staging_dir / session_date / "market_entries.json"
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


def dispatch(
    job: str,
    target_date: str | None,
    ticker: str | None,
    dry_run: bool,
    *,
    staging_dir: Path = DEFAULT_STAGING_DIR,
) -> int:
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

    # An unattended ingest and its following pipeline must share the same IST session.
    target_date = target_date or start_ist.date().isoformat()
    drive_sync: GoogleDriveStateSync | None = None
    gdrive_cfg = GDriveConfig.from_env()
    if gdrive_cfg is not None:
        logger.info(
            "Google Drive durable storage ACTIVE | root_folder_id=%s",
            gdrive_cfg.root_folder_id,
        )
        service = build_drive_service(gdrive_cfg)
        drive_client = GoogleDriveClient(service, gdrive_cfg.root_folder_id)
        drive_sync = GoogleDriveStateSync(
            drive_client,
            frozen_dir=DEFAULT_FROZEN_DIR,
            staging_dir=staging_dir,
        )
        pipeline_job = SEQUENTIAL_JOBS[job][1] if job in SEQUENTIAL_JOBS else job
        gate = evaluate_calendar_gate(JOB_TO_MODE[pipeline_job], target_date)
        drive_sync.sync_down(
            job=job, session_date=gate.session_date, is_trading_day=gate.is_trading_day,
            cutoff=min(start_ist, datetime.fromisoformat(gate.cutoff_time_ist)),
        )
        frozen_storage: ArtifactStorageBackend = GoogleDriveArtifactStorage(
            drive_client, local_cache_dir=DEFAULT_FROZEN_DIR
        )
        pdf_storage: PdfStorageBackend = GoogleDrivePdfStorage(
            drive_client, local_cache_dir=DEFAULT_PDF_DIR
        )
    else:
        frozen_storage = LocalFilesystemStorage(DEFAULT_FROZEN_DIR)
        pdf_storage = LocalPdfStorage(DEFAULT_PDF_DIR)

    watermark_ledger = WatermarkLedger()
    outcome_ledger = OutcomeLedger()
    failure_ledger = FailureLedger()
    weekly_ledger = WeeklyReviewLedger()

    try:
        if job in SEQUENTIAL_JOBS:
            ingest_job, pipeline_job = SEQUENTIAL_JOBS[job]
            logger.info(
                "ADR-0000 Sequential Run '%s' | Step 1: %s -> Step 2: %s",
                job,
                ingest_job,
                pipeline_job,
            )
            ingest_rc = _run_ingest_job(
                ingest_job,
                target_date,
                watermark_ledger=watermark_ledger,
                staging_dir=staging_dir,
            )
            if ingest_rc != 0:
                logger.warning(
                    "Sequential Run '%s': '%s' returned rc=%d; proceeding to '%s' so PRELIMINARY JSON & PDF are still delivered (SOP-04/15).",
                    job,
                    ingest_job,
                    ingest_rc,
                    pipeline_job,
                )
            pipeline_rc = _run_formal_pipeline_job(
                pipeline_job,
                target_date,
                watermark_ledger=watermark_ledger,
                frozen_storage=frozen_storage,
                pdf_storage=pdf_storage,
                outcome_ledger=outcome_ledger,
                failure_ledger=failure_ledger,
                weekly_ledger=weekly_ledger,
                staging_dir=staging_dir,
            )
            return 0 if (ingest_rc == 0 and pipeline_rc == 0) else 1

        if job.startswith("ingest-"):
            return _run_ingest_job(
                job,
                target_date,
                watermark_ledger=watermark_ledger,
                staging_dir=staging_dir,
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
                staging_dir=staging_dir,
            )

        return _run_manual_command(
            job,
            target_date,
            ticker,
            watermark_ledger=watermark_ledger,
            outcome_ledger=outcome_ledger,
            failure_ledger=failure_ledger,
            frozen_dir=DEFAULT_FROZEN_DIR,
            staging_dir=staging_dir,
        )
    finally:
        if drive_sync is not None:
            drive_sync.sync_up()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="titan.cli",
        description=f"TITAN MOMENTUM Master SOP {SOP_VERSION_LOCK} Cloud Run Control Plane",
    )
    parser.add_argument(
        "--job",
        required=True,
        choices=sorted([*VALID_JOBS, "acknowledge-pdf"]),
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
    receipt = parser.add_argument_group("acknowledge-pdf (after the link was posted)")
    receipt.add_argument("--artifact-basename", help="Original frozen report basename")
    receipt.add_argument("--frozen-sha256", help="SHA-256 of the verified frozen JSON")
    receipt.add_argument("--response-id", help="Posted assistant message ID in the conversation export")
    receipt.add_argument("--transcript", type=Path, help="Official ChatGPT conversations.json export")
    parser.add_argument(
        "--staging-dir",
        type=Path,
        default=DEFAULT_STAGING_DIR,
        help="Optional local staging directory root.",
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
    receipt = (args.artifact_basename, args.frozen_sha256, args.response_id, args.transcript)
    if args.job == "acknowledge-pdf":
        from titan.render.chat_export import read_posted_response
        from titan.storage.frozen_history import acknowledge_pdf_publication

        if not all(receipt) or not ARTIFACT_NAME_PATTERN.fullmatch(args.artifact_basename) or not re.fullmatch(
            r"[0-9a-f]{64}", args.frozen_sha256
        ):
            parser.error("acknowledge-pdf requires an original --artifact-basename, --frozen-sha256, --response-id and --transcript")
        try:
            posted = read_posted_response(args.transcript, args.response_id)
        except (OSError, ValueError):
            logger.error("Unable to read the supplied ChatGPT conversation export.")
            return 1
        if posted is None or not posted.visible_urls:
            logger.error("No completed, visible assistant response with a clickable link matched that message ID.")
            return 1
        if args.dry_run:
            return 0
        cfg = GDriveConfig.from_env()
        if cfg is None:
            logger.error("The published PDF receipt requires the configured Drive store.")
            return 1
        client = GoogleDriveClient(build_drive_service(cfg), cfg.root_folder_id)
        ok = acknowledge_pdf_publication(
            client, basename=args.artifact_basename, frozen_sha256=args.frozen_sha256,
            response_id=args.response_id, fetch_posted_response=lambda rid: posted if rid == posted.response_id else None,
        )
        logger.info("PDF publication receipt %s for %s.", "verified" if ok else "unverified", args.artifact_basename)
        return 0 if ok else 1
    if any(receipt):
        parser.error("Publication receipt arguments apply only to --job acknowledge-pdf")
    return dispatch(
        job=args.job,
        target_date=args.target_date,
        ticker=args.ticker,
        dry_run=args.dry_run,
        staging_dir=args.staging_dir,
    )


if __name__ == "__main__":
    sys.exit(main())
