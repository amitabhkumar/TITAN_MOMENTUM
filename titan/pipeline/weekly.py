from __future__ import annotations

from datetime import datetime
import math
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo
from pydantic import BaseModel, Field, model_validator

from titan.features.universe import is_ordinary_equity
from titan.outcomes.failures import FailureInvestigationRecord, summarize_failures_by_category
from titan.outcomes.recall import MissedMoverRecallReport
from titan.outcomes.reconcile import DirectionalVerdict, OutcomeRecord
from titan.schemas.sop_v3_models import (
    CohortType,
    Direction,
    FailureCategory,
    FreezeRecord,
    JsonFreezeState,
    PdfDeliveryState,
    SOP_VERSION_LOCK,
    SetupType,
)

IST = ZoneInfo("Asia/Kolkata")
DEFAULT_WEEKLY_LEDGER_PATH = Path("data_local/ledger/weekly_reviews.jsonl")
NSE_BSE_OPEN_HHMM = "09:15:00"


class PreCutoffBaselineCandidate(BaseModel):
    """Pre-cutoff ordinary equity candidate for the mechanical RVOL20 baseline."""

    issuer_name: str
    exchange: Literal["NSE", "BSE"]
    ticker: str
    series: str
    isin: str
    prior_return_pct: float
    reported_turnover_inr: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    rvol20: float | None = None


class BaselinePick(BaseModel):
    """Single mechanical RVOL20 Top-5 baseline selection frozen before market open."""

    rank: int = Field(ge=1, le=5)
    side: Literal["Positive", "Negative"]
    implied_direction: Literal[Direction.BULLISH, Direction.BEARISH]
    issuer_name: str
    exchange: Literal["NSE", "BSE"]
    ticker: str
    series: str
    isin: str
    prior_return_pct: float
    reported_turnover_inr: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    rvol20: float
    realized_daily_return_pct: float | None = None
    realized_signed_return_pct: float | None = None


class SameCutoffRvol20Baseline(BaseModel):
    """
    SOP-19: Mechanical RVOL20 Top-5 positive & Top-5 negative baseline created at the
    exact same pre-open cutoff as the TITAN forecast. Never backfilled after outcomes.
    """

    baseline_id: str
    session_date: str
    cutoff_time_ist: str
    created_at_ist: str
    is_backfilled_after_outcomes: Literal[False] = False
    gaps: list[str] = Field(default_factory=list)
    top5_positive: list[BaselinePick] = Field(default_factory=list, max_length=5)
    top5_negative: list[BaselinePick] = Field(default_factory=list, max_length=5)

    @model_validator(mode="after")
    def validate_pre_open_creation(self) -> "SameCutoffRvol20Baseline":
        created_dt = datetime.fromisoformat(self.created_at_ist)
        if created_dt.tzinfo is None:
            created_dt = created_dt.replace(tzinfo=IST)

        cutoff_dt = datetime.fromisoformat(self.cutoff_time_ist)
        if cutoff_dt.tzinfo is None:
            cutoff_dt = cutoff_dt.replace(tzinfo=IST)

        open_dt = datetime.fromisoformat(f"{self.session_date}T{NSE_BSE_OPEN_HHMM}+05:30")

        if created_dt > cutoff_dt:
            raise ValueError(
                f"SOP-19: Baseline created_at_ist ({self.created_at_ist}) exceeds cutoff_time_ist ({self.cutoff_time_ist})."
            )
        if created_dt >= open_dt:
            raise ValueError(
                f"SOP-19: Baseline must be created strictly before market open ({open_dt.isoformat()}); post-outcome backfilling is forbidden."
            )
        return self


def build_same_cutoff_rvol20_baseline(
    *,
    session_date: str,
    cutoff_time_ist: str,
    created_at_ist: str,
    candidates: list[PreCutoffBaselineCandidate],
) -> SameCutoffRvol20Baseline:
    """
    SOP-19: Construct the pre-open RVOL20 Top-5 positive and Top-5 negative baseline
    at the exact same cutoff as TITAN's forecast.
    """
    # Deduplicate cross-listed ISINs, by RVOL20, reported turnover, then stable identifier
    def order(c):
        turnover = c.reported_turnover_inr
        return (-c.rvol20, turnover is None, -(turnover or 0), c.isin, c.exchange, c.series, c.ticker)

    by_isin: dict[str, PreCutoffBaselineCandidate] = {}
    for c in candidates:
        clean_isin = c.isin.strip().upper()
        if not is_ordinary_equity(exchange=c.exchange, series=c.series, isin=clean_isin):
            continue
        if c.rvol20 is None or c.rvol20 <= 0:
            continue
        if abs(c.prior_return_pct) <= 1e-9:
            continue

        if clean_isin not in by_isin:
            by_isin[clean_isin] = c
        else:
            prev = by_isin[clean_isin]
            assert prev.rvol20 is not None
            if order(c) < order(prev):
                by_isin[clean_isin] = c

    deduped = list(by_isin.values())

    pos_sorted = sorted(
        [c for c in deduped if c.prior_return_pct > 0],
        key=order,
    )[:5]

    neg_sorted = sorted(
        [c for c in deduped if c.prior_return_pct < 0],
        key=order,
    )[:5]

    top5_pos = [
        BaselinePick(
            rank=idx,
            side="Positive",
            implied_direction=Direction.BULLISH,
            issuer_name=c.issuer_name.strip(),
            exchange=c.exchange,
            ticker=c.ticker.strip().upper(),
            series=c.series.strip().upper(),
            isin=c.isin.strip().upper(),
            prior_return_pct=c.prior_return_pct, reported_turnover_inr=c.reported_turnover_inr,
            rvol20=float(c.rvol20),
        )
        for idx, c in enumerate(pos_sorted, start=1)
    ]

    top5_neg = [
        BaselinePick(
            rank=idx,
            side="Negative",
            implied_direction=Direction.BEARISH,
            issuer_name=c.issuer_name.strip(),
            exchange=c.exchange,
            ticker=c.ticker.strip().upper(),
            series=c.series.strip().upper(),
            isin=c.isin.strip().upper(),
            prior_return_pct=c.prior_return_pct, reported_turnover_inr=c.reported_turnover_inr,
            rvol20=float(c.rvol20),
        )
        for idx, c in enumerate(neg_sorted, start=1)
    ]

    return SameCutoffRvol20Baseline(
        baseline_id=f"BASE-RVOL20-{session_date}",
        session_date=session_date,
        cutoff_time_ist=cutoff_time_ist,
        created_at_ist=created_at_ist,
        gaps=(["Reported turnover unavailable for at least one eligible security. "
               "Missing amounts sort last at tied RVOL20. No proxy used."]
              if any(c.reported_turnover_inr is None for c in deduped) else []),
        top5_positive=top5_pos,
        top5_negative=top5_neg,
    )


class V3OutcomeObservation(BaseModel):
    """Wrapper ensuring only genuine, non-reconstructed V3.0 Rev 1 outcomes enter weekly/cumulative stats."""

    sop_version: Literal["V3.0_Rev1"] = SOP_VERSION_LOCK
    is_reconstructed: Literal[False] = False
    setup_type: SetupType | None
    confidence: Literal["High", "Medium", "Low"] | None
    outcome: OutcomeRecord


class WindowPerformanceSummary(BaseModel):
    """SOP-19 metrics computed identically for both Weekly and Cumulative V3.0 windows."""

    window_label: Literal["Weekly", "Cumulative"]
    sessions_count: int
    pre_open_scored_count: int
    pre_open_correct_count: int
    pre_open_hit_rate_pct: float | None = None
    pre_open_mean_signed_return_pct: float | None = None
    frozen_unissued_count: int
    late_cohort_count: int
    h1_final_mean_signed_pct: float | None = None
    h3_final_mean_signed_pct: float | None = None
    h5_final_mean_signed_pct: float | None = None
    baseline_scored_count: int | None
    baseline_hit_rate_pct: float | None = None
    baseline_mean_signed_return_pct: float | None = None
    edge_vs_baseline_hit_rate_pp: float | None = None
    edge_vs_baseline_mean_return_pp: float | None = None
    recorded_gainer_rows: int = 0
    recorded_loser_rows: int = 0
    excluded_recall_sessions: list[str] = Field(default_factory=list)
    top20_gainers_opportunities: int | None
    top20_gainers_headline_hits: int | None
    top20_gainers_expanded_hits: int | None
    top20_losers_opportunities: int | None
    top20_losers_headline_hits: int | None
    top20_losers_expanded_hits: int | None
    failure_counts_by_category: dict[str, int]
    weighting_questions_count: int
    unfrozen_artifacts_count: int
    undelivered_pdfs_count: int
    unknown_json_count: int = 0
    unknown_pdf_count: int = 0
    unindexed_freezes_count: int = 0


class GovernanceFloorStatus(BaseModel):
    """
    SOP-19 Statistical Governance Floors:
    - Exploratory diagnostic floor: 20-30 scored PreOpenIssued calls
    - Formal rule-change review floor: >= 60 scored PreOpenIssued calls AND >= 100 Top-20 mover opportunities AND >= 20 sessions
    - Predictive changes always require human approval (autonomous mutation forbidden)
    """

    cumulative_pre_open_scored: int
    cumulative_top20_opportunities: int | None
    cumulative_sessions: int
    exploratory_floor_met: bool
    formal_rule_review_floor_met: bool
    governance_tier: Literal[
        "INSUFFICIENT_SAMPLE_NO_TUNING",
        "EXPLORATORY_DIAGNOSTIC_ONLY",
        "ELIGIBLE_FOR_HUMAN_APPROVED_REVIEW",
    ]
    human_approval_required: Literal[True] = True
    autonomous_rule_mutation_forbidden: Literal[True] = True
    explanation: str


class WeeklyQuestionAnswer(BaseModel):
    """One of the 6 mandatory SOP-19 weekly review questions."""

    question_id: Literal["Q1", "Q2", "Q3", "Q4", "Q5", "Q6"]
    question_title: str
    answer_summary: str


class WeeklyStrategyReviewReport(BaseModel):
    """SOP-19: Complete Saturday 08:00 IST Weekly & Cumulative Strategy Review."""

    sop_version: Literal["V3.0_Rev1"] = SOP_VERSION_LOCK
    review_run_id: str
    review_date_saturday: str
    week_start_date: str
    week_end_date: str
    generated_at_ist: str
    legacy_versions_excluded: list[str] = Field(
        default_factory=lambda: ["V1.3", "V1.4", "V2.0", "V2.1", "V2.2", "V2.3"]
    )
    reconstructed_forecasts_excluded: Literal[True] = True
    unavailable_inputs: list[str] = Field(default_factory=list)
    weekly_summary: WindowPerformanceSummary
    cumulative_summary: WindowPerformanceSummary
    governance_floors: GovernanceFloorStatus
    six_weekly_questions: list[WeeklyQuestionAnswer] = Field(min_length=6, max_length=6)


def recall_scoreable(report: MissedMoverRecallReport) -> bool:
    """An archived mover screen alone is never evidence of published recall."""
    if (report.publication_verified is not True or report.mover_reference_verified is not True
            or report.eligible_unique_issuers <= 0):
        return False
    seen = set()
    for side, sign, rows, metric in (
        ("Gainer", 1, report.top20_gainers, report.top20_gainers_recall),
        ("Loser", -1, report.top20_losers, report.top20_losers_recall),
    ):
        if (len(rows) > 20 or metric.denominator != len(rows)
                or metric.headline_hits != sum(r.captured_headline for r in rows)
                or metric.expanded_hits != sum(r.captured_expanded for r in rows)):
            return False
        for hits, pct in ((metric.headline_hits, metric.headline_recall_pct),
                          (metric.expanded_hits, metric.expanded_recall_pct)):
            if rows and (pct is None or not math.isclose(pct, 100 * hits / len(rows))):
                return False
            if not rows and pct is not None:
                return False
        previous = math.inf
        for rank, row in enumerate(rows, 1):
            key = row.isin.strip().upper()
            if (row.rank != rank or row.side != side or key in seen
                    or not is_ordinary_equity(exchange=row.exchange, series=row.series, isin=key)
                    or not all(math.isfinite(v) and v > 0 for v in (row.prev_close, row.close_price))
                    or not 0 < sign * row.return_pct <= previous
                    or not math.isclose(row.return_pct, 100 * (row.close_price / row.prev_close - 1), abs_tol=1e-8)
                    or (row.captured_headline and not row.captured_expanded)
                    or (row.captured_expanded and not row.matched_decision_ids)):
                return False
            previous = sign * row.return_pct
            seen.add(key)
    return len(seen) <= report.eligible_unique_issuers


def _aggregate_window(
    *,
    window_label: Literal["Weekly", "Cumulative"],
    session_dates: list[str],
    observations: list[V3OutcomeObservation],
    baselines: list[SameCutoffRvol20Baseline] | None,
    recall_reports: list[MissedMoverRecallReport] | None,
    failures: list[FailureInvestigationRecord],
    freeze_records: list[FreezeRecord],
    unknown_json: frozenset[str] = frozenset(),
    unknown_pdf: frozenset[str] = frozenset(),
    unindexed: frozenset[str] = frozenset(),
) -> WindowPerformanceSummary:
    # Preserve source rows, even for unverified, duplicate or otherwise excluded sessions.
    raw_reports = recall_reports or []
    excluded = set()
    if recall_reports:
        dates = [r.session_date for r in recall_reports]
        excluded = {r.session_date for r in recall_reports
                    if not recall_scoreable(r) or dates.count(r.session_date) > 1}
        recall_reports = [r for r in recall_reports if r.session_date not in excluded] or None
    elif session_dates:
        recall_reports = None
    if baselines == [] and session_dates:
        baselines = None
    pre_open_obs = [
        o for o in observations if o.outcome.cohort == CohortType.PRE_OPEN_ISSUED
    ]
    frozen_unissued_cnt = sum(
        1 for o in observations if o.outcome.cohort == CohortType.FROZEN_UNISSUED
    )
    late_cnt = sum(1 for o in observations if o.outcome.cohort == CohortType.LATE)

    scored_pre = [
        o
        for o in pre_open_obs
        if o.outcome.daily_repricing.directional_verdict
        in (DirectionalVerdict.CORRECT, DirectionalVerdict.FLAT, DirectionalVerdict.INCORRECT)
        and o.outcome.daily_repricing.signed_return_pct is not None
    ]
    correct_pre = sum(
        1
        for o in scored_pre
        if o.outcome.daily_repricing.directional_verdict == DirectionalVerdict.CORRECT
    )
    pre_hit_rate = (correct_pre / len(scored_pre) * 100.0) if scored_pre else None
    pre_mean_ret = (
        sum(float(o.outcome.daily_repricing.signed_return_pct) for o in scored_pre) / len(scored_pre)
        if scored_pre
        else None
    )

    def _horizon_mean(h_key: Literal["H1", "H3", "H5"]) -> float | None:
        vals = [
            float(o.outcome.follow_through[h_key].signed_return_pct)
            for o in scored_pre
            if o.outcome.follow_through[h_key].status.value == "Final"
            and o.outcome.follow_through[h_key].signed_return_pct is not None
        ]
        return (sum(vals) / len(vals)) if vals else None

    # Same-cutoff baseline realized performance
    base_picks: list[BaselinePick] = []
    for b in baselines or []:
        base_picks.extend(b.top5_positive)
        base_picks.extend(b.top5_negative)

    scored_base = [p for p in base_picks if p.realized_signed_return_pct is not None]
    base_correct = sum(1 for p in scored_base if float(p.realized_signed_return_pct) > 0.0)
    base_hit_rate = (base_correct / len(scored_base) * 100.0) if scored_base else None
    base_mean_ret = (
        sum(float(p.realized_signed_return_pct) for p in scored_base) / len(scored_base)
        if scored_base
        else None
    )

    # Different samples cannot support a same-cutoff edge.
    scored_dates = {o.outcome.signal_date for o in scored_pre}
    comparable = (bool(scored_dates) and len(scored_base) == len(base_picks)
                  and len(baselines or []) == len(scored_dates)
                  and {b.session_date for b in baselines or [] if b.top5_positive or b.top5_negative} == scored_dates)
    edge_hit_pp = (
        (pre_hit_rate - base_hit_rate)
        if comparable and pre_hit_rate is not None and base_hit_rate is not None
        else None
    )
    edge_ret_pp = (
        (pre_mean_ret - base_mean_ret)
        if comparable and pre_mean_ret is not None and base_mean_ret is not None
        else None
    )

    fail_counts = summarize_failures_by_category(failures)
    weighting_cnt = sum(1 for f in failures if f.is_weighting_question_not_oversight)

    unfrozen_cnt = sum(
        1
        for fr in freeze_records
        if fr.artifact_basename not in unknown_json and
        (fr.json_state != JsonFreezeState.VERIFIED or not fr.durably_frozen)
    )
    undelivered_cnt = sum(
        1 for fr in freeze_records if fr.artifact_basename not in unknown_pdf and fr.pdf_state != PdfDeliveryState.LINKED
    )

    return WindowPerformanceSummary(
        window_label=window_label,
        sessions_count=len(set(session_dates)),
        pre_open_scored_count=len(scored_pre),
        pre_open_correct_count=correct_pre,
        pre_open_hit_rate_pct=pre_hit_rate,
        pre_open_mean_signed_return_pct=pre_mean_ret,
        frozen_unissued_count=frozen_unissued_cnt,
        late_cohort_count=late_cnt,
        h1_final_mean_signed_pct=_horizon_mean("H1"),
        h3_final_mean_signed_pct=_horizon_mean("H3"),
        h5_final_mean_signed_pct=_horizon_mean("H5"),
        baseline_scored_count=len(scored_base) if scored_base or baselines == [] else None,
        recorded_gainer_rows=sum(len(r.top20_gainers) for r in raw_reports),
        recorded_loser_rows=sum(len(r.top20_losers) for r in raw_reports),
        excluded_recall_sessions=sorted(excluded),
        baseline_hit_rate_pct=base_hit_rate,
        baseline_mean_signed_return_pct=base_mean_ret,
        edge_vs_baseline_hit_rate_pp=edge_hit_pp,
        edge_vs_baseline_mean_return_pp=edge_ret_pp,
        top20_gainers_opportunities=(
            sum(r.top20_gainers_recall.denominator for r in recall_reports) if recall_reports is not None else None
        ),
        top20_gainers_headline_hits=(
            sum(r.top20_gainers_recall.headline_hits for r in recall_reports) if recall_reports is not None else None
        ),
        top20_gainers_expanded_hits=(
            sum(r.top20_gainers_recall.expanded_hits for r in recall_reports) if recall_reports is not None else None
        ),
        top20_losers_opportunities=(
            sum(r.top20_losers_recall.denominator for r in recall_reports) if recall_reports is not None else None
        ),
        top20_losers_headline_hits=(
            sum(r.top20_losers_recall.headline_hits for r in recall_reports) if recall_reports is not None else None
        ),
        top20_losers_expanded_hits=(
            sum(r.top20_losers_recall.expanded_hits for r in recall_reports) if recall_reports is not None else None
        ),
        failure_counts_by_category=fail_counts,
        weighting_questions_count=weighting_cnt,
        unfrozen_artifacts_count=unfrozen_cnt,
        undelivered_pdfs_count=undelivered_cnt,
        unknown_json_count=len(unknown_json), unknown_pdf_count=len(unknown_pdf),
        unindexed_freezes_count=len(unindexed),
    )


def evaluate_governance_floors(cumulative: WindowPerformanceSummary) -> GovernanceFloorStatus:
    """
    SOP-19: Evaluate statistical governance floors (20-30 exploratory; >=60 calls, >=100 Top-20
    mover opportunities, >=20 sessions for rule-change review) and enforce human approval.
    """
    calls = cumulative.pre_open_scored_count
    gainers = cumulative.top20_gainers_opportunities
    losers = cumulative.top20_losers_opportunities
    opps = gainers + losers if gainers is not None and losers is not None else None
    recall_progress = f"{opps}/100 Top-20 opps" if opps is not None else "Top-20 opportunity count unavailable"
    sessions = cumulative.sessions_count

    exploratory_met = calls >= 20
    formal_met = (calls >= 60) and (opps is not None and opps >= 100) and (sessions >= 20)

    if formal_met:
        tier: Literal[
            "INSUFFICIENT_SAMPLE_NO_TUNING",
            "EXPLORATORY_DIAGNOSTIC_ONLY",
            "ELIGIBLE_FOR_HUMAN_APPROVED_REVIEW",
        ] = "ELIGIBLE_FOR_HUMAN_APPROVED_REVIEW"
        msg = (
            f"Formal governance floor met ({calls}>=60 calls, {opps}>=100 Top-20 opps, {sessions}>=20 sessions). "
            "Rule proposals allowed ONLY with explicit human approval."
        )
    elif exploratory_met:
        tier = "EXPLORATORY_DIAGNOSTIC_ONLY"
        msg = (
            f"Exploratory floor met ({calls} calls in 20-30+ band; {recall_progress}; {sessions}/20 sessions). "
            "Diagnostic commentary only; formal rule changes locked until 60/100/20 floors are met."
        )
    else:
        tier = "INSUFFICIENT_SAMPLE_NO_TUNING"
        msg = (
            f"Below exploratory floor ({calls}/20 calls, {recall_progress}, {sessions}/20 sessions). "
            "Zero parameter or rule tuning permitted."
        )

    return GovernanceFloorStatus(
        cumulative_pre_open_scored=calls,
        cumulative_top20_opportunities=opps,
        cumulative_sessions=sessions,
        exploratory_floor_met=exploratory_met,
        formal_rule_review_floor_met=formal_met,
        governance_tier=tier,
        explanation=msg,
    )


def generate_weekly_strategy_review(
    *,
    review_run_id: str,
    review_date_saturday: str,
    week_start_date: str,
    week_end_date: str,
    all_session_dates: list[str],
    all_observations: list[V3OutcomeObservation],
    all_baselines: list[SameCutoffRvol20Baseline] | None,
    all_recall_reports: list[MissedMoverRecallReport] | None,
    all_failures: list[FailureInvestigationRecord],
    all_freeze_records: list[FreezeRecord],
    unknown_json: frozenset[str] = frozenset(),
    unknown_pdf: frozenset[str] = frozenset(),
    unindexed: frozenset[str] = frozenset(),
) -> WeeklyStrategyReviewReport:
    """
    SOP-19: Generate Saturday 08:00 IST Weekly & Cumulative Strategy Review covering
    all 6 mandatory questions, same-cutoff baseline comparison, and governance floors.
    """
    def _in_week(dt_str: str) -> bool:
        return week_start_date <= dt_str <= week_end_date

    week_dates = [d for d in all_session_dates if _in_week(d)]
    week_obs = [o for o in all_observations if _in_week(o.outcome.signal_date)]
    week_base = [b for b in all_baselines if _in_week(b.session_date)] if all_baselines is not None else None
    week_rec = [r for r in all_recall_reports if _in_week(r.session_date)] if all_recall_reports is not None else None
    week_fail = [f for f in all_failures if _in_week(f.session_date)]
    week_frz = [
        fr
        for fr in all_freeze_records
        if len(fr.artifact_basename) >= 21 and _in_week(fr.artifact_basename[11:21])
    ]

    weekly_sum = _aggregate_window(
        window_label="Weekly",
        session_dates=week_dates,
        observations=week_obs,
        baselines=week_base,
        recall_reports=week_rec,
        failures=week_fail,
        freeze_records=week_frz,
        unknown_json=frozenset(k for k in unknown_json if _in_week(k[11:21])),
        unknown_pdf=frozenset(k for k in unknown_pdf if _in_week(k[11:21])),
        unindexed=frozenset(k for k in unindexed if _in_week(k[11:21])),
    )
    cum_sum = _aggregate_window(
        window_label="Cumulative",
        session_dates=all_session_dates,
        observations=all_observations,
        baselines=all_baselines,
        recall_reports=all_recall_reports,
        failures=all_failures,
        freeze_records=all_freeze_records,
        unknown_json=unknown_json, unknown_pdf=unknown_pdf, unindexed=unindexed,
    )
    gov = evaluate_governance_floors(cum_sum)

    # Setup & confidence breakdown for Q2
    setup_counts: dict[str, int] = {s.value: 0 for s in SetupType}
    for o in all_observations:
        if o.outcome.cohort == CohortType.PRE_OPEN_ISSUED and o.setup_type is not None:
            setup_counts[o.setup_type.value] += 1

    top_fail_cat = max(
        cum_sum.failure_counts_by_category.items(),
        key=lambda kv: kv[1],
        default=("none", 0),
    )

    unavailable_inputs = []
    if any(o.setup_type is None or o.confidence is None for o in all_observations):
        unavailable_inputs.append("Setup or confidence unavailable for outcomes without a matching decision.")
    if cum_sum.baseline_scored_count is None:
        unavailable_inputs.append("Verified same-cutoff baseline history is unavailable.")
    elif weekly_sum.baseline_scored_count is None:
        unavailable_inputs.append("Weekly same-cutoff baseline results are unavailable.")
    if cum_sum.excluded_recall_sessions:
        unavailable_inputs.append("Published recall excluded for sessions lacking verified pre-open decisions "
            "or a unique validated mover reference: " + ", ".join(cum_sum.excluded_recall_sessions) + ".")
    elif weekly_sum.top20_gainers_opportunities is None:
        unavailable_inputs.append("Verified independent missed-mover recall history is unavailable.")

    def display(value, unit="%"):
        return f"{value:.2f}{unit}" if value is not None else "N/A"

    def recall_counts(headline, expanded, count):
        if not count:
            return "N/A (0/0, no eligible movers)"
        return f"Headline={headline}/{count}, Expanded={expanded}/{count}"

    questions = [
        WeeklyQuestionAnswer(
            question_id="Q1",
            question_title="Directional & Follow-Through Edge vs Same-Cutoff RVOL20 Baseline",
            answer_summary=(
                f"Weekly PreOpenIssued hit rate {display(weekly_sum.pre_open_hit_rate_pct)} "
                f"({weekly_sum.pre_open_correct_count}/{weekly_sum.pre_open_scored_count}). "
                f"Same-cutoff baseline {display(weekly_sum.baseline_hit_rate_pct)}. "
                f"Cumulative hit rate {display(cum_sum.pre_open_hit_rate_pct)}. "
                f"Edge {display(cum_sum.edge_vs_baseline_hit_rate_pp, ' pp')}. "
                f"H1={display(cum_sum.h1_final_mean_signed_pct)}, H3={display(cum_sum.h3_final_mean_signed_pct)}, "
                f"H5={display(cum_sum.h5_final_mean_signed_pct)}."
                + (" Same-cutoff baseline results are unavailable." if weekly_sum.baseline_scored_count is None else "")
                + (" No scored pre-open decisions." if not weekly_sum.pre_open_scored_count else "")
            ),
        ),
        WeeklyQuestionAnswer(
            question_id="Q2",
            question_title="Setup Type & Confidence Label Calibration",
            answer_summary=(
                f"Cumulative PreOpenIssued mix: Event={setup_counts['Event']}, Momentum={setup_counts['Momentum']}, "
                f"Hybrid={setup_counts['Hybrid']}. Cohorts kept isolated: PreOpen={cum_sum.pre_open_scored_count}, "
                f"FrozenUnissued={cum_sum.frozen_unissued_count}, Late={cum_sum.late_cohort_count}."
            ),
        ),
        WeeklyQuestionAnswer(
            question_id="Q3",
            question_title="Independent Top-20 Gainers & Losers Missed-Mover Recall",
            answer_summary=(
                f"Recorded weekly rows include {weekly_sum.recorded_gainer_rows} gainers and "
                f"{weekly_sum.recorded_loser_rows} losers. "
                + ("Published-list recall N/A. Verified pre-open decisions or validated mover references unavailable."
                   if weekly_sum.top20_gainers_opportunities is None else
                   "Weekly gainers " + recall_counts(weekly_sum.top20_gainers_headline_hits,
                       weekly_sum.top20_gainers_expanded_hits, weekly_sum.top20_gainers_opportunities)
                   + ". Losers " + recall_counts(weekly_sum.top20_losers_headline_hits,
                       weekly_sum.top20_losers_expanded_hits, weekly_sum.top20_losers_opportunities) + ".")
                + (" Cumulative opportunities N/A." if gov.cumulative_top20_opportunities is None else
                   f" Cumulative opportunities {gov.cumulative_top20_opportunities}.")
            ),
        ),
        WeeklyQuestionAnswer(
            question_id="Q4",
            question_title="9-Category Failure Attribution & Known-Warning Weighting Review",
            answer_summary=(
                f"Most frequent recorded category '{top_fail_cat[0]}' ({top_fail_cat[1]} cases). "
                f"Known-warning weighting questions {cum_sum.weighting_questions_count}."
                if top_fail_cat[1] else "Failure attribution N/A. No investigation records support a conclusion."
            ),
        ),
        WeeklyQuestionAnswer(
            question_id="Q5",
            question_title="Operational Hygiene: Freeze Readback, PDF Delivery & Continuity",
            answer_summary=(
                f"Cumulative unfrozen JSON artifacts={cum_sum.unfrozen_artifacts_count}; "
                f"undelivered/unlinked PDFs={cum_sum.undelivered_pdfs_count}."
                + (f" Unverified historical states: JSON={len(unknown_json)}, PDF={len(unknown_pdf)}, "
                   f"unindexed reports={len(unindexed)}." if unknown_json or unknown_pdf or unindexed else "")
            ),
        ),
        WeeklyQuestionAnswer(
            question_id="Q6",
            question_title="Statistical Governance Floors & Human-Approved Rule-Change Gate",
            answer_summary=gov.explanation,
        ),
    ]

    return WeeklyStrategyReviewReport(
        review_run_id=review_run_id,
        review_date_saturday=review_date_saturday,
        week_start_date=week_start_date,
        week_end_date=week_end_date,
        generated_at_ist=datetime.now(IST).isoformat(),
        unavailable_inputs=unavailable_inputs,
        weekly_summary=weekly_sum,
        cumulative_summary=cum_sum,
        governance_floors=gov,
        six_weekly_questions=questions,
    )


class WeeklyReviewLedger:
    """SOP-19: Append-only JSONL ledger for Saturday 08:00 IST Weekly Strategy Reviews."""

    def __init__(self, ledger_path: Path = DEFAULT_WEEKLY_LEDGER_PATH) -> None:
        self.ledger_path = ledger_path
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)

    def append_report(self, report: WeeklyStrategyReviewReport) -> WeeklyStrategyReviewReport:
        with self.ledger_path.open("a", encoding="utf-8") as f:
            f.write(report.model_dump_json() + "\n")
        return report

    def load_all_reports(self) -> list[WeeklyStrategyReviewReport]:
        if not self.ledger_path.exists():
            return []
        out: list[WeeklyStrategyReviewReport] = []
        with self.ledger_path.open("r", encoding="utf-8") as f:
            for line_num, raw in enumerate(f, start=1):
                line = raw.strip()
                if not line:
                    continue
                try:
                    out.append(WeeklyStrategyReviewReport.model_validate_json(line))
                except Exception as exc:
                    raise ValueError(
                        f"SOP-19: Corrupt weekly review at {self.ledger_path}:{line_num}: {exc}"
                    ) from exc
        return out
