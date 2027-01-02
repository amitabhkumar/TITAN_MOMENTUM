from __future__ import annotations

from datetime import datetime
from itertools import groupby
from math import isfinite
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
    rvol20: float | None = None
    reported_turnover_paise: int | None = Field(default=None, gt=0, strict=True)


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
    rvol20: float
    reported_turnover_paise: int | None = Field(default=None, gt=0, strict=True)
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
    turnover_tie_holds: dict[str, list[str]] = Field(default_factory=dict)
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
    # Deduplicate cross-listed ISINs, keeping highest RVOL20 (preferring NSE on tie)
    by_isin: dict[str, PreCutoffBaselineCandidate] = {}
    for c in candidates:
        clean_isin = c.isin.strip().upper()
        if not is_ordinary_equity(exchange=c.exchange, series=c.series, isin=clean_isin):
            continue
        if c.rvol20 is None or not isfinite(c.rvol20) or c.rvol20 <= 0 or not isfinite(c.prior_return_pct):
            continue
        if abs(c.prior_return_pct) <= 1e-9:
            continue

        if clean_isin not in by_isin:
            by_isin[clean_isin] = c
        else:
            prev = by_isin[clean_isin]
            assert prev.rvol20 is not None
            if (c.rvol20 > prev.rvol20) or (
                abs(c.rvol20 - prev.rvol20) <= 1e-9 and c.exchange == "NSE" and prev.exchange != "NSE"
            ):
                by_isin[clean_isin] = c

    deduped = list(by_isin.values())

    # Apply the V3 benchmark tie rule only within an exact RVOL20 group.
    # An unresolved group touching a scored slot blocks that side without
    # substituting a lower-ranked candidate. A tie below the budget is immaterial.
    holds: dict[str, list[str]] = {}

    def select(side: str, pool: list[PreCutoffBaselineCandidate]) -> list[PreCutoffBaselineCandidate]:
        chosen: list[PreCutoffBaselineCandidate] = []
        ordered = sorted(pool, key=lambda x: -float(x.rvol20 or 0))
        for _, group in groupby(ordered, key=lambda x: x.rvol20):
            tie = list(group)
            if len(tie) > 1:
                if any(c.reported_turnover_paise is None for c in tie):
                    holds[side] = sorted(c.isin.strip().upper() for c in tie)
                    return []
                tie.sort(key=lambda x: (-(x.reported_turnover_paise or 0), x.isin.strip().upper()))
            chosen.extend(tie[:5-len(chosen)])
            if len(chosen) == 5:
                break
        return chosen

    pos_sorted = select("Positive", [c for c in deduped if c.prior_return_pct > 0])
    neg_sorted = select("Negative", [c for c in deduped if c.prior_return_pct < 0])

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
            prior_return_pct=c.prior_return_pct,
            rvol20=float(c.rvol20),
            reported_turnover_paise=c.reported_turnover_paise,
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
            prior_return_pct=c.prior_return_pct,
            rvol20=float(c.rvol20),
            reported_turnover_paise=c.reported_turnover_paise,
        )
        for idx, c in enumerate(neg_sorted, start=1)
    ]

    return SameCutoffRvol20Baseline(
        baseline_id=f"BASE-RVOL20-{session_date}",
        session_date=session_date,
        cutoff_time_ist=cutoff_time_ist,
        created_at_ist=created_at_ist,
        turnover_tie_holds=holds,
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
    baseline_by_side: dict = Field(default_factory=dict)
    baseline_hit_rate_pct: float | None = None
    baseline_mean_signed_return_pct: float | None = None
    edge_vs_baseline_hit_rate_pp: float | None = None
    edge_vs_baseline_mean_return_pp: float | None = None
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
    # A one-sided or incomplete comparison cannot support a combined edge claim.
    if any(b.turnover_tie_holds for b in baselines or []):
        baselines = None
    for b in baselines or []:
        base_picks.extend(b.top5_positive)
        base_picks.extend(b.top5_negative)

    scored_base = [p for p in base_picks if p.realized_signed_return_pct is not None]
    # Opposite signal directions are distinct comparisons. Unpaired samples
    # cannot establish an edge or be pooled into one measure of performance.
    split = {}
    for side in ("Positive", "Negative"):
        returns = [float(p.realized_signed_return_pct) for p in scored_base if p.side == side]
        split[side] = dict(
            count=len(returns),
            hit_rate_pct=100 * sum(v > 0 for v in returns) / len(returns) if returns else None,
            mean_signed_return_pct=sum(returns) / len(returns) if returns else None,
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
        baseline_scored_count=len(scored_base) if baselines is not None else None,
        baseline_by_side=split if baselines is not None else {},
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

    # Missing publication is not a zero-hit forecast. Do not pool a
    # diagnostic mover inventory, or a repeated daily report, as performance.
    if all_recall_reports is not None and (
        any(not r.recall_available or any(m.headline_hits is None or m.expanded_hits is None
            for m in (r.top20_gainers_recall, r.top20_losers_recall)) for r in all_recall_reports)
        or len({r.session_date for r in all_recall_reports}) != len(all_recall_reports)
    ):
        all_recall_reports = None
    week_dates = [d for d in all_session_dates if _in_week(d)]
    week_obs = [o for o in all_observations if _in_week(o.outcome.signal_date)]
    week_base = [b for b in all_baselines if _in_week(b.session_date)] if all_baselines is not None else None
    week_rec = [r for r in all_recall_reports if _in_week(r.session_date)] if all_recall_reports is not None else None
    if all_baselines and not week_base:
        week_base = None  # A cumulative-only historical input cannot fill this week's gap.
    if all_recall_reports and not week_rec:
        week_rec = None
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
    unknown_setup = unknown_confidence = 0
    for o in all_observations:
        if o.outcome.cohort == CohortType.PRE_OPEN_ISSUED:
            if o.setup_type is None:
                unknown_setup += 1
            else:
                setup_counts[o.setup_type.value] += 1
            unknown_confidence += int(o.confidence is None)

    top_fail_cat = max(
        cum_sum.failure_counts_by_category.items(),
        key=lambda kv: kv[1],
        default=("none", 0),
    )

    unavailable_inputs = []
    if unknown_setup or unknown_confidence:
        unavailable_inputs.append(f"Original setup unavailable for {unknown_setup} issued records, "
                                  f"confidence unavailable for {unknown_confidence}. No imputation.")
    if all_baselines is None:
        unavailable_inputs.append("Verified same-cutoff baseline history is unavailable.")
    if all_recall_reports is None:
        unavailable_inputs.append("Verified independent missed-mover recall history is unavailable.")

    def side_summary(side):
        group = weekly_sum.baseline_by_side.get(side)
        if not group or not group["count"]:
            return f"{side} N/A"
        return (f"{side} {group['count']} observations, {group['hit_rate_pct']:.1f}% directional hits, "
                f"{group['mean_signed_return_pct']:+.2f}% mean signed repricing")

    questions = [
        WeeklyQuestionAnswer(
            question_id="Q1",
            question_title="Directional & Follow-Through Edge vs Same-Cutoff RVOL20 Baseline",
            answer_summary=(
                f"Weekly PreOpenIssued hit rate: {weekly_sum.pre_open_hit_rate_pct if weekly_sum.pre_open_hit_rate_pct is not None else 'N/A'}% "
                f"({weekly_sum.pre_open_correct_count}/{weekly_sum.pre_open_scored_count}). "
                f"RVOL20 baseline. {side_summary('Positive')}. {side_summary('Negative')}. "
                f"Cumulative PreOpenIssued hit rate: {cum_sum.pre_open_hit_rate_pct if cum_sum.pre_open_hit_rate_pct is not None else 'N/A'}% "
                f"(No pooled edge claim. "
                f"H1={cum_sum.h1_final_mean_signed_pct}, H3={cum_sum.h3_final_mean_signed_pct}, H5={cum_sum.h5_final_mean_signed_pct})."
                + (" Same-cutoff baseline history is unavailable." if week_base is None else "")
            ),
        ),
        WeeklyQuestionAnswer(
            question_id="Q2",
            question_title="Setup Type & Confidence Label Calibration",
            answer_summary=(
                f"Cumulative PreOpenIssued mix: Event={setup_counts['Event']}, Momentum={setup_counts['Momentum']}, "
                f"Hybrid={setup_counts['Hybrid']}, unknown setup={unknown_setup}, "
                f"unknown confidence={unknown_confidence}. Cohorts kept isolated: PreOpen={cum_sum.pre_open_scored_count}, "
                f"FrozenUnissued={cum_sum.frozen_unissued_count}, Late={cum_sum.late_cohort_count}."
            ),
        ),
        WeeklyQuestionAnswer(
            question_id="Q3",
            question_title="Independent Top-20 Gainers & Losers Missed-Mover Recall",
            answer_summary=(
                f"Weekly Top-20 Gainers Headline={weekly_sum.top20_gainers_headline_hits}/{weekly_sum.top20_gainers_opportunities} "
                f"(Expanded={weekly_sum.top20_gainers_expanded_hits}/{weekly_sum.top20_gainers_opportunities}); "
                f"Losers Headline={weekly_sum.top20_losers_headline_hits}/{weekly_sum.top20_losers_opportunities} "
                f"(Expanded={weekly_sum.top20_losers_expanded_hits}/{weekly_sum.top20_losers_opportunities}). "
                f"Cumulative Top-20 opps={gov.cumulative_top20_opportunities}."
                if week_rec is not None else "Verified independent missed-mover recall history is unavailable."
            ),
        ),
        WeeklyQuestionAnswer(
            question_id="Q4",
            question_title="9-Category Failure Attribution & Known-Warning Weighting Review",
            answer_summary=(
                f"Cumulative top failure driver: '{top_fail_cat[0]}' ({top_fail_cat[1]} cases). "
                f"Known-warning directional losses flagged as weighting questions (not oversights): "
                f"{cum_sum.weighting_questions_count}."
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
