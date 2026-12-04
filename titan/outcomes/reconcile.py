from __future__ import annotations

from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo
from pydantic import BaseModel, Field, model_validator

from titan.features.market_metrics import (
    DailyOhlcvBar,
    compute_benchmark_excess_pp,
    compute_excursions_pct,
    compute_late_call_return_pct,
    compute_signed_return_pct,
    validate_ohlcv_bar,
)
from titan.schemas.sop_v3_models import (
    AssessedDecision,
    CohortType,
    Direction,
    PriceQuality,
)

IST = ZoneInfo("Asia/Kolkata")
DEFAULT_OUTCOME_LEDGER_PATH = Path("data_local/ledger/outcomes.jsonl")


class DirectionalVerdict(str, Enum):
    CORRECT = "Correct"
    FLAT = "Flat"
    INCORRECT = "Incorrect"
    MAGNITUDE_ONLY_REVIEW = "MagnitudeOnlyReview"
    PENDING_PRICE = "PendingPrice"


class HorizonStatus(str, Enum):
    FINAL = "Final"
    PROVISIONAL = "Provisional"
    PENDING = "Pending"


class DailyRepricingMetrics(BaseModel):
    """SOP-16 Metric 1: Daily repricing return, signed verdict, and >=3% diagnostic."""

    price_quality: PriceQuality
    reference_price: float | None = None
    close_price: float | None = None
    raw_return_pct: float | None = None
    signed_return_pct: float | None = None
    directional_verdict: DirectionalVerdict
    abs_move_ge_3pct: bool | None = None
    signed_move_ge_3pct: bool | None = None


class PostOpenMetrics(BaseModel):
    """SOP-16 Metric 2: Gap, Open-to-Close, benchmark excess (pp), and excursions."""

    raw_gap_pct: float | None = None
    signed_gap_pct: float | None = None
    open_to_close_raw_pct: float | None = None
    open_to_close_signed_pct: float | None = None
    benchmark_return_pct: float | None = None
    benchmark_excess_pp: float | None = None
    favourable_excursion_pct: float | None = None
    adverse_excursion_pct: float | None = None


class ActualTradeMetrics(BaseModel):
    """
    SOP-16 Metric 3: Actual trade evaluation.
    Requires explicit entry/exit/sizing/costs/taxes/slippage/borrow/fills.
    Daily OHLC never proves a fill.
    """

    trade_executed: bool = False
    ohlc_proves_fill: Literal[False] = False
    verified_fill_proof: bool = False
    entry_price: float | None = None
    exit_price: float | None = None
    position_sizing: str = ""
    brokerage_and_costs: float | None = None
    taxes_amount: float | None = None
    slippage_pct: float | None = None
    borrow_verified: bool | None = None
    net_trade_return_pct: float | None = None
    notes: str = "No verified execution fill recorded (OHLC never proves a fill)."

    @model_validator(mode="after")
    def validate_actual_trade_requirements(self) -> "ActualTradeMetrics":
        if self.trade_executed:
            if not self.verified_fill_proof:
                raise ValueError(
                    "SOP-16: trade_executed=True requires verified_fill_proof=True (daily OHLC never proves a fill)."
                )
            if (
                self.entry_price is None
                or self.entry_price <= 0
                or self.exit_price is None
                or self.exit_price <= 0
                or not self.position_sizing.strip()
                or self.brokerage_and_costs is None
                or self.taxes_amount is None
                or self.slippage_pct is None
                or self.borrow_verified is None
            ):
                raise ValueError(
                    "SOP-16: Executed trade requires explicit entry, exit, sizing, costs, taxes, slippage, and borrow status."
                )
        return self


class HorizonOutcome(BaseModel):
    """SOP-16 Metric 4: Single follow-through horizon (H1, H2, H3, or H5)."""

    horizon_label: Literal["H1", "H2", "H3", "H5"]
    sessions_required: int
    status: HorizonStatus
    target_session_date: str | None = None
    raw_return_pct: float | None = None
    signed_return_pct: float | None = None
    pending_reason: str = ""


class OutcomeRecord(BaseModel):
    """SOP-16: Complete outcome reconciliation record for one Decision+Event card."""

    outcome_id: str
    revision: int = Field(default=1, ge=1)
    supersedes_outcome_id: str | None = None
    correction_reason: str = ""
    recorded_at_ist: str
    run_id: str
    signal_date: str
    decision_id: str
    event_id: str
    ticker: str
    exchange: Literal["NSE", "BSE"]
    isin: str
    cohort: CohortType
    direction: Direction
    no_trade_target: bool = True
    daily_repricing: DailyRepricingMetrics
    post_open: PostOpenMetrics
    actual_trade: ActualTradeMetrics = Field(default_factory=ActualTradeMetrics)
    follow_through: dict[Literal["H1", "H2", "H3", "H5"], HorizonOutcome]

    @model_validator(mode="after")
    def validate_revision_audit(self) -> "OutcomeRecord":
        if self.revision > 1:
            if not self.supersedes_outcome_id or not self.supersedes_outcome_id.strip():
                raise ValueError("SOP-16: Revision > 1 requires supersedes_outcome_id.")
            if not self.correction_reason.strip():
                raise ValueError("SOP-16: Append-only correction requires explicit correction_reason.")
        return self


def evaluate_daily_repricing(
    *,
    direction: Direction,
    cohort: CohortType,
    price_quality: PriceQuality,
    prev_close: float | None,
    signal_day_close: float | None,
    anchor_price_q: float | None = None,
) -> DailyRepricingMetrics:
    """
    SOP-16 & Reference A: Compute daily repricing and directional verdict.
    - Late cohort anchors strictly to first verified price Q at/after issuance.
    - Signed > 0 -> Correct; == 0 -> Flat; < 0 -> Incorrect.
    - Uncertain direction -> MagnitudeOnlyReview.
    """
    if price_quality == PriceQuality.MISSING or signal_day_close is None or signal_day_close <= 0:
        return DailyRepricingMetrics(
            price_quality=PriceQuality.MISSING,
            directional_verdict=DirectionalVerdict.PENDING_PRICE,
        )

    if cohort == CohortType.LATE:
        if anchor_price_q is None or anchor_price_q <= 0:
            raise ValueError("SOP-16: Late cohort requires anchor_price_q > 0.")
        raw_ret, signed_ret = compute_late_call_return_pct(
            close_price=signal_day_close,
            anchor_price_q=anchor_price_q,
            direction=direction,
        )
        ref_price = anchor_price_q
    else:
        if prev_close is None or prev_close <= 0:
            return DailyRepricingMetrics(
                price_quality=PriceQuality.MISSING,
                close_price=signal_day_close,
                directional_verdict=DirectionalVerdict.PENDING_PRICE,
            )
        raw_ret = ((signal_day_close - prev_close) / prev_close) * 100.0
        signed_ret = compute_signed_return_pct(raw_ret, direction)
        ref_price = prev_close

    abs_ge_3 = abs(raw_ret) >= 3.0

    if direction == Direction.UNCERTAIN or signed_ret is None:
        return DailyRepricingMetrics(
            price_quality=price_quality,
            reference_price=ref_price,
            close_price=signal_day_close,
            raw_return_pct=raw_ret,
            signed_return_pct=None,
            directional_verdict=DirectionalVerdict.MAGNITUDE_ONLY_REVIEW,
            abs_move_ge_3pct=abs_ge_3,
            signed_move_ge_3pct=None,
        )

    if abs(signed_ret) <= 1e-9:
        verdict = DirectionalVerdict.FLAT
    elif signed_ret > 0:
        verdict = DirectionalVerdict.CORRECT
    else:
        verdict = DirectionalVerdict.INCORRECT

    return DailyRepricingMetrics(
        price_quality=price_quality,
        reference_price=ref_price,
        close_price=signal_day_close,
        raw_return_pct=raw_ret,
        signed_return_pct=signed_ret,
        directional_verdict=verdict,
        abs_move_ge_3pct=abs_ge_3,
        signed_move_ge_3pct=(signed_ret >= 3.0),
    )


def evaluate_post_open_metrics(
    *,
    direction: Direction,
    cohort: CohortType,
    prev_close: float | None,
    signal_bar: DailyOhlcvBar | None,
    price_quality: PriceQuality,
    benchmark_return_pct: float | None = None,
    anchor_price_q: float | None = None,
) -> PostOpenMetrics:
    """SOP-16 & Reference A: Compute gap, O-C, benchmark excess (pp), and excursions."""
    if (
        price_quality == PriceQuality.MISSING
        or signal_bar is None
        or not validate_ohlcv_bar(signal_bar).is_valid
    ):
        return PostOpenMetrics(benchmark_return_pct=benchmark_return_pct)

    assert signal_bar.open is not None and signal_bar.high is not None
    assert signal_bar.low is not None and signal_bar.close is not None

    raw_gap: float | None = None
    signed_gap: float | None = None
    if prev_close is not None and prev_close > 0:
        raw_gap = ((signal_bar.open - prev_close) / prev_close) * 100.0
        signed_gap = compute_signed_return_pct(raw_gap, direction)

    oc_raw = ((signal_bar.close - signal_bar.open) / signal_bar.open) * 100.0
    oc_signed = compute_signed_return_pct(oc_raw, direction)

    ref_for_excursion = anchor_price_q if cohort == CohortType.LATE else prev_close
    fav_exc: float | None = None
    adv_exc: float | None = None
    if ref_for_excursion is not None and ref_for_excursion > 0:
        fav_exc, adv_exc = compute_excursions_pct(
            high_price=signal_bar.high,
            low_price=signal_bar.low,
            reference_price=ref_for_excursion,
            direction=direction,
        )

    excess_pp: float | None = None
    if benchmark_return_pct is not None:
        if cohort == CohortType.LATE and anchor_price_q and anchor_price_q > 0:
            stock_ret = ((signal_bar.close - anchor_price_q) / anchor_price_q) * 100.0
            excess_pp = compute_benchmark_excess_pp(stock_ret, benchmark_return_pct)
        elif prev_close is not None and prev_close > 0:
            stock_ret = ((signal_bar.close - prev_close) / prev_close) * 100.0
            excess_pp = compute_benchmark_excess_pp(stock_ret, benchmark_return_pct)

    return PostOpenMetrics(
        raw_gap_pct=raw_gap,
        signed_gap_pct=signed_gap,
        open_to_close_raw_pct=oc_raw,
        open_to_close_signed_pct=oc_signed,
        benchmark_return_pct=benchmark_return_pct,
        benchmark_excess_pp=excess_pp,
        favourable_excursion_pct=fav_exc,
        adverse_excursion_pct=adv_exc,
    )


def evaluate_follow_through_horizons(
    *,
    direction: Direction,
    base_price: float | None,
    subsequent_bars: list[DailyOhlcvBar],
    subsequent_qualities: list[PriceQuality] | None = None,
    unadjusted_corporate_action_detected: bool = False,
) -> dict[Literal["H1", "H2", "H3", "H5"], HorizonOutcome]:
    """
    SOP-16: Evaluate H1, H2, H3, and H5 follow-through over eligible sessions.
    Immature horizons, missing/halted bars, or unadjusted corporate actions stay Pending.
    """
    horizon_specs: tuple[tuple[Literal["H1", "H2", "H3", "H5"], int], ...] = (
        ("H1", 1),
        ("H2", 2),
        ("H3", 3),
        ("H5", 5),
    )

    if base_price is None or base_price <= 0:
        return {
            label: HorizonOutcome(
                horizon_label=label,
                sessions_required=k,
                status=HorizonStatus.PENDING,
                pending_reason="Base reference price unavailable.",
            )
            for label, k in horizon_specs
        }

    if unadjusted_corporate_action_detected:
        return {
            label: HorizonOutcome(
                horizon_label=label,
                sessions_required=k,
                status=HorizonStatus.PENDING,
                pending_reason="Unadjusted corporate action detected; awaiting consistent adjustment.",
            )
            for label, k in horizon_specs
        }

    qualities = subsequent_qualities or [PriceQuality.FINAL] * len(subsequent_bars)
    eligible_bars: list[tuple[DailyOhlcvBar, PriceQuality]] = []
    blocked_reason: str | None = None

    for bar, qual in zip(subsequent_bars, qualities):
        if bar.is_special_session:
            continue
        if bar.is_missing or qual == PriceQuality.MISSING:
            blocked_reason = f"Missing price data on {bar.session_date}"
            break
        if bar.is_suspended:
            blocked_reason = f"Suspended/halted session on {bar.session_date}"
            break
        if not validate_ohlcv_bar(bar).is_valid:
            blocked_reason = f"Quarantined OHLCV bar on {bar.session_date}"
            break
        eligible_bars.append((bar, qual))

    results: dict[Literal["H1", "H2", "H3", "H5"], HorizonOutcome] = {}
    for label, k in horizon_specs:
        if len(eligible_bars) < k:
            reason = (
                blocked_reason
                if blocked_reason
                else f"Immature horizon ({len(eligible_bars)}/{k} eligible sessions elapsed)"
            )
            results[label] = HorizonOutcome(
                horizon_label=label,
                sessions_required=k,
                status=HorizonStatus.PENDING,
                pending_reason=reason,
            )
        else:
            target_bar, target_qual = eligible_bars[k - 1]
            assert target_bar.close is not None
            raw_ret = ((target_bar.close - base_price) / base_price) * 100.0
            signed_ret = compute_signed_return_pct(raw_ret, direction)
            status = (
                HorizonStatus.PROVISIONAL
                if target_qual == PriceQuality.PROVISIONAL
                else HorizonStatus.FINAL
            )
            results[label] = HorizonOutcome(
                horizon_label=label,
                sessions_required=k,
                status=status,
                target_session_date=target_bar.session_date,
                raw_return_pct=raw_ret,
                signed_return_pct=signed_ret,
            )

    return results


def reconcile_decision_outcome(
    *,
    decision: AssessedDecision,
    run_id: str,
    signal_date: str,
    prev_close: float | None,
    signal_bar: DailyOhlcvBar | None,
    price_quality: PriceQuality,
    benchmark_return_pct: float | None = None,
    subsequent_bars: list[DailyOhlcvBar] | None = None,
    subsequent_qualities: list[PriceQuality] | None = None,
    unadjusted_corporate_action_detected: bool = False,
    actual_trade: ActualTradeMetrics | None = None,
    revision: int = 1,
    supersedes_outcome_id: str | None = None,
    correction_reason: str = "",
) -> OutcomeRecord:
    """SOP-16: Reconcile all 4 metrics for an AssessedDecision while preserving its Cohort."""
    sig_close = signal_bar.close if signal_bar else None

    daily = evaluate_daily_repricing(
        direction=decision.direction,
        cohort=decision.cohort,
        price_quality=price_quality,
        prev_close=prev_close,
        signal_day_close=sig_close,
        anchor_price_q=decision.anchor_price_q,
    )

    post_open = evaluate_post_open_metrics(
        direction=decision.direction,
        cohort=decision.cohort,
        prev_close=prev_close,
        signal_bar=signal_bar,
        price_quality=price_quality,
        benchmark_return_pct=benchmark_return_pct,
        anchor_price_q=decision.anchor_price_q,
    )

    base_for_horizons = (
        decision.anchor_price_q if decision.cohort == CohortType.LATE else prev_close
    )
    horizons = evaluate_follow_through_horizons(
        direction=decision.direction,
        base_price=base_for_horizons,
        subsequent_bars=subsequent_bars or [],
        subsequent_qualities=subsequent_qualities,
        unadjusted_corporate_action_detected=unadjusted_corporate_action_detected,
    )

    trade_obj = actual_trade or ActualTradeMetrics()
    outcome_id = f"OUT-{signal_date}-{decision.decision_id}-{decision.event_id}-R{revision}"

    return OutcomeRecord(
        outcome_id=outcome_id,
        revision=revision,
        supersedes_outcome_id=supersedes_outcome_id,
        correction_reason=correction_reason,
        recorded_at_ist=datetime.now(IST).isoformat(),
        run_id=run_id,
        signal_date=signal_date,
        decision_id=decision.decision_id,
        event_id=decision.event_id,
        ticker=decision.security.ticker,
        exchange=decision.security.exchange,
        isin=decision.security.isin,
        cohort=decision.cohort,
        direction=decision.direction,
        no_trade_target=(not trade_obj.trade_executed),
        daily_repricing=daily,
        post_open=post_open,
        actual_trade=trade_obj,
        follow_through=horizons,
    )


class OutcomeLedger:
    """
    SOP-16: Append-only JSONL outcome ledger.
    Corrections append new revision records; original forecasts are never overwritten.
    """

    def __init__(self, ledger_path: Path = DEFAULT_OUTCOME_LEDGER_PATH) -> None:
        self.ledger_path = ledger_path
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)

    def append_record(self, record: OutcomeRecord) -> OutcomeRecord:
        existing_all = self.load_all_records()
        if any(r.outcome_id == record.outcome_id for r in existing_all):
            raise ValueError(
                f"SOP-16: Duplicate outcome_id '{record.outcome_id}'. Increment revision to append a correction."
            )
        with self.ledger_path.open("a", encoding="utf-8") as f:
            f.write(record.model_dump_json() + "\n")
        return record

    def load_all_records(self) -> list[OutcomeRecord]:
        if not self.ledger_path.exists():
            return []
        records: list[OutcomeRecord] = []
        with self.ledger_path.open("r", encoding="utf-8") as f:
            for line_num, raw in enumerate(f, start=1):
                line = raw.strip()
                if not line:
                    continue
                try:
                    records.append(OutcomeRecord.model_validate_json(line))
                except Exception as exc:
                    raise ValueError(
                        f"SOP-16: Corrupt outcome record at {self.ledger_path}:{line_num}: {exc}"
                    ) from exc
        return records

    def load_latest_by_decision_event(self) -> dict[tuple[str, str, str], OutcomeRecord]:
        """Return latest revision per (signal_date, decision_id, event_id) while preserving full history on disk."""
        latest: dict[tuple[str, str, str], OutcomeRecord] = {}
        for rec in self.load_all_records():
            key = (rec.signal_date, rec.decision_id, rec.event_id)
            if key not in latest or rec.revision >= latest[key].revision:
                latest[key] = rec
        return latest


def summarize_cohort_performance(records: list[OutcomeRecord]) -> dict[CohortType, dict[str, int | float | None]]:
    """
    SOP-16: Compute cohort-isolated daily repricing summary.
    Never mixes PreOpenIssued, FrozenUnissued, and Late cohorts.
    """
    summary: dict[CohortType, dict[str, int | float | None]] = {}
    for cohort in CohortType:
        subset = [r for r in records if r.cohort == cohort]
        scored = [
            r
            for r in subset
            if r.daily_repricing.directional_verdict
            in (DirectionalVerdict.CORRECT, DirectionalVerdict.FLAT, DirectionalVerdict.INCORRECT)
        ]
        correct_cnt = sum(
            1 for r in scored if r.daily_repricing.directional_verdict == DirectionalVerdict.CORRECT
        )
        flat_cnt = sum(
            1 for r in scored if r.daily_repricing.directional_verdict == DirectionalVerdict.FLAT
        )
        incorrect_cnt = sum(
            1 for r in scored if r.daily_repricing.directional_verdict == DirectionalVerdict.INCORRECT
        )
        ge_3_cnt = sum(1 for r in scored if r.daily_repricing.signed_move_ge_3pct is True)
        mag_only_cnt = sum(
            1
            for r in subset
            if r.daily_repricing.directional_verdict == DirectionalVerdict.MAGNITUDE_ONLY_REVIEW
        )

        hit_rate_pct = (correct_cnt / len(scored) * 100.0) if scored else None
        summary[cohort] = {
            "total_records": len(subset),
            "directional_scored": len(scored),
            "correct": correct_cnt,
            "flat": flat_cnt,
            "incorrect": incorrect_cnt,
            "signed_ge_3pct": ge_3_cnt,
            "magnitude_only_uncertain": mag_only_cnt,
            "directional_hit_rate_pct": hit_rate_pct,
        }
    return summary
