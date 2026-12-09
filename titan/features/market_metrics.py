from __future__ import annotations

from math import fsum, isfinite
from typing import Literal
from pydantic import BaseModel, Field

from titan.schemas.sop_v3_models import Direction


class DailyOhlcvBar(BaseModel):
    """Single session OHLCV + delivery record for one exchange listing."""

    session_date: str
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None
    volume: int | None = None
    deliverable_qty: int | None = None
    is_special_session: bool = False
    is_suspended: bool = False
    is_missing: bool = False
    corporate_action_adj_factor: float = Field(default=1.0, gt=0.0)


class OhlcvValidationResult(BaseModel):
    """Reference A: Strict OHLCV sanity check with non-destructive metric quarantine."""

    session_date: str
    is_valid: bool
    is_quarantined: bool
    quarantine_reasons: list[str] = Field(default_factory=list)


def validate_ohlcv_bar(bar: DailyOhlcvBar) -> OhlcvValidationResult:
    """
    Reference A: Validate OHLCV bounds and delivery consistency.
    Suspended or missing bars are never treated as zero-volume trading days.
    Invalid metrics are quarantined without erasing independent company/event evidence.
    """
    reasons: list[str] = []

    if bar.is_missing:
        reasons.append("Missing bar (never treated as zero-volume trading day)")
    if bar.is_suspended:
        reasons.append("Suspended/halted session (never treated as zero-volume trading day)")

    if reasons:
        return OhlcvValidationResult(
            session_date=bar.session_date,
            is_valid=False,
            is_quarantined=True,
            quarantine_reasons=reasons,
        )

    if any(p is None for p in (bar.open, bar.high, bar.low, bar.close)):
        reasons.append("One or more OHLC fields are null")
    else:
        assert bar.open is not None and bar.high is not None and bar.low is not None and bar.close is not None
        if not all(isfinite(p) for p in (bar.open, bar.high, bar.low, bar.close)):
            reasons.append("All OHLC prices must be finite")
        elif bar.open <= 0 or bar.high <= 0 or bar.low <= 0 or bar.close <= 0:
            reasons.append("All OHLC prices must be strictly positive (> 0)")
        if bar.low > min(bar.open, bar.close):
            reasons.append(f"Low ({bar.low}) > min(Open={bar.open}, Close={bar.close})")
        if max(bar.open, bar.close) > bar.high:
            reasons.append(f"max(Open={bar.open}, Close={bar.close}) > High ({bar.high})")

    if bar.volume is None or bar.volume < 0:
        reasons.append("Volume must be non-negative (>= 0)")
    elif bar.deliverable_qty is not None:
        if bar.deliverable_qty < 0:
            reasons.append("Deliverable quantity cannot be negative")
        elif bar.deliverable_qty > bar.volume:
            reasons.append(
                f"Deliverable quantity ({bar.deliverable_qty}) > total volume ({bar.volume})"
            )

    is_valid = len(reasons) == 0
    return OhlcvValidationResult(
        session_date=bar.session_date,
        is_valid=is_valid,
        is_quarantined=not is_valid,
        quarantine_reasons=reasons,
    )


def _adjusted_bar(bar: DailyOhlcvBar) -> DailyOhlcvBar:
    """Apply consistent corporate-action adjustment factor across OHLC and volume."""
    f = bar.corporate_action_adj_factor
    if f == 1.0:
        return bar
    return bar.model_copy(
        update={
            "open": (bar.open * f) if bar.open is not None else None,
            "high": (bar.high * f) if bar.high is not None else None,
            "low": (bar.low * f) if bar.low is not None else None,
            "close": (bar.close * f) if bar.close is not None else None,
            "volume": int(round(bar.volume / f)) if bar.volume is not None else None,
            "deliverable_qty": (
                int(round(bar.deliverable_qty / f)) if bar.deliverable_qty is not None else None
            ),
            "corporate_action_adj_factor": 1.0,
        }
    )


class SignalDayMetrics(BaseModel):
    """Reference A & SOP-08 computed technical and volume/delivery diagnostics."""

    session_date: str
    validation: OhlcvValidationResult
    prior_normal_sessions_count: int
    daily_return_cc_pct: float | None = None
    prior_session_rise_pct: float | None = None
    triggers_extension_review: bool = False
    raw_gap_pct: float | None = None
    open_to_close_pct: float | None = None
    rvol20: float | None = None
    rvol20_status: str = "Unavailable"
    delivery_pct: float | None = None
    delivery_vs_20d_mean_ratio: float | None = None
    breakout_20d: bool | None = None
    breakout_50d: bool | None = None
    breakdown_20d: bool | None = None
    breakdown_50d: bool | None = None
    prior_high_20d: float | None = None
    prior_low_20d: float | None = None
    prior_high_50d: float | None = None
    prior_low_50d: float | None = None
    prior_max_volume_20d: int | None = None
    volume_20d_high: bool | None = None
    breakout_52w: bool | None = None
    ma20_incl_signal: float | None = None
    ma50_incl_signal: float | None = None
    previous_ma50: float | None = None
    ma50_cross: Literal["up", "down", "none"] | None = None
    close_location: float | None = None
    high_to_close_giveback_pct: float | None = None
    reported_traded_value_proxy: float | None = None
    traded_value_label: Literal["C_x_V_PROXY"] = "C_x_V_PROXY"


def compute_signal_day_metrics(
    signal_bar: DailyOhlcvBar,
    prior_bars_chronological: list[DailyOhlcvBar],
) -> SignalDayMetrics:
    """
    Reference A: Compute all signal-day metrics from validated, corporate-action-adjusted
    normal comparable sessions.
    - RVOL20 & 20D deliverable mean exclude signal day (<20 sessions -> Unavailable).
    - 20D / 50D / 52W (252D) breakouts exclude signal day highs.
    - MA20 / MA50 include signal day close.
    """
    val = validate_ohlcv_bar(signal_bar)
    if not val.is_valid:
        return SignalDayMetrics(
            session_date=signal_bar.session_date,
            validation=val,
            prior_normal_sessions_count=0,
            rvol20_status="Quarantined: invalid signal-day OHLCV",
        )

    adj_sig = _adjusted_bar(signal_bar)
    assert adj_sig.open is not None and adj_sig.high is not None
    assert adj_sig.low is not None and adj_sig.close is not None and adj_sig.volume is not None

    # Filter prior history strictly to valid, normal (non-special, non-suspended) sessions
    normal_prior: list[DailyOhlcvBar] = []
    for b in prior_bars_chronological:
        if b.is_special_session or b.is_suspended or b.is_missing:
            continue
        if validate_ohlcv_bar(b).is_valid:
            normal_prior.append(_adjusted_bar(b))

    n_prior = len(normal_prior)

    # Prior close-to-close metrics
    daily_ret_cc: float | None = None
    prior_rise_pct: float | None = None
    raw_gap_pct: float | None = None

    if n_prior >= 1:
        prev_close = normal_prior[-1].close
        assert prev_close is not None and prev_close > 0
        daily_ret_cc = ((adj_sig.close - prev_close) / prev_close) * 100.0
        raw_gap_pct = ((adj_sig.open - prev_close) / prev_close) * 100.0

    if n_prior >= 2:
        c_t1 = normal_prior[-1].close
        c_t2 = normal_prior[-2].close
        assert c_t1 is not None and c_t2 is not None and c_t2 > 0
        prior_rise_pct = ((c_t1 - c_t2) / c_t2) * 100.0

    triggers_ext = prior_rise_pct is not None and prior_rise_pct >= 5.0
    oc_pct = ((adj_sig.close - adj_sig.open) / adj_sig.open) * 100.0

    # RVOL20: strictly 20 prior normal sessions excluding signal day
    rvol20: float | None = None
    if n_prior < 20:
        rvol20_status = f"Unavailable ({n_prior}/20 prior normal sessions)"
    else:
        vols_20 = [b.volume for b in normal_prior[-20:] if b.volume is not None]
        mean_vol_20 = sum(vols_20) / 20.0
        if mean_vol_20 <= 0:
            rvol20_status = "Unavailable (zero 20D mean volume)"
        else:
            rvol20 = adj_sig.volume / mean_vol_20
            rvol20_status = "Available"

    # Delivery % & 20-session mean deliverable quantity
    delivery_pct: float | None = None
    delivery_ratio_20d: float | None = None
    if adj_sig.deliverable_qty is not None and adj_sig.volume > 0:
        delivery_pct = (adj_sig.deliverable_qty / adj_sig.volume) * 100.0
        if n_prior >= 20:
            deliv_20 = [b.deliverable_qty for b in normal_prior[-20:] if b.deliverable_qty is not None]
            if len(deliv_20) == 20:
                mean_deliv_20 = sum(deliv_20) / 20.0
                if mean_deliv_20 > 0:
                    delivery_ratio_20d = adj_sig.deliverable_qty / mean_deliv_20

    # Breakouts (20D, 50D, 52W=252D) strictly excluding signal day
    def prior_range(days: int) -> tuple[float | None, float | None]:
        if n_prior < days:
            return None, None
        bars = normal_prior[-days:]
        return max(b.high for b in bars if b.high is not None), min(b.low for b in bars if b.low is not None)

    high20, low20 = prior_range(20)
    high50, low50 = prior_range(50)
    max_volume20 = max(vols_20) if n_prior >= 20 else None
    breakout_52w = (
        adj_sig.close > max(b.high for b in normal_prior[-252:] if b.high is not None)
        if n_prior >= 252
        else None
    )

    # Moving averages MA20 / MA50 strictly including signal day close
    all_normal = normal_prior + [adj_sig]
    ma20 = (
        sum(b.close for b in all_normal[-20:] if b.close is not None) / 20.0
        if len(all_normal) >= 20
        else None
    )
    ma50 = (
        fsum(b.close for b in all_normal[-50:] if b.close is not None) / 50.0
        if len(all_normal) >= 50
        else None
    )
    previous_ma50 = None
    ma50_cross = None
    if n_prior >= 50 and ma50 is not None:
        previous_ma50 = fsum(b.close for b in normal_prior[-50:] if b.close is not None) / 50.0
        prev = normal_prior[-1].close
        assert prev is not None
        if prev <= previous_ma50 and adj_sig.close > ma50:
            ma50_cross = "up"
        elif prev >= previous_ma50 and adj_sig.close < ma50:
            ma50_cross = "down"
        else:
            ma50_cross = "none"

    # Close location & high-to-close giveback
    bar_range = adj_sig.high - adj_sig.low
    close_loc = ((adj_sig.close - adj_sig.low) / bar_range) if bar_range > 0 else None
    giveback_pct = ((adj_sig.high - adj_sig.close) / adj_sig.high) * 100.0
    traded_val_proxy = adj_sig.close * float(adj_sig.volume)

    return SignalDayMetrics(
        session_date=adj_sig.session_date,
        validation=val,
        prior_normal_sessions_count=n_prior,
        daily_return_cc_pct=daily_ret_cc,
        prior_session_rise_pct=prior_rise_pct,
        triggers_extension_review=triggers_ext,
        raw_gap_pct=raw_gap_pct,
        open_to_close_pct=oc_pct,
        rvol20=rvol20,
        rvol20_status=rvol20_status,
        delivery_pct=delivery_pct,
        delivery_vs_20d_mean_ratio=delivery_ratio_20d,
        breakout_20d=adj_sig.close > high20 if high20 is not None else None,
        breakout_50d=adj_sig.close > high50 if high50 is not None else None,
        breakdown_20d=adj_sig.close < low20 if low20 is not None else None,
        breakdown_50d=adj_sig.close < low50 if low50 is not None else None,
        prior_high_20d=high20,
        prior_low_20d=low20,
        prior_high_50d=high50,
        prior_low_50d=low50,
        prior_max_volume_20d=max_volume20,
        volume_20d_high=adj_sig.volume > max_volume20 if max_volume20 is not None else None,
        breakout_52w=breakout_52w,
        ma20_incl_signal=ma20,
        ma50_incl_signal=ma50,
        previous_ma50=previous_ma50,
        ma50_cross=ma50_cross,
        close_location=close_loc,
        high_to_close_giveback_pct=giveback_pct,
        reported_traded_value_proxy=traded_val_proxy,
    )


def compute_signed_return_pct(raw_return_pct: float, direction: Direction) -> float | None:
    """
    SOP-16 / Reference A: Apply directional sign (+1 Bullish, -1 Bearish).
    Uncertain directions return None (evaluated on magnitude-only review).
    """
    if direction == Direction.BULLISH:
        return raw_return_pct
    if direction == Direction.BEARISH:
        return -raw_return_pct
    return None


def compute_late_call_return_pct(
    close_price: float,
    anchor_price_q: float,
    direction: Direction,
) -> tuple[float, float | None]:
    """
    Reference A: Late-call return anchored strictly to first verified price Q at/after issuance.
    Returns (raw_return_from_q_pct, signed_return_from_q_pct).
    """
    if anchor_price_q <= 0 or close_price <= 0:
        raise ValueError("Reference A: close_price and anchor_price_q must be strictly positive (> 0).")
    raw_ret = ((close_price - anchor_price_q) / anchor_price_q) * 100.0
    return raw_ret, compute_signed_return_pct(raw_ret, direction)


def compute_excursions_pct(
    high_price: float,
    low_price: float,
    reference_price: float,
    direction: Direction,
) -> tuple[float | None, float | None]:
    """
    Reference A: Favourable and adverse excursions (%) relative to reference_price (C_{t-1}, O_t, or Q).
    Returns (favourable_excursion_pct, adverse_excursion_pct).
    """
    if reference_price <= 0:
        raise ValueError("Reference A: reference_price must be strictly positive (> 0).")
    up_move = max(0.0, ((high_price - reference_price) / reference_price) * 100.0)
    down_move = max(0.0, ((reference_price - low_price) / reference_price) * 100.0)

    if direction == Direction.BULLISH:
        return up_move, down_move
    if direction == Direction.BEARISH:
        return down_move, up_move
    return None, None


def compute_benchmark_excess_pp(stock_return_pct: float, benchmark_return_pct: float) -> float:
    """Reference A: Excess return over benchmark in percentage points (pp)."""
    return stock_return_pct - benchmark_return_pct
