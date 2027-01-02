"""Independent, market-wide EOD Momentum discovery under SOP V3.0 Reference A."""
from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import TYPE_CHECKING

from titan.features.market_metrics import compute_signal_day_metrics
from titan.pipeline.momentum_history import read_momentum_history
from titan.pipeline.scan_validation import screen
from titan.schemas.momentum import MomentumEvidence, MomentumObservation, MomentumScan
from titan.schemas.sop_v3_models import PendingItem, SecurityIdentifier

if TYPE_CHECKING:
    from titan.pipeline.momentum_history import MomentumListing
    from titan.pipeline.staged_loader import StagedSessionData

_METRICS = {
    "rvol20": "rvol20", "ma50": "ma50", "range20": "prior_high_20d", "range50": "prior_high_50d",
    "ma50_cross": "ma50_cross", "volume20_high": "volume_20d_high", "delivery_pct": "delivery_pct",
    "delivery_vs_20d_mean_ratio": "delivery_vs_20d_mean_ratio",
}
_TRIGGERS = ("breakout_20d", "breakdown_20d", "breakout_50d", "breakdown_50d", "volume_20d_high")


def _listing_evidence(listing: MomentumListing) -> MomentumEvidence | None:
    bar = listing.signal
    metrics = compute_signal_day_metrics(bar, listing.prior)
    if not metrics.validation.is_valid or bar.is_special_session:
        return None
    security = listing.security
    assert bar.close is not None and bar.volume is not None
    # Only fields used for this discovery route are copied from the common estimator.
    quantities = metrics.model_dump(include={
        "rvol20", "rvol20_status", "prior_max_volume_20d", "volume_20d_high", "delivery_pct",
        "delivery_vs_20d_mean_ratio", "prior_high_20d", "prior_low_20d", "prior_high_50d",
        "prior_low_50d", "breakout_20d", "breakdown_20d", "breakout_50d", "breakdown_50d",
        "previous_ma50", "ma50_cross",
    })
    if not listing.adjustment_verified and metrics.rvol20 is not None:
        quantities["rvol20_status"] = "Provisional (corporate-action basis unverified)"
    return MomentumEvidence(
        issuer_name=security.issuer_name, exchange=security.exchange, ticker=security.ticker,
        series=security.series, isin=security.isin, signal_session=bar.session_date,
        prior_sessions=metrics.prior_normal_sessions_count,
        history_start=listing.prior[0].session_date if listing.prior else None,
        history_end=listing.prior[-1].session_date if listing.prior else None,
        adjustment_verified=listing.adjustment_verified, close=bar.close * bar.corporate_action_adj_factor,
        previous_close=listing.prev_close,
        volume=round(bar.volume / bar.corporate_action_adj_factor), ma50=metrics.ma50_incl_signal, **quantities,
    )


def _pending(observation: MomentumObservation, security: SecurityIdentifier, observed_at: datetime) -> PendingItem:
    row = observation.evidence
    signal_id = observation.signal_id
    flags = ", ".join(observation.triggers)
    participation = f"RVOL20 {row.rvol20:.2f}x" if row.rvol20 is not None else row.rvol20_status
    return PendingItem(
        pending_id=f"PEND-{signal_id}", decision_id=f"DEC-{signal_id}", event_id=signal_id,
        lineage_id=signal_id, source_record_id=signal_id, security=security,
        event_summary=(f"{row.exchange} {row.ticker} {row.series} on {row.signal_session}: {flags}. "
                       f"Close {row.close:g}; volume {row.volume}; {participation}. Observed {observed_at.isoformat()}."),
        public_time="N/A (technical signal)", source=f"{row.exchange} official EOD BhavCopy",
        exact_unanswered_question=(
            "Does participation and strength relative to the sector and peers support continuation, "
            "or is the move explained by a one-off flow, extension or reversal?"
        ),
        why_it_matters="The dated market observation establishes a change in activity or structure; its persistence requires assessment.",
        next_checkpoint="Next qualitative Momentum review against dated peer and sector evidence",
    )


def scan_momentum(
    staged: StagedSessionData, *, cutoff: datetime, observed_at: datetime | None = None,
) -> tuple[MomentumScan, list[PendingItem]]:
    observed_at = observed_at or datetime.now(timezone.utc)
    if observed_at.utcoffset() is None or cutoff.utcoffset() is None:
        raise ValueError("Momentum observation and cutoff require timezone-aware datetimes")
    history = read_momentum_history(staged, cutoff=cutoff)
    verified = dict.fromkeys(_METRICS, 0)
    provisional = dict.fromkeys(_METRICS, 0)
    listings = []
    observations = []
    pending = []
    from titan.pipeline.etf_audit import partition
    excluded, receipt = partition(staged, history, cutoff)
    checked, validation = screen(history, _listing_evidence, excluded_etfs=excluded)
    validation["etf_reconciliation"] = receipt
    for listing, row in checked:
        listings.append(row)
        counts = verified if row.adjustment_verified else provisional
        for name, field in _METRICS.items():
            if getattr(row, field) is not None:
                counts[name] += 1
        if not row.adjustment_verified:
            continue

        triggers = [flag for flag in _TRIGGERS if getattr(row, flag)]
        if row.ma50_cross in ("up", "down"):
            triggers.append(f"ma50_cross_{row.ma50_cross}")
        if triggers:
            # Multiple technical conditions on this exchange listing are one dated research item.
            signal_id = f"MOM-{row.signal_session}-{row.exchange}-{row.series}-{row.isin}"
            observation = MomentumObservation(signal_id=signal_id, triggers=triggers, evidence=row)
            observations.append(observation)
            pending.append(_pending(observation, listing.security, observed_at))

    if getattr(staged, "bse_delivery_history", None):
        coverage = {}
        for venue in ("NSE", "BSE"):
            eligible = [row for row in listings if row.exchange == venue and row.adjustment_verified]
            numbers = dict(eligible=len(eligible),
                           delivery=sum(x.delivery_pct is not None for x in eligible),
                           comparable=sum(x.delivery_vs_20d_mean_ratio is not None for x in eligible))
            coverage[venue] = numbers
            if not numbers["eligible"] or min(numbers["delivery"], numbers["comparable"]) < numbers["eligible"]:
                validation["notices"].append(
                    f"{venue} verified delivery {numbers['delivery']}/{numbers['eligible']}, "
                    f"20-session comparisons {numbers['comparable']}/{numbers['eligible']}")
                if validation["status"] == "Matched":
                    validation["status"] = "Partial"
        validation["venue_delivery"] = coverage
    from titan.pipeline.route_audit import measure
    try:
        validation["route_checks"] = measure(history, listings)
    except (ArithmeticError, LookupError, TypeError, ValueError, AttributeError) as exc:
        validation["route_checks"] = {"status": "Held", "reason": type(exc).__name__}
    from titan.pipeline.sector_context import capture
    if staged is not None:
        staged.sector_windows = capture(history, listings, validation["route_checks"])
    gaps = list(history.gaps)
    gaps.extend(validation["notices"])
    if any(verified[k] != n for k, n in validation["matched_counts"].items()):
        raise ValueError("Refusing to publish inconsistent verified momentum counts")
    log = logging.getLogger(__name__)
    emit = log.warning if validation["status"] != "Matched" else log.info
    emit("TITAN validation %s session=%s expected=%s checked=%s held=%s unmatched=%s counts=%s",
         validation["status"], history.signal_session, validation["expected_primary"],
         validation["verified"], len(validation["held"]), validation["unmatched_symbols_by_series"],
         validation["matched_counts"])
    return MomentumScan(
        signal_session=history.signal_session, cutoff=cutoff, observed_at=observed_at, listing_count=len(listings),
        adjustment_verified_count=sum(row.adjustment_verified for row in listings),
        max_history=max((row.prior_sessions for row in listings), default=0), metric_counts=verified,
        provisional_metric_counts=provisional, sources=history.sources, gaps=gaps, validation=validation,
        observations=observations, listings=listings,
        verified_rvol20_by_listing={
            f"{row.exchange}/{row.ticker}/{row.series}/{row.isin}": row.rvol20
            for row in listings if row.adjustment_verified and row.rvol20 is not None
        },
    ), pending
