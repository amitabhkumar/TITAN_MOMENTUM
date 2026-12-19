"""Independent, market-wide EOD Momentum discovery under SOP V3.0 Reference A."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING

from titan.common.identity import technical_signal
from titan.pipeline.listings import bind
from titan.schemas.research import MetricIssue, Provenance
from titan.features.market_metrics import compute_signal_day_metrics
from titan.pipeline.momentum_history import read_momentum_history
from titan.schemas.momentum import MomentumEvidence, MomentumObservation, MomentumScan
from titan.schemas.sop_v3_models import PendingItem, SecurityIdentifier

if TYPE_CHECKING:
    from titan.pipeline.momentum_history import MomentumListing
    from titan.pipeline.staged_loader import StagedSessionData

_METRICS = {
    "rvol20": "rvol20", "ma20": "ma20", "ma50": "ma50", "range20": "prior_high_20d", "range50": "prior_high_50d",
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
    prior = listing.prior
    delivery = [p.deliverable_qty for p in prior[-20:] if p.deliverable_qty is not None]
    returns = {str(n): (bar.close / prior[-n].close - 1) * 100
               for n in (1, 2, 3, 5, 20) if listing.adjustment_verified and len(prior) >= n}
    return MomentumEvidence(
        adjustment_status="Verified" if listing.adjustment_verified else "Provisional",
        returns=returns, prior_rise_pct=metrics.prior_session_rise_pct, ma20=metrics.ma20_incl_signal,
        open=bar.open, high=bar.high, low=bar.low, delivery_shares=bar.deliverable_qty,
        prior_delivery_sessions=len(delivery), mean_delivery=sum(delivery)/20 if len(delivery) == 20 else None,
        mean_volume=sum(p.volume for p in prior[-20:])/20 if len(prior) >= 20 else None,
        close_location=metrics.close_location, giveback_pct=metrics.high_to_close_giveback_pct,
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
        pending_id=f"pending.{signal_id}", event_id=signal_id,
        lineage_id=observation.lineage_id, source_record_id=observation.source_identity, security=bind(security),
        provenance=Provenance(source_identity=observation.source_identity, version_id=observation.version_id,
                              detected_at=observed_at, observed_at=observed_at,
                              read_level="Report read", locator=f"{row.exchange} {row.signal_session}"),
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
    from titan.pipeline.route8_state import collect_returns, prepare
    history = read_momentum_history(staged, cutoff=cutoff)
    route8_dates = prepare(staged, history.signal_session, cutoff)
    verified = dict.fromkeys(_METRICS, 0)
    provisional = dict.fromkeys(_METRICS, 0)
    listings = []
    observations = []
    pending = []
    skipped = 0
    for listing in history.listings:
        row = _listing_evidence(listing)
        if row is None:
            skipped += 1
            continue
        collect_returns(staged, listing, row, route8_dates)
        counts = verified if row.adjustment_verified else provisional
        for name, field in _METRICS.items():
            if getattr(row, field) is not None:
                counts[name] += 1
        if not row.adjustment_verified:
            # Count diagnostic coverage first. Never expose comparable values on an unverified basis.
            dependent = ("ma20 ma50 previous_ma50 ma50_cross previous_close prior_rise_pct rvol20 "
                         "prior_max_volume_20d volume_20d_high delivery_vs_20d_mean_ratio mean_volume "
                         "mean_delivery prior_high_20d prior_high_50d prior_low_20d prior_low_50d "
                         "breakout_20d breakout_50d breakdown_20d breakdown_50d").split()
            issue = MetricIssue(status="Quarantined", reason="Corporate-action basis unverified",
                fields=("ma20_inr ma50_inr previous_close_inr prior_high20_inr prior_low20_inr "
                        "prior_high50_inr prior_low50_inr breakout20 breakout50 breakdown20 breakdown50 "
                        "return_1_pct return_2_pct return_3_pct return_5_pct return_20_pct rvol20 "
                        "delivery_vs_prior20_ratio prior20_mean_volume_shares prior20_mean_delivery_shares "
                        "ma20_distance_pct ma50_distance_pct").split())
            listings.append(row.model_copy(update={**dict.fromkeys(dependent), "issues": [issue]}))
            continue
        listings.append(row)

        triggers = [flag for flag in _TRIGGERS if getattr(row, flag)]
        if row.ma50_cross in ("up", "down"):
            triggers.append(f"ma50_cross_{row.ma50_cross}")
        if triggers:
            # Multiple technical conditions on this exchange listing are one dated research item.
            evidence = {k: repr(v) if isinstance(v, float) else v for k, v in
                        row.model_dump(exclude={"returns", "issuer_name", "ticker", "issues"}).items()}
            evidence["returns"] = {k: repr(v) for k, v in row.returns.items()}
            identity = technical_signal(bind(listing.security).listing_id, row.signal_session, triggers, evidence)
            observation = MomentumObservation(signal_id=identity.event_id, triggers=triggers, evidence=row,
                source_identity=identity.source_identity, version_id=identity.version_id, lineage_id=identity.lineage_id)
            observations.append(observation)
            pending.append(_pending(observation, listing.security, observed_at))

    gaps = list(history.gaps)
    if skipped:
        gaps.append(f"{skipped} signal bars quarantined or from special sessions.")
    return MomentumScan(
        signal_session=history.signal_session, cutoff=cutoff, observed_at=observed_at, listing_count=len(listings),
        adjustment_verified_count=sum(row.adjustment_verified for row in listings),
        max_history=max((row.prior_sessions for row in listings), default=0), metric_counts=verified,
        provisional_metric_counts=provisional, sources=history.sources, gaps=gaps,
        observations=observations, listings=listings,
        verified_rvol20_by_listing={
            f"{row.exchange}/{row.ticker}/{row.series}/{row.isin}": row.rvol20
            for row in listings if row.adjustment_verified and row.rvol20 is not None
        },
    ), pending
