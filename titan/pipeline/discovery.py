"""Combine research observations without assigning forecast directions or slots."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal

from titan.common.identity import candidate_id
from titan.pipeline.listings import cash_access, deal_security, index_listings
from titan.pipeline.momentum import scan_momentum
from titan.pipeline.research_inputs import Observation, deals, disclosures, triage_notice
from titan.schemas.momentum import MomentumScan
from titan.schemas.sop_v3_models import (
    AccessLabel, AssessedDecision, PendingItem, ResearchCandidate, RoutineItem, UniqueItemAccounting,
)


@dataclass
class DiscoveryTriageResult:
    accounting: UniqueItemAccounting
    routine_items: list[RoutineItem] = field(default_factory=list)
    pending_items: list[PendingItem] = field(default_factory=list)
    candidates: list[ResearchCandidate] = field(default_factory=list)
    headline_decisions: list[AssessedDecision] = field(default_factory=list)
    flagged_decisions: list[AssessedDecision] = field(default_factory=list)
    developing_restriction_items: list[AssessedDecision] = field(default_factory=list)
    rejected_thesis_items: list[AssessedDecision] = field(default_factory=list)
    momentum_scan: MomentumScan | None = None


def _response(staged, sec):
    if not sec or not sec.isin:
        return None
    if sec.exchange == "NSE":
        row = next((r for r in staged.nse_equity_rows if (r.symbol, r.series) == (sec.ticker, sec.series)), None)
    else:
        row = next((r for r in staged.bse_equity_rows
                    if (r.scrip_code, r.series, r.isin) == (sec.ticker, sec.series, sec.isin)), None)
    if not row or not row.validation.is_valid or row.bar.close is None:
        return None
    key = (sec.exchange, sec.ticker, sec.series, sec.isin, row.bar.session_date)
    if key in staged.quarantined:
        return None
    basis = staged.momentum_by_listing.get(key)
    previous = basis.previous_close if basis else row.prev_close
    if not previous or previous <= 0:
        return None
    return float((Decimal(str(row.bar.close)) / Decimal(str(previous)) - 1) * 100)


def _resolve_security_and_return(staged, *, symbol=None, scrip_code=None):
    sec = deal_security(staged, symbol) if symbol else staged.bse_announcement_listings.get(str(scrip_code))
    sector = staged.classifications.get(sec.isin, {}).get("sector") if sec and sec.identity_state == "Verified" else None
    return sec, _response(staged, sec), sector


def _candidate(staged, group, route, context, metrics):
    sec = group[0].security
    events = sorted(item.event_id for item in group)
    access = cash_access(staged, sec)
    prior = _response(staged, sec)
    row = metrics.get((sec.exchange, sec.ticker, sec.series, sec.isin))
    if row:
        prior = row.returns.get("1") if row.adjustment_verified else None
    extend = (prior is not None and prior >= 5) or bool(row and row.prior_rise_pct is not None
                                                       and row.prior_rise_pct >= 5)
    warnings = []
    if extend:
        warnings.append("Prior rise at least 5%. Review extension and exhaustion before selection.")
    if access.label != AccessLabel.NO_KNOWN_CONSTRAINT:
        warnings.append(f"Access {access.label.value}. {access.notes}")
    if sec.identity_gap:
        warnings.append(sec.identity_gap)
    if row and not row.adjustment_verified:
        warnings.append("Unverified corporate actions. Dependent comparisons quarantined.")
    return ResearchCandidate(
        candidate_id=candidate_id(sec.listing_id, events, route), security=sec, route=route,
        event_ids=events, context_event_ids=sorted(context - set(events)),
        what_changed=" / ".join(item.event_summary for item in group),
        access_status=access, prior_rise_pct=prior, requires_extension_review=extend,
        open_questions=[item.exact_unanswered_question for item in group], warnings=warnings,
        sector_status="Partial" if sec.identity_state == "Verified" and sec.isin in staged.classifications else "Missing",
    )


def run_discovery_triage(staged, *, session_date, run_id, reviews=None, cutoff=None,
                         observed_at=None, include_momentum=True):
    detected = observed_at or datetime.now(timezone.utc)
    if not staged.nse_listings:
        index_listings(staged)
    scan, technical = None, []
    staged.verified_mover_isins = None
    staged.momentum_by_listing.clear()
    staged.quarantined.clear()
    staged.notice_bodies.clear()
    staged.linked_releases.clear()
    metrics = {}
    if include_momentum and cutoff is not None:
        from titan.pipeline.history_health import inventory
        from titan.common.calendar_gate import previous_trading_day
        signal = previous_trading_day(session_date) if staged.staging_dir.parent.name == "ingest-morning" else session_date
        inventory(staged, signal, cutoff)
        scan, technical = scan_momentum(staged, cutoff=cutoff, observed_at=detected)
        staged.delivery_sources = scan.sources
        for row in scan.listings:
            anchor = (row.exchange, row.ticker, row.series, row.isin)
            metrics[anchor] = row
            key = (*anchor, row.signal_session)
            if not row.adjustment_verified or row.previous_close is None:
                staged.quarantined.add(key)
            else:
                staged.momentum_by_listing[key] = row

    # Union first. Resolve copies by exchange publication time and content, never scan order.
    copies = disclosures(staged, detected, cutoff, reviews)
    from titan.pipeline.supplemental import additional
    extra = [Observation(x) for x in additional(staged, cutoff, detected)]
    for observation in [*extra, *deals(staged, detected), *(Observation(p, technical=True) for p in technical)]:
        copies.setdefault(observation.item.event_id, []).append(observation)
    listings = defaultdict(list)
    for key in sorted(copies):
        versions = {o.item.provenance.version_id: o for o in copies[key]}
        ordered = sorted(versions.values(), key=lambda o: (
            o.item.provenance.earliest_public_at or datetime.min.replace(tzinfo=timezone.utc),
            o.item.provenance.version_id))
        selected = ordered[-1]
        if len(ordered) > 1:
            selected.item.provenance.supersedes_version_id = ordered[-2].item.provenance.version_id
        listings[selected.item.security.listing_id].append(selected)

    routine, pending, candidates = [], [], []
    for bucket in listings.values():
        momentum = [o.item for o in bucket if o.technical]
        events = [o for o in bucket if not o.technical]
        hybrids = {o.item.event_id: momentum for o in events if momentum}
        eligible = []
        for o in events:
            item = triage_notice(o, staged.notice_bodies) if o.notice is not None else o.item
            if isinstance(item, RoutineItem):
                routine.append(item)
            elif item.is_consequential:
                eligible.append(item)
            else:
                pending.append(item)
        pending.extend(eligible + momentum)
        context = {item.event_id for item in eligible + momentum}
        for item in eligible + momentum:
            route = "Momentum" if item in momentum else "Event"
            candidates.append(_candidate(staged, [item], route, context, metrics))
            if item.event_id in hybrids:
                candidates.append(_candidate(staged, [item, *hybrids[item.event_id]], "Hybrid", context, metrics))

    accounting = UniqueItemAccounting(
        raw_items=sum(map(len, copies.values())) + len(staged.linked_releases), unique_items=len(copies),
        routine_items=len(routine),
        assessed_items=0, pending_items=len(pending), candidate_signals_separate=len(candidates))
    return DiscoveryTriageResult(accounting, routine, pending, candidates, momentum_scan=scan)
