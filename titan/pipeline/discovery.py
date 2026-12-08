"""TITAN MOMENTUM SOP V3.0 (Rev 1) — Triage & Discovery Engine (Phase 5A).

Converts hydrated `StagedSessionData` (BSE announcements, NSE bulk/block deals,
NSE/BSE OHLCV bars, and access restrictions) into validated SOP V3.0
`UniqueItemAccounting`, `RoutineItem`, `PendingItem`, and `AssessedDecision` lists.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from titan.features.universe import compute_release_lineage_id
from titan.pipeline.staged_loader import StagedSessionData
from titan.schemas.sop_v3_models import (
    AccessLabel,
    AccessStatus,
    AssessedDecision,
    CohortType,
    ConfidenceLevel,
    DecisionBucket,
    Direction,
    ExtensionReview,
    MaterialityLevel,
    PendingItem,
    RoutineItem,
    SecurityIdentifier,
    SetupType,
    SurpriseStatus,
    UniqueItemAccounting,
)

ROUTINE_KEYWORDS: tuple[tuple[str, str], ...] = (
    ("trading window", "Routine insider trading window closure/reopening intimation."),
    ("newspaper", "Routine newspaper publication of financial/statutory notice."),
    ("loss of share certificate", "Routine duplicate/lost share certificate intimation."),
    ("investor meet", "Routine analyst/institutional investor meeting schedule."),
    ("schedule of analyst", "Routine analyst/institutional investor meeting schedule."),
    ("postal ballot", "Routine postal ballot procedural notice."),
    ("registrar", "Routine registrar/share transfer agent administrative update."),
    ("compliance certificate", "Routine SEBI LODR periodic compliance certificate."),
)

BEARISH_KEYWORDS: tuple[str, ...] = (
    "resignation",
    "penalty",
    "show cause",
    "default",
    "downgrade",
    "fire",
    "plant shutdown",
    "loss widens",
    "sebi order",
    "fraud",
)

BULLISH_KEYWORDS: tuple[str, ...] = (
    "order",
    "contract",
    "award",
    "acquisition",
    "usfda",
    "approval",
    "expansion",
    "capex",
    "buyback",
    "bonus",
    "joint venture",
    "tie-up",
    "profit",
)


@dataclass
class DiscoveryTriageResult:
    accounting: UniqueItemAccounting
    routine_items: list[RoutineItem] = field(default_factory=list)
    pending_items: list[PendingItem] = field(default_factory=list)
    headline_decisions: list[AssessedDecision] = field(default_factory=list)
    flagged_decisions: list[AssessedDecision] = field(default_factory=list)
    developing_restriction_items: list[AssessedDecision] = field(default_factory=list)
    rejected_thesis_items: list[AssessedDecision] = field(default_factory=list)


def _match_routine_reason(headline: str) -> str | None:
    low = headline.lower()
    for kw, reason in ROUTINE_KEYWORDS:
        if kw in low:
            return reason
    return None


def _infer_direction(headline: str, *, deal_side: str | None, prior_ret_pct: float | None) -> Direction:
    if deal_side == "BUY":
        return Direction.BULLISH
    if deal_side == "SELL":
        return Direction.BEARISH
    low = headline.lower()
    if any(kw in low for kw in BEARISH_KEYWORDS):
        return Direction.BEARISH
    if any(kw in low for kw in BULLISH_KEYWORDS):
        return Direction.BULLISH
    if prior_ret_pct is not None:
        if prior_ret_pct >= 2.0:
            return Direction.BULLISH
        if prior_ret_pct <= -2.0:
            return Direction.BEARISH
    return Direction.UNCERTAIN


def _resolve_security_and_return(
    staged: StagedSessionData,
    *,
    symbol: str | None = None,
    scrip_code: str | None = None,
) -> tuple[SecurityIdentifier | None, float | None, str]:
    """Resolve SecurityIdentifier, 1D return %, and sector name from staged exchange data."""
    # 1. Direct NSE symbol match
    if symbol:
        sym_u = symbol.strip().upper()
        nse_row = staged.nse_row_by_symbol().get(sym_u)
        if nse_row and nse_row.validation.is_valid and nse_row.prev_close and nse_row.bar.close is not None:
            ret_pct = round(((nse_row.bar.close - nse_row.prev_close) / nse_row.prev_close) * 100.0, 2)
            # Lookup ISIN from UniverseRegistry
            isin = f"NSE:{sym_u}"
            issuer = sym_u
            segment = "Mainboard"
            for cand_isin in staged.universe._by_isin:  # noqa: SLF001
                rec = staged.universe.get_exchange_record(cand_isin, "NSE")
                if rec and rec.security.ticker == sym_u:
                    isin = rec.security.isin
                    issuer = rec.security.issuer_name
                    segment = rec.security.segment
                    break
            sec = SecurityIdentifier(
                issuer_name=issuer,
                exchange="NSE",
                ticker=sym_u,
                series=nse_row.series,
                isin=isin,
                segment=segment,
            )
            sector = staged.symbol_sector_map.get(sym_u, "Broad Market")
            return sec, ret_pct, sector

    # 2. Resolve the listing before looking for its own exchange/series price.
    if scrip_code:
        sc = str(scrip_code).strip()
        sec = staged.bse_announcement_listings.get(sc)
        if sec is not None:
            if sec.exchange == "NSE":
                row = next((
                    r for r in staged.nse_equity_rows
                    if r.symbol == sec.ticker and r.series == sec.series
                ), None)
                sector = staged.symbol_sector_map.get(sec.ticker, "Broad Market")
            else:
                row = next((
                    r for r in staged.bse_equity_rows
                    if (r.scrip_code, r.isin, r.series) == (sc, sec.isin, sec.series)
                ), None)
                sector = "Broad Market"
            ret_pct = None
            if row and row.validation.is_valid and row.prev_close and row.prev_close > 0 and row.bar.close is not None:
                ret_pct = round(((row.bar.close - row.prev_close) / row.prev_close) * 100.0, 2)
            return sec, ret_pct, sector

    return None, None, "Broad Market"


def run_discovery_triage(
    staged: StagedSessionData,
    *,
    session_date: str,
    run_id: str,
) -> DiscoveryTriageResult:
    """
    Triage staged BSE announcements and NSE bulk/block deals into SOP V3.0 buckets
    with strict lineage deduplication, access checks, and max-5 placement caps.
    """
    raw_events: list[dict[str, Any]] = []

    for idx, ann in enumerate(staged.bse_announcements, start=1):
        headline = str(ann.get("HEADLINE") or ann.get("NEWSSUB") or "").strip()
        if not headline:
            continue
        raw_events.append(
            {
                "source": "BSE_ANNOUNCEMENTS",
                "raw_id": str(ann.get("NEWSID") or f"BSE_ANN_{idx}"),
                "scrip_code": str(ann.get("SCRIP_CD") or "").strip(),
                "symbol": None,
                "headline": headline,
                "public_time": str(ann.get("NEWS_DT") or f"{session_date}T19:00:00+05:30"),
                "setup_type": SetupType.EVENT,
                "deal_side": None,
            }
        )

    for idx, deal in enumerate(staged.nse_deals, start=1):
        headline = (
            f"NSE {deal.deal_type.replace('_', ' ').title()}: "
            f"{deal.client_name} {deal.side} {deal.quantity:,} shares @ {deal.trade_price:.2f}"
        )
        raw_events.append(
            {
                "source": "NSE_BULK_BLOCK_DEALS",
                "raw_id": f"DEAL_{idx}_{deal.symbol}",
                "scrip_code": None,
                "symbol": deal.symbol,
                "headline": headline,
                "public_time": f"{deal.deal_date}T20:35:00+05:30",
                "setup_type": SetupType.EVENT,
                "deal_side": deal.side,
            }
        )

    routine_items: list[RoutineItem] = []
    pending_items: list[PendingItem] = []
    developing_items: list[AssessedDecision] = []
    candidate_pool: list[tuple[float, AssessedDecision]] = []

    seen_lineages: set[str] = set()
    seq = 0

    for ev in raw_events:
        sec, prior_ret, sector_name = _resolve_security_and_return(
            staged,
            symbol=ev["symbol"],
            scrip_code=ev["scrip_code"],
        )
        isin_key = sec.isin if sec else f"UNRESOLVED:{ev['symbol'] or ev['scrip_code']}"
        lineage_id = compute_release_lineage_id(
            isin=isin_key,
            event_date=session_date,
            normalized_subject=ev["headline"],
        )
        if lineage_id in seen_lineages:
            continue
        seen_lineages.add(lineage_id)
        seq += 1

        event_id = f"EV-{session_date.replace('-', '')}-{seq:04d}"
        decision_id = f"DEC-{run_id}-{seq:04d}"

        if sec is None or (ev["scrip_code"] and prior_ret is None):
            fallback_sec = sec or SecurityIdentifier(
                issuer_name=ev["symbol"] or ev["scrip_code"] or "Unknown Issuer",
                exchange="NSE" if ev["symbol"] else "BSE",
                ticker=ev["symbol"] or ev["scrip_code"] or "UNKNOWN",
                series="EQ",
                isin=isin_key,
                segment="Mainboard" if ev["symbol"] else "BSEOnly",
            )
            pending_items.append(
                PendingItem(
                    pending_id=f"PEND-{seq:04d}",
                    decision_id=decision_id,
                    event_id=event_id,
                    security=fallback_sec,
                    event_summary=ev["headline"],
                    public_time=ev["public_time"],
                    source=ev["source"],
                    exact_unanswered_question=(
                        f"What was the prior return for {sec.exchange} {sec.ticker} ({sec.series})?"
                        if sec else "Which eligible exchange listing and ISIN match this source identifier?"
                    ),
                    why_it_matters=(
                        "The staged prices do not supply a valid close-to-close return for the verified listing."
                        if sec else "Cannot verify issuer identity or ordinary-equity eligibility."
                    ),
                    next_checkpoint="Next settled EOD/reference ingest",
                    is_consequential=False,
                )
            )
            continue

        # Routine triage (SOP-07)
        routine_reason = _match_routine_reason(ev["headline"])
        if routine_reason is not None:
            routine_items.append(
                RoutineItem(
                    item_id=f"RTN-{seq:04d}",
                    lineage_id=lineage_id,
                    security=sec,
                    headline=ev["headline"],
                    specific_routine_reason=routine_reason,
                )
            )
            continue

        # Access & Restriction lookup (SOP-11 fail-closed)
        access = staged.access_by_symbol_series.get((sec.ticker, sec.series))
        if access is None:
            access = AccessStatus(
                label=AccessLabel.UNKNOWN,
                instrument_scope="Cash Equity",
                notes="No REG1/price-band snapshot matched for security; fail-closed Unverified.",
            )

        direction = _infer_direction(ev["headline"], deal_side=ev["deal_side"], prior_ret_pct=prior_ret)
        ret_val = prior_ret if prior_ret is not None else 0.0
        ext_review = ExtensionReview(
            prior_rise_pct=ret_val,
            requires_extension_review=ret_val >= 5.0,
            extension_assessment=(
                f"Prior session return {ret_val:+.2f}% >= +5.0%; requires extension/exhaustion review."
                if ret_val >= 5.0
                else f"Prior session return {ret_val:+.2f}% within normal pre-catalyst range."
            ),
        )
        market_ctx = staged.build_market_context(sector_name)

        is_restricted = access.label in (AccessLabel.CONSTRAINED, AccessLabel.UNAVAILABLE)
        initial_bucket = (
            DecisionBucket.DEVELOPING_RESTRICTION
            if is_restricted
            else (DecisionBucket.FLAGGED if direction == Direction.UNCERTAIN else DecisionBucket.HEADLINE)
        )

        card = AssessedDecision(
            decision_id=decision_id,
            event_id=event_id,
            lineage_id=lineage_id,
            security=sec,
            bucket=initial_bucket,
            setup_type=ev["setup_type"],
            direction=direction,
            verified_facts=f"[{ev['source']}] {ev['headline']}",
            public_timing=ev["public_time"],
            economic_flow_mechanism=(
                "Institutional block/bulk liquidity transfer."
                if ev["setup_type"] == SetupType.EVENT
                else "Primary exchange corporate disclosure catalyst."
            ),
            prior_price_response=f"1D close-to-close return: {ret_val:+.2f}%.",
            strongest_opposing_case="Event may already be priced in or face intraday supply at open.",
            unresolved_evidence="Awaiting pre-open order-book depth and follow-through volume.",
            materiality_level=MaterialityLevel.MEDIUM,
            materiality_denominator="Staged EOD turnover / exchange disclosure",
            surprise_status=SurpriseStatus.PLAUSIBLE,
            market_sector_context=market_ctx,
            extension_review=ext_review,
            access_status=access,
            confidence=ConfidenceLevel.MEDIUM if direction != Direction.UNCERTAIN else ConfidenceLevel.LOW,
            confidence_reason="Hydrated from verified primary exchange feed with EOD price context.",
            ranking_tradeoff_and_displacement="Ranked by catalyst direction clarity and 1D price/flow magnitude.",
            cohort=CohortType.PRE_OPEN_ISSUED,
        )

        if is_restricted:
            developing_items.append(card)
        else:
            score = abs(ret_val) + (5.0 if direction != Direction.UNCERTAIN else 0.0)
            candidate_pool.append((score, card))

    # Enforce SOP-12 placement caps: max 5 Headline (Bullish/Bearish only), max 5 Flagged, rest RejectedThesis
    candidate_pool.sort(key=lambda item: item[0], reverse=True)
    headline_decisions: list[AssessedDecision] = []
    flagged_decisions: list[AssessedDecision] = []
    rejected_thesis_items: list[AssessedDecision] = []

    for _score, card in candidate_pool:
        if len(headline_decisions) < 5 and card.direction != Direction.UNCERTAIN:
            headline_decisions.append(card.model_copy(update={"bucket": DecisionBucket.HEADLINE}))
        elif len(flagged_decisions) < 5:
            flagged_decisions.append(card.model_copy(update={"bucket": DecisionBucket.FLAGGED}))
        else:
            rejected_thesis_items.append(
                card.model_copy(
                    update={
                        "bucket": DecisionBucket.REJECTED_THESIS,
                        "rejection_reason": "Displaced by higher-ranked candidates under SOP-12 top-5/top-5 caps.",
                    }
                )
            )

    assessed_total = (
        len(headline_decisions)
        + len(flagged_decisions)
        + len(developing_items)
        + len(rejected_thesis_items)
    )
    accounting = UniqueItemAccounting(
        raw_items=len(raw_events),
        unique_items=len(routine_items) + assessed_total + len(pending_items),
        routine_items=len(routine_items),
        assessed_items=assessed_total,
        pending_items=len(pending_items),
        candidate_signals_separate=len(headline_decisions) + len(flagged_decisions),
    )

    return DiscoveryTriageResult(
        accounting=accounting,
        routine_items=routine_items,
        pending_items=pending_items,
        headline_decisions=headline_decisions,
        flagged_decisions=flagged_decisions,
        developing_restriction_items=developing_items,
        rejected_thesis_items=rejected_thesis_items,
    )
