"""TITAN MOMENTUM SOP V3.0 (Rev 1) — Triage & Discovery Engine (Phase 5A).

Converts hydrated `StagedSessionData` (BSE announcements, NSE bulk/block deals,
NSE/BSE OHLCV bars, and access restrictions) into validated SOP V3.0
`UniqueItemAccounting`, `RoutineItem`, `PendingItem`, and `AssessedDecision` lists.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from titan.features.universe import compute_release_lineage_id
from titan.pipeline.bse_triage import classify_bse_notice
from titan.pipeline.filing_reviews import BseFilingReview, eligible_review
from titan.pipeline.momentum import scan_momentum
from titan.pipeline.price_basis import bind, response
from titan.pipeline.deal_evidence import pending_deals
from titan.pipeline.staged_loader import StagedSessionData
from titan.schemas.momentum import MomentumScan
from titan.schemas.sop_v3_models import (
    AccessLabel,
    AccessStatus,
    AssessedDecision,
    CohortType,
    DecisionBucket,
    Direction,
    ExtensionReview,
    PendingItem,
    RoutineItem,
    SecurityIdentifier,
    SetupType,
    UniqueItemAccounting,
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
    momentum_scan: MomentumScan | None = None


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
            return sec, response(staged, "NSE", nse_row, isin), sector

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
                ret_pct = response(staged, sec.exchange, row, sec.isin)
            return sec, ret_pct, sector

    return None, None, "Broad Market"


def run_discovery_triage(
    staged: StagedSessionData,
    *,
    session_date: str,
    run_id: str,
    reviews: dict[str, BseFilingReview] | None = None,
    cutoff: datetime | None = None,
    observed_at: datetime | None = None,
    include_momentum: bool = True,
) -> DiscoveryTriageResult:
    """
    Triage staged BSE announcements and NSE bulk/block deals into SOP V3.0 buckets
    with strict lineage deduplication, access checks, and max-5 placement caps.
    """
    # A dated technical observation is its own research item even when the issuer has news.
    # Without an explicit cutoff a legacy caller cannot establish a point-in-time scan.
    momentum_scan = None
    technical_items: list[PendingItem] = []
    staged.momentum_by_listing.clear()
    staged.momentum_holds = None
    staged.price_basis = None if include_momentum else {}
    staged.price_reference_holds = []
    if not include_momentum and cutoff is not None:
        from titan.pipeline.closed_prices import bind_closed
        bind_closed(staged, cutoff)
    if include_momentum and cutoff is not None:
        momentum_scan, technical_items = scan_momentum(staged, cutoff=cutoff, observed_at=observed_at)
        staged.momentum_holds = set()
        for key in momentum_scan.validation["held"]:
            venue, tail = key.split("/", 1)
            symbol, series, _ = tail.rsplit("/", 2)
            staged.momentum_holds.add((venue, symbol, series))
        # Exclusions still block any stock join, including on a prior-close morning.
        funds = momentum_scan.validation.get("etf_reconciliation", {}).get("excluded", [])
        for key in [*momentum_scan.validation["unmatched_symbols"], *funds]:
            symbol, series = key.rsplit("/", 1)
            staged.momentum_holds.add(("NSE", symbol, series))
        staged.momentum_by_listing = {
            (row.exchange, row.ticker, row.series, row.isin, row.signal_session): row
            for row in momentum_scan.listings
            if row.adjustment_verified and row.prior_sessions and row.previous_close is not None and row.previous_close > 0
        }
        bind(staged, momentum_scan)

    bse_events = {}
    bse_row_count = 0
    source_documents = {
        (str(a.get("SCRIP_CD") or "").strip(), str(a["NEWSID"]).strip()): str(a["ATTACHMENTNAME"]).strip()
        for a in staged.bse_announcements if a.get("NEWSID") and a.get("ATTACHMENTNAME")
    }
    for ann in staged.bse_announcements:
        scrip = str(ann.get("SCRIP_CD") or "").strip()
        news_id = str(ann.get("NEWSID") or "").strip()
        attachment = str(ann.get("ATTACHMENTNAME") or "").strip()
        headline = next((text for key in ("HEADLINE", "NEWSSUB", "MORE")
                         if (text := str(ann.get(key) or "").strip())), "")
        if not (headline or attachment):
            continue
        bse_row_count += 1
        public_time = str(ann.get("DissemDT") or ann.get("NEWS_DT") or ann.get("DT_TM") or "Unknown").strip()
        document = attachment or source_documents.get((scrip, news_id)) or news_id
        lineage_id = compute_release_lineage_id(
            isin=scrip, event_date="BSE",
            normalized_subject=document or f"{public_time}|{ann.get('NEWSSUB', '')}|{headline}",
        )
        sec = staged.bse_announcement_listings.get(scrip)
        review = eligible_review(
            reviews, news_id=news_id, scrip_code=scrip, isin=sec.isin,
            attachment=attachment, public_time=public_time, cutoff=cutoff,
        ) if sec and reviews else None
        triage = classify_bse_notice(ann)
        reason, _, _, priority = triage
        # Preserve the best evidence across copies: reviewed, priority, ambiguous, then routine.
        preference = (review is not None, priority, reason is None, bool(attachment))
        if lineage_id in bse_events and preference <= bse_events[lineage_id]["preference"]:
            continue
        bse_events[lineage_id] = {
            "source": "BSE_ANNOUNCEMENTS", "raw_id": news_id, "attachment": attachment,
            "notice": ann, "review": review, "triage": triage, "preference": preference,
            "lineage_id": lineage_id, "scrip_code": scrip, "symbol": None,
            "headline": headline or "Exchange filing with no subject supplied",
            "public_time": public_time, "setup_type": SetupType.EVENT,
        }

    raw_events: list[dict[str, Any]] = list(bse_events.values())

    routine_items: list[RoutineItem] = []
    pending_items: list[PendingItem] = []
    developing_items: list[AssessedDecision] = []
    candidate_pool: list[tuple[float, AssessedDecision]] = []

    seen_lineages: set[str] = set()
    for ev in raw_events:
        sec, prior_ret, sector_name = _resolve_security_and_return(
            staged, symbol=ev["symbol"], scrip_code=ev["scrip_code"],
        )
        isin_key = sec.isin if sec else f"UNRESOLVED:{ev['symbol'] or ev['scrip_code']}"
        lineage_id = ev.get("lineage_id") or compute_release_lineage_id(
            isin=isin_key, event_date=session_date, normalized_subject=ev["headline"],
        )
        if lineage_id in seen_lineages:
            continue
        seen_lineages.add(lineage_id)
        seq = len(seen_lineages)
        review = ev.get("review")
        from titan.pipeline.handoff import event_key
        event_id = event_key(ev["source"], ev["raw_id"], lineage_id,
                             ev.get("scrip_code") or isin_key, ev.get("attachment") or "")
        decision_id = f"DEC-{run_id}-{seq:04d}"
        notice = ev.get("notice")
        attachment = ev.get("attachment", "")
        routine_reason, question, why, priority = ev["triage"]

        if routine_reason and review is None and (attachment or source_documents.get(
                (ev["scrip_code"], ev["raw_id"]))):
            # Procedural metadata is valid for collection ordering. It cannot
            # vouch for additional business inside an unread attachment.
            routine_reason = None
            question = (f"Does the attachment for {ev['headline']} contain another event, "
                        "such as a capital action or a dated board decision?")
            why = "A procedural headline can omit material business in the attached filing."

        if sec and routine_reason and review is None:
            routine_items.append(RoutineItem(
                item_id=f"RTN-{seq:04d}", lineage_id=lineage_id, security=sec,
                headline=ev["headline"], specific_routine_reason=routine_reason,
                source_record_id=ev["raw_id"], attachment=attachment,
            ))
            continue

        if sec is None or review is None:
            if notice is None or routine_reason:
                question = "Which eligible exchange listing and ISIN match this source identifier?"
                why = "The issuer identity or ordinary-equity eligibility remains unverified."
                checkpoint = "Next settled EOD/reference ingest"
                priority = False
            else:
                checkpoint = "Read the original exchange filing at the next research review."
                if sec is None:
                    question += " Which eligible listing and ISIN match this issuer?"
                elif prior_ret is None:
                    why += " A price response for this listing is also unavailable."
            evidence = getattr(staged, "reference_refresh", {}).get("bindings", {}).get(ev["scrip_code"])
            if evidence and evidence["holds"]:
                why += " BSE identity check at " + str(evidence["day"]) + " — " + ", ".join(evidence["holds"]) + "."
                checkpoint += " Verify the effective instrument and any resumption before use."
            if (sec is None and evidence and evidence["isin"] and evidence["group"]
                    and not set(evidence["holds"]).intersection({
                        "review_lifecycle", "price_identity_conflict", "ambiguous_listing", "master_disagreement"})):
                # A dated instrument may identify a pending disclosure only.
                # Do not feed this value into review eligibility or price response.
                isin_key = evidence["isin"]
            fallback_sec = sec or SecurityIdentifier(
                issuer_name=(notice or {}).get("SLONGNAME") or ev["symbol"] or ev["scrip_code"] or "Unknown Issuer",
                exchange="NSE" if ev["symbol"] else "BSE",
                ticker=ev["symbol"] or ev["scrip_code"] or "UNKNOWN",
                series=(evidence or {}).get("group") or "EQ",
                isin=isin_key,
                segment="Restricted" if evidence else ("Mainboard" if ev["symbol"] else "BSEOnly"),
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
                    source_record_id=ev["raw_id"], attachment=attachment, lineage_id=lineage_id,
                    exact_unanswered_question=question, why_it_matters=why,
                    next_checkpoint=checkpoint,
                    research_priority="Priority" if priority else "Standard",
                    # Unread BSE filings of unknown impact must also block a COMPLETE report.
                    is_consequential=notice is not None and routine_reason is None,
                )
            )
            continue

        # Access & Restriction lookup (SOP-11 fail-closed)
        from titan.ingest.listing_runtime import access as listing_access
        access = listing_access(staged, sec.exchange, sec.ticker, sec.series, sec.isin,
                                ev.get("scrip_code"))
        if access is None:
            access = AccessStatus(
                label=AccessLabel.UNKNOWN,
                instrument_scope="Cash Equity",
                notes="No REG1/price-band snapshot matched for security; fail-closed Unverified.",
            )

        direction = review.direction
        ret_val = prior_ret if prior_ret is not None else 0.0
        ext_review = ExtensionReview(
            prior_rise_pct=prior_ret,
            requires_extension_review=ret_val >= 5.0,
            extension_assessment=(
                f"Prior session return {ret_val:+.2f}% >= +5.0%; requires extension/exhaustion review."
                if ret_val >= 5.0
                else (f"Prior session return {ret_val:+.2f}% within normal pre-catalyst range."
                      if prior_ret is not None else "Prior session return unavailable for the verified listing.")
            ),
        )
        market_ctx = staged.build_market_context(sector_name)

        is_restricted = access.label != AccessLabel.NO_KNOWN_CONSTRAINT
        from titan.pipeline.question_scope import warnings
        unresolved = warnings(getattr(staged, "open_questions", None), sec)
        register_only = is_restricted or review.research_only or bool(unresolved)
        initial_bucket = (
            DecisionBucket.DEVELOPING_RESTRICTION
            if register_only
            else (DecisionBucket.FLAGGED if direction == Direction.UNCERTAIN else DecisionBucket.HEADLINE)
        )

        assessment = review.assessment_fields()
        card = AssessedDecision(
            decision_id=decision_id,
            event_id=event_id,
            lineage_id=lineage_id,
            security=sec,
            bucket=initial_bucket,
            setup_type=ev["setup_type"],
            direction=direction,
            public_timing=ev["public_time"],
            prior_price_response=(f"1D close-to-close return: {prior_ret:+.2f}%." if prior_ret is not None
                                  else "Unavailable for the verified exchange listing."),
            market_sector_context=market_ctx,
            extension_review=ext_review,
            access_status=access,
            inherited_open_warnings=unresolved,
            **assessment,
            cohort=CohortType.FROZEN_UNISSUED if register_only else CohortType.PRE_OPEN_ISSUED,
        )

        if register_only:
            developing_items.append(card)
        else:
            score = abs(ret_val) + (5.0 if direction != Direction.UNCERTAIN else 0.0)
            candidate_pool.append((score, card))

    # An exchange trade row has no completed issuer assessment. Preserve it as evidence.
    pending_items.extend(pending_deals(staged, run_id))

    # Preserve the existing ordering and caps. Overflow is unissued research.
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
            developing_items.append(card.model_copy(update={
                "bucket": DecisionBucket.DEVELOPING_RESTRICTION,
                "cohort": CohortType.FROZEN_UNISSUED,
                "ranking_tradeoff_and_displacement": (
                    "Assessed overflow. No publication slot. " + card.ranking_tradeoff_and_displacement
                ),
            }))

    assessed_total = (
        len(headline_decisions)
        + len(flagged_decisions)
        + len(developing_items)
        + len(rejected_thesis_items)
    )
    pending_items.extend(technical_items)
    accounting = UniqueItemAccounting(
        raw_items=bse_row_count + len(staged.nse_deals) + len(technical_items),
        unique_items=len(routine_items) + assessed_total + len(pending_items),
        routine_items=len(routine_items),
        assessed_items=assessed_total,
        pending_items=len(pending_items),
        candidate_signals_separate=len(headline_decisions) + len(flagged_decisions),
    )

    return DiscoveryTriageResult(
        accounting=accounting,
        momentum_scan=momentum_scan,
        routine_items=routine_items,
        pending_items=sorted(pending_items, key=lambda p: p.research_priority != "Priority"),
        headline_decisions=headline_decisions,
        flagged_decisions=flagged_decisions,
        developing_restriction_items=developing_items,
        rejected_thesis_items=rejected_thesis_items,
    )
