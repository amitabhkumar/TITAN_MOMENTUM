"""Exchange prints give evidence about trades, not a verified change in ownership."""
from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING

from titan.features.universe import compute_release_lineage_id
from titan.schemas.sop_v3_models import AccessLabel, PendingItem, SecurityIdentifier

if TYPE_CHECKING:
    from titan.pipeline.staged_loader import StagedSessionData


def pending_deals(staged: StagedSessionData, run_id: str) -> list[PendingItem]:
    """Keep the exchange rows in one review per reported instrument and trading day.

    The same execution may be reported both as a bulk deal and a block deal.
    Retain each row and its report-local ordinal. Never pool overlapping values.
    """
    groups = defaultdict(list)
    counters = defaultdict(int)
    for row in staged.nse_deals:
        symbol = row.symbol.strip().upper()
        source = (row.deal_date, row.deal_type)
        counters[source] += 1
        groups[row.deal_date, symbol].append((row, counters[source]))
    if not groups:
        return []

    securities = defaultdict(list)
    for isin in staged.universe._by_isin:
        entry = staged.universe.get_exchange_record(isin, "NSE")
        if entry and entry.security.isin == isin and isin.startswith("INE") and len(isin) == 12:
            securities[entry.security.ticker].append(entry.security)
    bars = defaultdict(list)
    for bar in staged.nse_equity_rows:
        bars[bar.symbol].append(bar)

    pending = []
    for (day, symbol), rows in sorted(groups.items()):
        matches = securities[symbol]
        prices = bars[symbol]
        if len(prices) == 1:
            series = prices[0].series
            ids = staged.deal_listing_isins.get((day, symbol, series), set())
            if ids and matches and ids != {item.isin for item in matches}:
                matches = []
            elif not matches and len(ids) == 1 and series in {"SM", "ST"}:
                matches = [SecurityIdentifier(
                    exchange="NSE", ticker=symbol, series=series, isin=next(iter(ids)),
                    issuer_name=rows[0][0].security_name or symbol, segment="SME",
                )]
        resolved = len(matches) == 1 and len(prices) == 1 and (
            prices[0].series == matches[0].series and prices[0].bar.session_date == day
        )
        security = matches[0] if resolved else SecurityIdentifier(
            exchange="NSE", ticker=symbol or "UNKNOWN", series="UNKNOWN",
            issuer_name=rows[0][0].security_name or symbol or "Unknown issuer",
            isin=f"UNRESOLVED:{symbol}", segment="Restricted",
        )
        access = staged.access_by_symbol_series.get((symbol, security.series)) if resolved else None
        label = access.label if access else AccessLabel.UNKNOWN
        # Stable across scan modes and file order. A different day is a separate question.
        lineage = compute_release_lineage_id(
            isin=security.isin, event_date=day, normalized_subject=f"NSE bulk/block {symbol}",
        )
        refs, evidence = [], []
        for row, ordinal in rows:
            refs.append(f"{day}/{row.deal_type}/{ordinal}")
            evidence.append(f"{row.deal_type} #{ordinal} {row.client_name} {row.side} "
                            f"{row.quantity:,} units @ {row.trade_price}")
        context = f"Trading access {label.value}."
        if resolved and prices[0].validation.is_valid and prices[0].bar.close and prices[0].prev_close and prices[0].prev_close > 0:
            change = 100 * (prices[0].bar.close / prices[0].prev_close - 1)
            context += f" Close change {change:+.2f}%."
            if change >= 5:
                context += " Extension review required."
        identity = "" if resolved else "Which dated ISIN and series match these records? "
        pending.append(PendingItem(
            pending_id=f"PEND-{lineage}", decision_id=f"DEC-{run_id}-{lineage}",
            event_id=f"EV-{lineage}", lineage_id=lineage, security=security,
            event_summary=f"NSE {day} {symbol}. {context} " + " | ".join(evidence),
            public_time=f"Trade date {day}. Publication time unverified.",
            source="NSE_BULK_BLOCK_DEALS", source_record_id="|".join(refs),
            research_priority="Priority", is_consequential=True,
            exact_unanswered_question=identity + f"Which holders changed their economic exposure to {symbol} "
                f"on {day}, after reconciling both sides and overlapping reports?",
            why_it_matters="Intermediary, offsetting and duplicate prints can misstate ownership. "
                "Trade side alone cannot establish an investment direction.",
            next_checkpoint="Check dated holder disclosures, settlement, related trades and trading access "
                "before completing the issuer assessment.",
        ))
    return pending
