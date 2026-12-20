from __future__ import annotations

from datetime import datetime
import math
from typing import Literal
from zoneinfo import ZoneInfo
from pydantic import BaseModel, Field

from titan.features.market_metrics import DailyOhlcvBar, validate_ohlcv_bar
from titan.features.universe import is_ordinary_equity
from titan.schemas.sop_v3_models import (
    AssessedDecision,
    CohortType,
    DecisionBucket,
    Direction,
    PendingItem,
)

IST = ZoneInfo("Asia/Kolkata")
NSE_BSE_REGULAR_OPEN_HHMM = "09:15:00"


class MarketMoverEntry(BaseModel):
    """Validated single-session ordinary equity mover for independent Top-20 benchmarking."""

    issuer_name: str
    exchange: Literal["NSE", "BSE"]
    ticker: str
    series: str
    isin: str
    prev_close: float
    signal_bar: DailyOhlcvBar
    rvol20: float | None = None
    post_cutoff_information: bool = False
    post_cutoff_event_note: str = ""


class RankedMover(BaseModel):
    """Ranked market mover with computed daily return % and secondary diagnostic flags."""

    rank: int = Field(ge=1)
    side: Literal["Gainer", "Loser"]
    issuer_name: str
    exchange: Literal["NSE", "BSE"]
    ticker: str
    series: str
    isin: str
    prev_close: float
    close_price: float
    return_pct: float
    rvol20: float | None = None
    abs_move_ge_5pct: bool
    rvol20_ge_3: bool
    post_cutoff_information: bool = False
    post_cutoff_event_note: str = ""
    captured_headline: bool = False
    captured_expanded: bool = False
    matched_pending_ids: list[str] = Field(default_factory=list)
    matched_decision_ids: list[str] = Field(default_factory=list)


class RecallMetricSummary(BaseModel):
    """SOP-17 recall fraction & percentage; zero denominator strictly yields recall_pct=None ('N/A')."""

    label: str
    denominator: int = Field(ge=0)
    headline_hits: int = Field(ge=0)
    headline_recall_pct: float | None = None
    headline_recall_display: str
    expanded_hits: int = Field(ge=0)
    expanded_recall_pct: float | None = None
    expanded_recall_display: str


class MissedMoverCandidate(BaseModel):
    """Missed Top-20 mover queued for SOP-18 mandatory failure classification."""

    session_date: str
    side: Literal["Gainer", "Loser"]
    rank_in_top20: int
    issuer_name: str
    exchange: Literal["NSE", "BSE"]
    ticker: str
    series: str
    isin: str
    return_pct: float
    rvol20: float | None = None
    post_cutoff_information: bool = False
    post_cutoff_event_note: str = ""


class MissedMoverRecallReport(BaseModel):
    """SOP-17: Complete post-market missed-mover recall & secondary diagnostic report."""

    session_date: str
    publication_verified: bool | None = Field(default=None, strict=True)
    mover_reference_verified: bool | None = Field(default=None, strict=True)
    eligible_unique_issuers: int
    top20_gainers_recall: RecallMetricSummary
    top20_losers_recall: RecallMetricSummary
    secondary_abs_move_ge_5pct_positive: RecallMetricSummary
    secondary_abs_move_ge_5pct_negative: RecallMetricSummary
    secondary_rvol20_ge_3_positive: RecallMetricSummary
    secondary_rvol20_ge_3_negative: RecallMetricSummary
    top20_gainers: list[RankedMover] = Field(default_factory=list)
    top20_losers: list[RankedMover] = Field(default_factory=list)
    missed_top20_gainers: list[MissedMoverCandidate] = Field(default_factory=list)
    missed_top20_losers: list[MissedMoverCandidate] = Field(default_factory=list)
    late_issued_excluded_count: int = 0
    notes: list[str] = Field(default_factory=list)


def _format_recall(hits: int, denom: int) -> tuple[float | None, str]:
    """SOP-17: Zero denominator returns None and 'N/A'."""
    if denom <= 0:
        return None, "N/A (0/0)"
    pct = (hits / denom) * 100.0
    return pct, f"{hits}/{denom} ({pct:.1f}%)"


def _is_pre_open_eligible(
    decision: AssessedDecision,
    *,
    session_date: str,
    list_issued_at_ist: str | None = None,
    market_open_hhmm: str = NSE_BSE_REGULAR_OPEN_HHMM,
) -> bool:
    """
    SOP-17: Only pre-open issued decisions qualify for pre-open recall credit.
    Early cutoff alone does NOT qualify a late-issued list (CohortType.LATE or issued >= open).
    """
    if decision.cohort != CohortType.PRE_OPEN_ISSUED:
        return False

    if list_issued_at_ist:
        issued_dt = datetime.fromisoformat(list_issued_at_ist)
        if issued_dt.tzinfo is None:
            issued_dt = issued_dt.replace(tzinfo=IST)
        open_dt = datetime.fromisoformat(f"{session_date}T{market_open_hhmm}+05:30")
        if issued_dt >= open_dt:
            return False

    return True


def _build_deduplicated_movers(entries: list[MarketMoverEntry]) -> list[dict[str, object]]:
    """
    Filter to validated Indian ordinary equities and deduplicate cross-listed ISINs
    without mixing NSE and BSE prices.
    """
    by_isin: dict[str, dict[str, object]] = {}

    for item in entries:
        clean_isin = item.isin.strip().upper()
        if not is_ordinary_equity(
            exchange=item.exchange,
            series=item.series,
            isin=clean_isin,
        ):
            continue
        if not math.isfinite(item.prev_close) or item.prev_close <= 0:
            continue
        if not validate_ohlcv_bar(item.signal_bar).is_valid:
            continue
        assert item.signal_bar.close is not None and item.signal_bar.volume is not None

        ret_pct = ((item.signal_bar.close - item.prev_close) / item.prev_close) * 100.0
        traded_val = item.signal_bar.close * float(item.signal_bar.volume)

        candidate = {
            "issuer_name": item.issuer_name.strip(),
            "exchange": item.exchange,
            "ticker": item.ticker.strip().upper(),
            "series": item.series.strip().upper(),
            "isin": clean_isin,
            "prev_close": item.prev_close,
            "close_price": item.signal_bar.close,
            "return_pct": ret_pct,
            "traded_value": traded_val,
            "rvol20": item.rvol20,
            "post_cutoff_information": item.post_cutoff_information,
            "post_cutoff_event_note": item.post_cutoff_event_note.strip(),
        }

        if clean_isin not in by_isin:
            by_isin[clean_isin] = candidate
        else:
            existing = by_isin[clean_isin]
            # Prefer NSE primary listing when both exist; otherwise higher single-exchange traded value
            prefer_new = (
                item.exchange == "NSE" and existing["exchange"] != "NSE"
            ) or (
                item.exchange == existing["exchange"]
                and traded_val > float(existing["traded_value"])
            )
            if prefer_new:
                # Preserve post_cutoff flag if either exchange record carried it
                candidate["post_cutoff_information"] = bool(
                    candidate["post_cutoff_information"] or existing["post_cutoff_information"]
                )
                if not candidate["post_cutoff_event_note"] and existing["post_cutoff_event_note"]:
                    candidate["post_cutoff_event_note"] = existing["post_cutoff_event_note"]
                by_isin[clean_isin] = candidate

    return list(by_isin.values())


def evaluate_missed_mover_recall(
    *,
    session_date: str,
    market_entries: list[MarketMoverEntry],
    assessed_decisions: list[AssessedDecision],
    publication_verified: bool | None = None,
    mover_reference_verified: bool | None = None,
    pending_items: list[PendingItem] | None = None,
    list_issued_at_ist: str | None = None,
    market_open_hhmm: str = NSE_BSE_REGULAR_OPEN_HHMM,
) -> MissedMoverRecallReport:
    """
    SOP-17: Compute independent Top-20 gainers & Top-20 losers recall (Headline vs Expanded)
    and secondary diagnostics (|move| >= 5%, RVOL20 >= 3).
    """
    dated = [m for m in market_entries if m.signal_bar.session_date == session_date]
    eligible = _build_deduplicated_movers(dated)
    if len(dated) != len(market_entries) or not eligible:
        mover_reference_verified = False
    # A legacy direct caller can still inspect diagnostic matches on supplied cards.
    # Neither those matches nor stored legacy percentages prove published performance.
    diagnostic = publication_verified is None and mover_reference_verified is None and bool(assessed_decisions)
    if publication_verified is False:
        assessed_decisions, pending_items = [], []

    # Index pre-open eligible decisions by ISIN
    headline_bullish_isins: dict[str, list[str]] = {}
    headline_bearish_isins: dict[str, list[str]] = {}
    expanded_isins: dict[str, list[str]] = {}
    expanded_directions: set[tuple[str, Direction]] = set()
    late_excluded = 0

    for dec in assessed_decisions:
        if not _is_pre_open_eligible(
            dec,
            session_date=session_date,
            list_issued_at_ist=list_issued_at_ist,
            market_open_hhmm=market_open_hhmm,
        ):
            late_excluded += 1
            continue

        isin_key = dec.security.isin.strip().upper()
        if dec.bucket in (
            DecisionBucket.HEADLINE,
            DecisionBucket.FLAGGED,
            DecisionBucket.DEVELOPING_RESTRICTION,
        ):
            expanded_isins.setdefault(isin_key, []).append(dec.decision_id)
            expanded_directions.add((isin_key, dec.direction))

        if dec.bucket == DecisionBucket.HEADLINE:
            if dec.direction == Direction.BULLISH:
                headline_bullish_isins.setdefault(isin_key, []).append(dec.decision_id)
            elif dec.direction == Direction.BEARISH:
                headline_bearish_isins.setdefault(isin_key, []).append(dec.decision_id)

    # Preserve Pending matches as discovery evidence without directional credit.
    list_is_late = False
    if list_issued_at_ist:
        issued_dt = datetime.fromisoformat(list_issued_at_ist)
        if issued_dt.tzinfo is None:
            issued_dt = issued_dt.replace(tzinfo=IST)
        open_dt = datetime.fromisoformat(f"{session_date}T{market_open_hhmm}+05:30")
        list_is_late = issued_dt >= open_dt

    if list_is_late or (publication_verified is True and not expanded_isins):
        publication_verified = False
    scoreable = publication_verified is True and mover_reference_verified is True
    pending_by_isin = {}
    if not list_is_late and list_issued_at_ist:
        for pend in (pending_items or []):
            if pend.is_consequential and pend.security.isin and pend.security.identity_state == "Verified":
                pending_by_isin.setdefault(pend.security.isin.strip().upper(), []).append(pend.pending_id)

    # Sort positive gainers (> 0) and negative losers (< 0) independently
    positives = sorted(
        [m for m in eligible if float(m["return_pct"]) > 0.0],
        key=lambda x: (-float(x["return_pct"]), str(x["ticker"])),
    )
    negatives = sorted(
        [m for m in eligible if float(m["return_pct"]) < 0.0],
        key=lambda x: (float(x["return_pct"]), str(x["ticker"])),
    )

    def _to_ranked_list(
        subset: list[dict[str, object]],
        side: Literal["Gainer", "Loser"],
    ) -> list[RankedMover]:
        ranked: list[RankedMover] = []
        head_map = headline_bullish_isins if side == "Gainer" else headline_bearish_isins
        for idx, m in enumerate(subset, start=1):
            isin_k = str(m["isin"])
            ret_val = float(m["return_pct"])
            rvol_val = float(m["rvol20"]) if m["rvol20"] is not None else None
            h_ids = head_map.get(isin_k, [])
            e_ids = expanded_isins.get(isin_k, [])
            all_ids = list(dict.fromkeys(h_ids + e_ids))
            ranked.append(
                RankedMover(
                    rank=idx,
                    side=side,
                    issuer_name=str(m["issuer_name"]),
                    exchange=m["exchange"],  # type: ignore[arg-type]
                    ticker=str(m["ticker"]),
                    series=str(m["series"]),
                    isin=isin_k,
                    prev_close=float(m["prev_close"]),
                    close_price=float(m["close_price"]),
                    return_pct=ret_val,
                    rvol20=rvol_val,
                    abs_move_ge_5pct=(abs(ret_val) >= 5.0),
                    rvol20_ge_3=(rvol_val is not None and rvol_val >= 3.0),
                    post_cutoff_information=bool(m["post_cutoff_information"]),
                    post_cutoff_event_note=str(m["post_cutoff_event_note"]),
                    captured_headline=(len(h_ids) > 0),
                    captured_expanded=(isin_k, Direction.BULLISH if side == "Gainer" else Direction.BEARISH)
                        in expanded_directions,
                    matched_pending_ids=pending_by_isin.get(isin_k, []),
                    matched_decision_ids=all_ids,
                )
            )
        return ranked

    ranked_pos_all = _to_ranked_list(positives, "Gainer")
    ranked_neg_all = _to_ranked_list(negatives, "Loser")

    top20_gainers = ranked_pos_all[:20]
    top20_losers = ranked_neg_all[:20]

    def _summarize(label: str, items: list[RankedMover]) -> RecallMetricSummary:
        denom = len(items)
        h_hits = sum(1 for x in items if x.captured_headline)
        e_hits = sum(1 for x in items if x.captured_expanded)
        h_pct, h_disp = _format_recall(h_hits, denom)
        e_pct, e_disp = _format_recall(e_hits, denom)
        if not scoreable and denom:
            h_pct = e_pct = None
            h_disp = e_disp = ("N/A (no unique verified pre-open publication)" if publication_verified is not True
                               else "N/A (unverified mover reference)")
        return RecallMetricSummary(
            label=label,
            denominator=denom,
            headline_hits=h_hits,
            headline_recall_pct=h_pct,
            headline_recall_display=h_disp,
            expanded_hits=e_hits,
            expanded_recall_pct=e_pct,
            expanded_recall_display=e_disp,
        )

    top20_g_sum = _summarize("Top-20 Gainers", top20_gainers)
    top20_l_sum = _summarize("Top-20 Losers", top20_losers)

    sec_pos_5 = _summarize(
        "Secondary: Positive Movers >= +5.0%",
        [x for x in ranked_pos_all if x.abs_move_ge_5pct],
    )
    sec_neg_5 = _summarize(
        "Secondary: Negative Movers <= -5.0%",
        [x for x in ranked_neg_all if x.abs_move_ge_5pct],
    )
    sec_pos_rvol = _summarize(
        "Secondary: Positive Movers with RVOL20 >= 3.0",
        [x for x in ranked_pos_all if x.rvol20_ge_3],
    )
    sec_neg_rvol = _summarize(
        "Secondary: Negative Movers with RVOL20 >= 3.0",
        [x for x in ranked_neg_all if x.rvol20_ge_3],
    )

    missed_gainers = [
        MissedMoverCandidate(
            session_date=session_date,
            side="Gainer",
            rank_in_top20=x.rank,
            issuer_name=x.issuer_name,
            exchange=x.exchange,
            ticker=x.ticker,
            series=x.series,
            isin=x.isin,
            return_pct=x.return_pct,
            rvol20=x.rvol20,
            post_cutoff_information=x.post_cutoff_information,
            post_cutoff_event_note=x.post_cutoff_event_note,
        )
        for x in top20_gainers
        if not x.matched_decision_ids
    ]
    missed_losers = [
        MissedMoverCandidate(
            session_date=session_date,
            side="Loser",
            rank_in_top20=x.rank,
            issuer_name=x.issuer_name,
            exchange=x.exchange,
            ticker=x.ticker,
            series=x.series,
            isin=x.isin,
            return_pct=x.return_pct,
            rvol20=x.rvol20,
            post_cutoff_information=x.post_cutoff_information,
            post_cutoff_event_note=x.post_cutoff_event_note,
        )
        for x in top20_losers
        if not x.matched_decision_ids
    ]

    notes: list[str] = [
        "SOP-17: Post-cutoff intraday movers remain inside the Top-20 denominator and are flagged for SOP-18 attribution."
    ]
    if late_excluded > 0 or list_is_late:
        notes.append(
            f"SOP-17: {late_excluded} late-issued decision(s) excluded from pre-open recall credit (early cutoff alone never qualifies a late-issued list)."
        )

    if not scoreable:
        notes.append("Mover rows retained for review. Published recall and missed-call attribution are unavailable.")
    return MissedMoverRecallReport(
        publication_verified=publication_verified, mover_reference_verified=mover_reference_verified,
        session_date=session_date,
        eligible_unique_issuers=len(eligible),
        top20_gainers_recall=top20_g_sum,
        top20_losers_recall=top20_l_sum,
        secondary_abs_move_ge_5pct_positive=sec_pos_5,
        secondary_abs_move_ge_5pct_negative=sec_neg_5,
        secondary_rvol20_ge_3_positive=sec_pos_rvol,
        secondary_rvol20_ge_3_negative=sec_neg_rvol,
        top20_gainers=top20_gainers,
        top20_losers=top20_losers,
        missed_top20_gainers=missed_gainers if scoreable or diagnostic else [],
        missed_top20_losers=missed_losers if scoreable or diagnostic else [],
        late_issued_excluded_count=late_excluded,
        notes=notes,
    )
