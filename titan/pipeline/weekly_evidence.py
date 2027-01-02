"""Compact, forward-only weekly evidence. Input authority is the authenticated
Drive frozen index, never a local staging filename, a cutoff or a PDF filename.
"""
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from math import isfinite
from typing import Literal
import re

from pydantic import AwareDatetime, BaseModel, Field

from titan.common.calendar_gate import (IST, MODE_CUTOFF_TIMES, load_exchange_calendar,
                                        next_trading_day, previous_trading_day)
from titan.features.market_metrics import validate_ohlcv_bar
from titan.pipeline.weekly import SameCutoffRvol20Baseline
from titan.schemas.sop_v3_models import JsonFreezeState, PdfDeliveryState, RunMode

EV = RunMode.EVENING_DISCOVERY
AM = RunMode.MORNING_SCAN


def _require(ok):
    if not ok:
        raise ValueError("Unverified historical evidence")


def _instant(stamp):
    dt = datetime.fromisoformat(stamp)
    _require(dt.utcoffset() is not None)
    return dt.astimezone(IST)


def _record(history, day, mode, as_of):
    prefix = f"TITAN_V3.0_{day}_{mode.value}_"
    _require(history and not any(s.startswith(prefix) for s in history.unindexed))
    rows = [r for r in history.freeze_records if r.artifact_basename.startswith(prefix)]
    _require(len(rows) == 1)
    rec = rows[0]
    info = rec.weekly_evidence
    _require(rec.artifact_basename not in history.unknown_json
             and rec.json_state == JsonFreezeState.VERIFIED and rec.durably_frozen
             and rec.json_file_id and re.fullmatch("[0-9a-f]{64}", rec.json_sha256)
             and info and info["version"] == 1 and info["name"] == rec.artifact_basename)
    seen = _instant(info["cutoff"])
    _require(str(seen.date()) == day and seen <= _instant(day + "T" + MODE_CUTOFF_TIMES[mode])
             and seen <= _instant(rec.issued_at_ist) <= _instant(rec.verified_at_ist) <= as_of)
    return rec


def _baseline(history, target, as_of):
    day = previous_trading_day(target)
    source = _record(history, day, EV, as_of)
    base = SameCutoffRvol20Baseline.model_validate(source.weekly_evidence["baseline"])
    picks = base.top5_positive + base.top5_negative
    _require(base.session_date == target and base.baseline_id == "BASE-RVOL20-" + target
             and next_trading_day(day) == target and not base.turnover_tie_holds
             and _instant(base.created_at_ist) == _instant(source.weekly_evidence["cutoff"])
             and _instant(base.cutoff_time_ist) == _instant(target + "T" + MODE_CUTOFF_TIMES[AM])
             and _instant(source.verified_at_ist) <= _instant(base.cutoff_time_ist)
             and picks and len({p.isin for p in picks}) == len(picks))
    for sign, group in [(1, base.top5_positive), (-1, base.top5_negative)]:
        for rank, p in enumerate(group, 1):
            _require(p.rank == rank and p.prior_return_pct * sign > 0 and isfinite(p.prior_return_pct)
                     and p.side == ("Positive" if sign == 1 else "Negative")
                     and p.implied_direction.value == ("Bullish" if sign == 1 else "Bearish")
                     and isfinite(p.rvol20) and p.rvol20 > 0 and p.realized_daily_return_pct is None
                     and p.realized_signed_return_pct is None)
    return source, base


_BAD = (KeyError, IndexError, TypeError, ValueError, AttributeError, OverflowError, OSError)


def _realizations(history, day, as_of, entries):
    """Only the prior, already frozen picks can be matched against current bars."""
    try:
        source, base = _baseline(history, day, as_of)
    except _BAD:
        return None
    by_listing = defaultdict(list)
    for row in entries:
        if row.signal_bar.session_date == day:
            by_listing[(row.exchange, row.series, row.ticker, row.isin)].append(row)
    prices = {}
    for p in base.top5_positive + base.top5_negative:
        matches = by_listing[(p.exchange, p.series, p.ticker, p.isin)]
        if len(matches) == 1:
            row = matches[0]
            if (validate_ohlcv_bar(row.signal_bar).is_valid and isfinite(row.prev_close)
                    and row.prev_close > 0 and row.signal_bar.close and row.signal_bar.close > 0):
                prices[p.isin] = [row.prev_close, row.signal_bar.close]
    return {"source_sha256": source.json_sha256, "prices": prices}


def capture(*, name, gate, mode, cutoff, history, triage, baseline, entries, screen, two_venues):
    """Freeze compact evidence in the same JSON as the original report, before readback.
    Missing or partial prices cannot silently become an independent full-market comparison.
    """
    day = gate.session_date
    if (mode not in (AM, EV) or not gate.is_trading_day or gate.is_special_session
            or str(cutoff.astimezone(IST).date()) != day):
        return None
    cards = []
    if triage:
        for group, selected in [("Headline", triage.headline_decisions), ("Flagged", triage.flagged_decisions)]:
            cards.extend([c.decision_id, c.security.isin, c.direction.value, group]
                         for c in selected if c.bucket.value == group)
    data = dict(version=1, name=name, cutoff=cutoff.isoformat(), cards=cards)
    if mode == EV:
        if baseline is not None and two_venues:
            data["baseline"] = baseline.model_dump(mode="json")
        if screen and screen.session_date == day and screen.eligible_unique_issuers > 0 and two_venues:
            data["independent"] = dict(eligible=screen.eligible_unique_issuers,
                                       gainers=[r.isin for r in screen.top20_gainers],
                                       losers=[r.isin for r in screen.top20_losers])
            data["realized"] = _realizations(history, day, cutoff, entries)
    return data


@dataclass(frozen=True)
class Hits:
    denominator: int
    headline_hits: int
    expanded_hits: int


@dataclass(frozen=True)
class VerifiedRecall:
    session_date: str
    top20_gainers_recall: Hits
    top20_losers_recall: Hits
    recall_available: bool = True


class PostedDecisions(BaseModel):
    """Trusted adapter output, never parsed from an unverified staging/digest file.

    Caller must retrieve the actual published assistant response plus original
    saved decisions, verify the ordered list and directions match, and resolve
    the linked Python evidence ID/hash. A late PDF does not change this time.
    """
    source_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    decision_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    evidence_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    response_id: str = Field(min_length=1)
    published_at: AwareDatetime
    session_date: str
    mode: RunMode
    cards: list[tuple[str, str, Literal["Bullish", "Bearish", "Uncertain"],
                      Literal["Headline", "Flagged"]]] = Field(min_length=1, max_length=10)


def _recall(history, day, as_of, close, mode, fetch_verified_list):
    # A verified chat list outranks delivery metadata. The sole alternative
    # evidence here is a response proven to contain the exact report link.
    # Never infer timing from a PDF, draft, cohort hint or freeze timestamp.
    stamp = day if mode == AM else previous_trading_day(day)
    rec = _record(history, stamp, mode, as_of)
    issued = fetch_verified_list(day, mode, rec.json_sha256) if callable(fetch_verified_list) else None
    if issued is not None:
        _require(isinstance(issued, PostedDecisions) and issued.source_sha256 == rec.json_sha256
                 and issued.session_date == day and issued.mode == mode)
        cards = issued.cards
        kind = "POSTED_DECISIONS"
        receipt = issued
    else:
        receipt = history.publications[rec.artifact_basename]
        _require(rec.pdf_state == PdfDeliveryState.LINKED and rec.pdf_file_id and receipt.pdf_link
                 and rec.pdf_link == receipt.pdf_link and receipt.response_id
                 and rec.artifact_basename not in history.unknown_pdf)
        cards = rec.weekly_evidence["cards"]
        kind = "POSTED_EXACT_REPORT"
    _require(_instant(rec.verified_at_ist) <= receipt.published_at < _instant(day + "T09:15:00+05:30"))
    _require(cards and len({c[0] for c in cards}) == len(cards)
             and all(c[0].strip() and re.fullmatch("INE[A-Z0-9]{8}[0-9]", c[1]) for c in cards)
             and all(sum(c[3] == bucket for c in cards) <= 5 for bucket in ("Headline", "Flagged")))
    mover = close.weekly_evidence["independent"]
    all_ids = mover["gainers"] + mover["losers"]
    _require(len(set(all_ids)) == len(all_ids) <= mover["eligible"]
             and all(isinstance(i, str) and re.fullmatch("INE[A-Z0-9]{8}[0-9]", i) for i in all_ids))

    def hits(ids, direction):
        _require(len(ids) <= 20)
        names = {isin for _, isin, d, bucket in cards if d == direction and bucket == "Headline"}
        expanded = {isin for _, isin, d, bucket in cards if d == direction and bucket in ("Headline", "Flagged")}
        return Hits(len(ids), len(names.intersection(ids)), len(expanded.intersection(ids)))

    report = VerifiedRecall(day, hits(mover["gainers"], "Bullish"), hits(mover["losers"], "Bearish"))
    return report, dict(kind=kind, source_sha256=rec.json_sha256, response_id=receipt.response_id,
                        evidence_sha256=receipt.evidence_sha256, published_at=receipt.published_at.isoformat(),
                        decisions_sha256=issued.decision_sha256 if issued else rec.json_sha256)


def _settle(history, day, as_of, close):
    source, base = _baseline(history, day, as_of)
    actual = close.weekly_evidence["realized"]
    _require(actual["source_sha256"] == source.json_sha256)
    for p in base.top5_positive + base.top5_negative:
        previous, final = actual["prices"][p.isin]
        _require(all(isfinite(x) and x > 0 for x in (previous, final)))
        raw = (final / previous - 1) * 100
        _require(isfinite(raw))
        p.realized_daily_return_pct = raw
        p.realized_signed_return_pct = raw if p.side == "Positive" else -raw
    return base


def weekly_inputs(history, week_start, saturday, as_of, outcome_days, *, fetch_verified_list=None):
    """Keep verified days and disclose every gap. Morning and prior trading-evening
    are separate cohorts. Never pool their hits or count an unavailable day as zero.
    """
    anchors = [week_start] + [d for d in outcome_days if d < saturday]
    if history:
        anchors += [r.artifact_basename[11:21] for r in history.freeze_records]
        anchors += [n[11:21] for n in history.unindexed if n.startswith("TITAN_V3.0_")]
    holidays, special, _ = load_exchange_calendar()
    start, stop = date.fromisoformat(week_start), date.fromisoformat(saturday)
    for anchor in anchors:
        try:
            start = min(start, date.fromisoformat(anchor))
        except (TypeError, ValueError):
            continue
    bases, recalls, audit = [], [], {}
    for i in range((stop - start).days):
        current = start + timedelta(days=i)
        day = str(current)
        if (current.weekday() >= 5 or day in holidays) and day not in special:
            continue
        item = audit[day] = dict(baseline="UNAVAILABLE", morning="UNVERIFIED", evening="UNVERIFIED")
        try:
            _require(day not in special and history and history.target_date == saturday)
            close = _record(history, day, EV, as_of)
            _require(_instant(close.weekly_evidence["cutoff"]) >= _instant(day + "T15:30:00+05:30"))
            item["source"] = close.json_sha256
            item["screen"] = close.weekly_evidence.get("independent")
            _require(item["screen"])
        except _BAD:
            item["reason"] = "No unique verified ordinary-session evening screen."
            continue
        try:
            base = _settle(history, day, as_of, close)
            bases.append(base)
            item["baseline"] = dict(positive=[p.realized_signed_return_pct for p in base.top5_positive],
                                    negative=[p.realized_signed_return_pct for p in base.top5_negative])
        except _BAD:
            item["baseline"] = "Missing or inconsistent pre-open baseline or comparable close."
        for key, mode in (("morning", AM), ("evening", EV)):
            try:
                scored, proof = _recall(history, day, as_of, close, mode, fetch_verified_list)
                item[key] = dict(publication=proof, gainers=vars(scored.top20_gainers_recall),
                                 losers=vars(scored.top20_losers_recall))
                if mode == AM:
                    recalls.append(scored)
            except _BAD:
                pass
    return bases or None, recalls or None, audit
