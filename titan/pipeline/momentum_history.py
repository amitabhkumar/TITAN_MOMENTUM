"""Read dated, point-in-time EOD evidence for the independent momentum scan."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from titan.common.calendar_gate import IST, _load_calendar_year_metadata, load_exchange_calendar, previous_trading_day
from titan.features.market_metrics import DailyOhlcvBar, _adjusted_bar, validate_ohlcv_bar
from titan.features.universe import classify_equity_segment, is_ordinary_equity
from titan.ingest.bse_bhavcopy import csv_bytes, parse_bse_udiff_bhavcopy
from titan.ingest.nse_market_data import parse_equity_delivery_csv
from titan.ingest.reference_data import populate_universe_from_equity_l
from titan.pipeline.staged_loader import StagedSessionData
from titan.schemas.sop_v3_models import SecurityIdentifier


@dataclass
class MomentumListing:
    security: SecurityIdentifier
    signal: DailyOhlcvBar
    prior: list[DailyOhlcvBar]
    prev_close: float | None
    adjustment_verified: bool


@dataclass
class MomentumHistory:
    signal_session: str
    listings: list[MomentumListing] = field(default_factory=list)
    gaps: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)


def _json(path: Path) -> dict:
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} is not a source receipt")
    return value


def _source(path: Path, cutoff: datetime, root: Path, result: MomentumHistory, feed: str) -> bytes:
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if path.parent.name == "reference_data":
        summary = _json(path.parent / "fetch_reference_data_summary.json")
        record = summary["fetches"][feed]
        if record.get("status") != "ok":
            raise ValueError(f"{feed} acquisition failed")
        started = datetime.fromisoformat(summary["generated_at_ist"])
        received = datetime.fromisoformat(_json(path.parent.parent / "ingest_summary.json")["finished_at_ist"])
        ref_day = date.fromisoformat(path.parent.parent.name)
        if (started.tzinfo is None or received.tzinfo is None or started > received
                or started.astimezone(IST).date() != ref_day):
            raise ValueError(f"{feed} has invalid receipt times")
    else:
        summary = _json(path.parent / "manifest.json")
        received = datetime.fromisoformat(summary["finished_at"])
        if feed == "bse":
            record = summary
            if record.get("status") != "VALIDATED_DOWNLOAD":
                raise ValueError("BSE acquisition failed")
        else:
            record = next((r for r in summary["datasets"] if r.get("file") == path.name), {})
            if record.get("status") != "VALIDATED_DATED_CSV":
                raise ValueError("NSE acquisition failed")
    if record.get("sha256") != digest or (record.get("file") or record.get("filename")) != path.name:
        raise ValueError(f"{feed} receipt differs from staged file")
    if received.tzinfo is None or received > cutoff:
        raise ValueError(f"{feed} unavailable at cutoff")
    result.sources.append(f"{path.relative_to(root)} sha256={digest}")
    return raw


def _csv(raw: bytes):
    return csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))


def _normal_day(day: date, holidays: dict, specials: set) -> bool:
    return day.weekday() < 5 and day.isoformat() not in holidays and day.isoformat() not in specials


def _daily(folder: Path, day: date, exchange: str, cutoff: datetime, root: Path,
           result: MomentumHistory, reference: Path, nse_isins: set[str]):
    """Return unambiguous, validated bars keyed by listing; preserve ISIN and series across history."""
    rows = {}
    ambiguous = set()
    known_isins = defaultdict(set)
    bse_unknown = 0
    if exchange == "NSE":
        master = _source(reference / "EQUITY_L.csv", cutoff, root, result, "equity_l")
        registry = populate_universe_from_equity_l(master)
        symbols = defaultdict(list)
        for isin, listings in registry._by_isin.items():
            nse_isins.add(isin)
            for rec in listings:
                symbols[rec.security.ticker, rec.security.series].append(rec.security)
        path = folder / "nse_market_data" / f"sec_bhavdata_full_{day:%d%m%Y}.csv"
        data = parse_equity_delivery_csv(_source(path, cutoff, root, result, "nse"))
    else:
        path = folder / "bse_bhavcopy" / f"BhavCopy_BSE_CM_0_0_0_{day:%Y%m%d}_F_0000.csv"
        raw = csv_bytes(_source(path, cutoff, root, result, "bse"))
        data = parse_bse_udiff_bhavcopy(raw)
        # The shared OHLCV parser intentionally defaults a missing group to X. Membership requires raw evidence.
        bse_metadata = iter(_csv(raw))
    if not data or any(row.session_date != day.isoformat() for row in data):
        raise ValueError(f"{exchange} empty or mixed-date file")
    for row in data:
        if exchange == "NSE":
            matches = symbols.get((row.symbol, row.series), [])
            if len(matches) != 1:
                continue
            sec = matches[0]
            bar = row.bar.model_copy(update={"deliverable_qty": row.delivery_qty})
        else:
            meta = next(bse_metadata)
            kind = (meta.get("FinInstrmTp") or "").strip().upper()
            group = (meta.get("SctySrs") or "").strip()
            if (meta.get("Src") or "").strip() != "BSE" or (meta.get("Sgmt") or "").strip() != "CM":
                raise ValueError("BSE file has unexpected exchange/segment")
            if not kind or not group:
                bse_unknown += 1
                continue
            if kind != "STK" or not row.scrip_code:
                continue
            if not is_ordinary_equity(exchange="BSE", series=row.series, isin=row.isin):
                continue
            sec = SecurityIdentifier(
                exchange="BSE", ticker=row.scrip_code, issuer_name=row.issuer_name,
                series=row.series, isin=row.isin,
                segment=classify_equity_segment(exchange="BSE", series=row.series,
                    # With no usable NSE reference retain the BSE board/group, without asserting BSE-only status.
                    has_nse_listing=not nse_isins or row.isin in nse_isins, has_bse_listing=True),
            )
            bar = row.bar
        key = (sec.exchange, sec.ticker, sec.series, sec.isin)
        known_isins[key[:3]].add(sec.isin)
        if not row.validation.is_valid or not validate_ohlcv_bar(bar).is_valid:
            continue
        value = (sec, bar, row.prev_close)
        if key in rows and rows[key] != value:
            ambiguous.add(key)
        rows[key] = value
    ambiguous.update(k for k in rows if len(known_isins[k[:3]]) != 1)
    for key in ambiguous:
        del rows[key]
    if ambiguous:
        result.gaps.append(f"{day} {exchange}: {len(ambiguous)} conflicting listing rows")
    if bse_unknown:
        result.gaps.append(f"{day} BSE: {bse_unknown} rows missing instrument type or group")
    return rows


def _ca(staged: StagedSessionData, cutoff: datetime, root: Path, result: MomentumHistory):
    """Verified NSE receipt covers splits/bonuses/rights in the collector's actual query window."""
    reference = staged.staging_dir / "reference_data"
    path = reference / f"ca_feed_{date.fromisoformat(staged.session_date):%d%m%Y}.csv"
    events = defaultdict(list)
    try:
        raw = _source(path, cutoff, root, result, "ca_feed")
        rec = _json(reference / "fetch_reference_data_summary.json")["fetches"]["ca_feed"]
        source = urlparse(rec["source_url"])
        if source.hostname != "www.nseindia.com" or source.path != "/api/corporates-corporateActions":
            raise ValueError("unverified corporate-action source")
        query = parse_qs(source.query)
        start, end = [datetime.strptime(query[k][0], "%d-%m-%Y").date() for k in ("from_date", "to_date")]
        reader = _csv(raw)
        needed = {"symbol", "isin", "ca_type", "ex_date", "price_factor", "needs_manual_review"}
        if not needed.issubset(reader.fieldnames or []):
            raise ValueError("corporate-action columns missing")
        for row in reader:
            ex = date.fromisoformat(row["ex_date"])
            if ex > date.fromisoformat(result.signal_session):
                continue
            factor = None
            if (row["ca_type"] in {"split", "bonus"} and row["needs_manual_review"].lower() == "false"
                    and not re.search(r"scheme|preference|\b(?:ncrps|ocrps|crps)\b|debenture|warrant",
                                      row.get("purpose", ""), re.I)):
                val = float(row["price_factor"] or 0)
                if math.isfinite(val) and val > 0:
                    factor = val
            key = row["isin"].strip().upper() or row["symbol"].strip().upper()
            events[key].append((ex, factor))
        result.gaps.append(
            "Adjustment evidence is limited to the dated NSE equity corporate-action feed; "
            "BSE-only issuers and capital actions outside that feed lack full adjustment coverage."
        )
        return start, end, events
    except (OSError, LookupError, TypeError, ValueError):
        result.gaps.append("NSE corporate-action coverage unavailable at cutoff; raw comparisons unverified")
        return None, None, events


def read_momentum_history(staged: StagedSessionData, *, cutoff: datetime) -> MomentumHistory:
    if cutoff.tzinfo is None:
        raise ValueError("Momentum evidence requires a timezone-aware cutoff")
    day = date.fromisoformat(staged.session_date)
    morning = staged.staging_dir.parent.name == "ingest-morning"
    signal_day = date.fromisoformat(previous_trading_day(day.isoformat())) if morning else day
    result = MomentumHistory(signal_day.isoformat())
    holidays, specials, _ = load_exchange_calendar()
    covered, provisional = _load_calendar_year_metadata()
    calendar_years = covered - provisional
    if (signal_day.year not in calendar_years or not _normal_day(signal_day, holidays, specials)
            or cutoff < datetime.combine(signal_day, time(15, 30), IST)):
        result.gaps.append(f"{signal_day}: no completed normal signal session at cutoff")
        return result

    root = staged.staging_dir.parent.parent
    eod = root / "ingest-eod"
    start, end, actions = _ca(staged, cutoff, root, result)
    open_exchanges = {"NSE", "BSE"}
    active = {}
    newer_close = {}
    cumulative = {}
    truncated = defaultdict(int)
    next_day = signal_day
    for offset in range(51):
        day = next_day
        reference = eod / day.isoformat() / "reference_data"
        nse_isins = set()
        daily = {}
        for exchange in ("NSE", "BSE"):
            if exchange not in open_exchanges:
                continue
            try:
                daily.update(_daily(eod / day.isoformat(), day, exchange, cutoff, root,
                                    result, reference, nse_isins))
            except (OSError, LookupError, TypeError, ValueError, OverflowError) as exc:
                reason = f"missing {Path(exc.filename).name}" if isinstance(exc, FileNotFoundError) else str(exc)
                result.gaps.append(f"{day} {exchange}: {reason}")
                open_exchanges.remove(exchange)
        if offset == 0:
            by_isin = defaultdict(list)
            for key in daily:
                by_isin[key[-1]].append(key)
            for isin, keys in by_isin.items():
                nse = [k for k in keys if k[0] == "NSE"]
                candidates = [k for k in nse if k[2] == "EQ"] or nse or keys
                if len(candidates) != 1:
                    result.gaps.append(f"{day} {isin}: ambiguous primary listing")
                    continue
                key = candidates[0]
                sec, bar, prev = daily[key]
                verified = bool(start and start <= day <= end and isin in nse_isins)
                prev = prev if prev and math.isfinite(prev) and prev > 0 else None
                listing = MomentumListing(sec, bar, [], prev, verified)
                if any(ex == day for ex, _ in actions[isin] + actions[sec.ticker]):
                    # Validate the comparable previous close on the actual previous bar below.
                    listing.prev_close = None
                result.listings.append(listing)
                active[key] = listing
                newer_close[key] = prev
                cumulative[key] = 1.0
        else:
            for key, listing in list(active.items()):
                if key not in daily:
                    truncated["listing absent, ineligible or invalid on prior session"] += 1
                    del active[key]
                    continue
                sec, bar, prev = daily[key]
                factor = 1.0
                if listing.adjustment_verified:
                    if day < start:
                        truncated["corporate-action coverage boundary"] += 1
                        del active[key]
                        continue
                    transition = [f for event, f in actions[sec.isin] + actions[sec.ticker]
                                  if day < event <= newer_day]
                    if None in transition:
                        truncated["unverified corporate action"] += 1
                        del active[key]
                        continue
                    factor = math.prod(transition)
                expected = newer_close[key]
                # Exchanges can report the previous close on its own basis or restate it on ex-date.
                if not expected or not any(math.isclose(expected, c, rel_tol=1e-7, abs_tol=.005)
                                           for c in (bar.close, bar.close * factor)):
                    truncated["previous-close basis mismatch"] += 1
                    if not listing.prior:
                        listing.prev_close = None
                    del active[key]
                    continue
                cumulative[key] *= factor
                try:
                    if not math.isfinite(cumulative[key]) or cumulative[key] <= 0:
                        raise ValueError("non-finite adjustment")
                    adjusted = _adjusted_bar(bar.model_copy(update={"corporate_action_adj_factor": cumulative[key]}))
                    if not validate_ohlcv_bar(adjusted).is_valid:
                        raise ValueError("invalid adjusted bar")
                except (OverflowError, ValueError):
                    truncated["invalid corporate-action factor"] += 1
                    del active[key]
                    continue
                listing.prior.append(adjusted)
                newer_close[key] = prev
        if not active:
            break
        newer_day = day
        next_day = day - timedelta(days=1)
        while not _normal_day(next_day, holidays, specials):
            next_day -= timedelta(days=1)
        if next_day.year not in calendar_years:
            result.gaps.append(f"No verified calendar for {next_day.year}")
            break
    for listing in result.listings:
        listing.prior.reverse()
        if listing.prior:
            listing.prev_close = listing.prior[-1].close
    unverified_bse = sum(s.security.exchange == "BSE" and not s.adjustment_verified for s in result.listings)
    if unverified_bse:
        result.gaps.append(f"BSE listings without verified corporate-action coverage: {unverified_bse}")
    result.gaps.extend(f"{reason}: {count} listing(s)" for reason, count in sorted(truncated.items()))
    return result
