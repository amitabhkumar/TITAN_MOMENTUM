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
from zipfile import BadZipFile

from titan.common.nse_sources import corporate_action_source
from titan.common.calendar_gate import IST, _load_calendar_year_metadata, load_exchange_calendar, previous_trading_day
from titan.features.market_metrics import DailyOhlcvBar, _adjusted_bar, validate_ohlcv_bar
from titan.features.universe import classify_equity_segment, is_ordinary_equity
from titan.ingest.bse_bhavcopy import csv_bytes, parse_bse_udiff_bhavcopy
from titan.ingest.nse_market_data import parse_equity_delivery_csv
from titan.ingest.reference_data import populate_universe_from_equity_l, parse_ca_purpose
from titan.pipeline.staged_loader import StagedSessionData
from titan.pipeline.scan_validation import SourceBook
from titan.schemas.sop_v3_models import SecurityIdentifier
from titan.storage.eod_history import session_window
from titan.storage import nse_dated_history
from titan.storage.nse_historical_identity import identity_master, udiff_name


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
    reference: SourceBook | None = None
    unmatched: set[tuple[str, str]] = field(default_factory=set)
    gaps: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)
    reported_values: dict = field(default_factory=dict)
    annual_dates: list[date] = field(default_factory=list)
    bse_terms: dict = field(default_factory=dict)


@dataclass
class _Evidence:
    session: date | None = None
    turnover: dict = field(default_factory=dict)
    sources: list[str] = field(default_factory=list)
    hashes: dict[str, str] = field(default_factory=dict)
    gaps: list[str] = field(default_factory=list)
    received: datetime | None = None
    unmatched: set[tuple[str, str]] = field(default_factory=set)


_READ_ERRORS = (OSError, LookupError, TypeError, ValueError, OverflowError, csv.Error, AttributeError, BadZipFile)


def _verified_copy(raw_dir: Path, archived_dir: Path | None, result: MomentumHistory, read, conflict_at=None):
    """Select one complete source as of cutoff. No files are borrowed between copies."""
    folders = [raw_dir]
    if archived_dir is not None and archived_dir.is_dir():
        folders = [folder for folder in (raw_dir, archived_dir) if folder.is_dir()]
    valid = []
    failures = []
    for folder in folders:
        evidence = _Evidence()
        try:
            value = read(folder, evidence)
        except _READ_ERRORS as exc:
            reason = f"missing {Path(exc.filename).name}" if isinstance(exc, FileNotFoundError) else str(exc)
            failures.append(f"{folder.parent.name}/{folder.name}: {reason}")
            continue
        valid.append((evidence, value))
    if not valid:
        raise ValueError(", ".join(failures))
    valid.sort(key=lambda candidate: candidate[0].received, reverse=True)
    evidence, value = valid[0]
    if conflict_at is not None and evidence.received <= conflict_at:
        raise ValueError(f"conflicting archive revisions at {conflict_at.isoformat()}")
    if len(valid) == 2 and evidence.received == valid[1][0].received:
        other, other_value = valid[1]
        if evidence.hashes != other.hashes or value != other_value:
            raise ValueError("conflicting verified copies at the same acquisition time")
    for key, (day, rupees) in evidence.turnover.items():
        series = result.reported_values.setdefault(key, {})
        if len(series) < 21:
            series[day] = rupees
    result.sources.extend(evidence.sources)
    result.gaps.extend(evidence.gaps)
    if (str(evidence.session) if evidence.session else raw_dir.name) == result.signal_session:
        result.unmatched.update(evidence.unmatched)
    result.gaps.extend(failures)
    return value


def _json(path: Path) -> dict:
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} is not a source receipt")
    return value


def _source(path: Path, cutoff: datetime, root: Path, result: _Evidence, feed: str) -> bytes:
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
        day = date.fromisoformat(path.parent.parent.name)
        if (received.tzinfo is None or received < datetime.combine(day, time(15, 30), IST)
                or summary.get("report_date", str(day)) != str(day)):
            raise ValueError(f"{feed} has invalid EOD receipt date/time")
        if feed == "bse":
            record = summary
            if record.get("status") != "VALIDATED_DOWNLOAD":
                raise ValueError("BSE acquisition failed")
        else:
            matches = [r for r in summary["datasets"] if isinstance(r, dict) and r.get("file") == path.name]
            if len(matches) != 1:
                raise ValueError("missing or conflicting NSE acquisition receipts")
            record = matches[0]
            if record.get("status") != "VALIDATED_DATED_CSV":
                raise ValueError("NSE acquisition failed")
    if record.get("sha256") != digest or (record.get("file") or record.get("filename")) != path.name:
        raise ValueError(f"{feed} receipt differs from staged file")
    if received.tzinfo is None or received > cutoff:
        raise ValueError(f"{feed} unavailable at cutoff")
    result.hashes[feed] = digest
    result.received = max(result.received, received) if result.received is not None else received
    source_path = path.relative_to(root) if path.is_relative_to(root) else path.relative_to(root.parent)
    result.sources.append(f"{source_path} sha256={digest}")
    return raw


def _csv(raw: bytes):
    return csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))


def _normal_day(day: date, holidays: dict, specials: set) -> bool:
    return day.weekday() < 5 and day.isoformat() not in holidays and day.isoformat() not in specials


def _daily(folder: Path, day: date, exchange: str, cutoff: datetime, root: Path,
           result: _Evidence, nse_isins: set[str], sme=None, *, prior_recovery=False):
    """Return unambiguous, validated bars keyed by listing; preserve ISIN and series across history."""
    rows = {}
    ambiguous = set()
    result.session = day
    known_isins = defaultdict(set)
    observed = defaultdict(list)
    held = {}
    nse_isins = set(nse_isins)
    bse_unknown = 0
    if exchange == "NSE":
        path = folder / "nse_market_data" / f"sec_bhavdata_full_{day:%d%m%Y}.csv"
        if prior_recovery:
            quarantined = []
            data, registry, at, hashes = nse_dated_history.recover(
                day, cutoff, folder, quarantined=quarantined)
            result.unmatched.update(quarantined)
            for ticker, series in quarantined:
                result.gaps.append(f"{day} NSE {ticker} {series} excluded from prior history: "
                                   "missing, ambiguous or duplicate dated identity applied")
            result.received = at
            result.hashes.update(hashes)
            result.sources.extend(f"NSE prior-only recovery {day} prepared={at.isoformat()} {k} sha256={v}"
                                  for k, v in hashes.items())
        else:
            prices = _source(path, cutoff, root, result, "nse")
            proof = path.parent / udiff_name(day)
            if proof.is_file() and not (folder / "reference_data" / "EQUITY_L.csv").is_file():
                manifest = _json(path.parent / "manifest.json")
                receipt = manifest["historical_identity"]
                master = identity_master(day, proof.read_bytes(), prices, receipt,
                                         datetime.fromisoformat(manifest["finished_at"]), quarantined=held)
                result.unmatched.update(held)
                result.gaps.extend(f"{day} NSE {s} {series}: {reason}"
                                   for (s, series), reason in sorted(held.items()))
                result.hashes["historical_identity"] = receipt["sha256"]
                result.sources.append(f"{proof.name} sha256={receipt['sha256']}")
            else:
                master = _source(folder / "reference_data" / "EQUITY_L.csv", cutoff, root, result, "equity_l")
            registry = populate_universe_from_equity_l(master)
            data = [row for row in parse_equity_delivery_csv(prices)
                    if (row.symbol, row.series) not in held]
        symbols = defaultdict(list)
        for isin, listings in registry._by_isin.items():
            nse_isins.add(isin)
            for rec in listings:
                symbols[rec.security.ticker, rec.security.series].append(rec.security)
        if sme and not prior_recovery:
            from titan.pipeline.sme_identity import extend
            extend(symbols, data, sme, result, day)
            nse_isins.update(sec.isin for group in symbols.values() for sec in group)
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
                if row.series in {'EQ', 'BE', 'BZ', 'SM', 'ST'} and row.validation.is_valid:
                    result.unmatched.add((row.symbol, row.series))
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
        observed[sec.exchange, sec.series, sec.isin].append(key)
        if not row.validation.is_valid or not validate_ohlcv_bar(bar).is_valid:
            continue
        # Use the exchange's reported value, without changing the OHLCV input.
        amount = getattr(row, "turnover_lacs" if exchange == "NSE" else "turnover_value", None)
        if amount is not None and math.isfinite(amount) and amount >= 0:
            amount *= 100000 if exchange == "NSE" else 1
            pair = (day, amount)
            result.turnover[key] = pair if result.turnover.get(key, pair) == pair else (day, None)
        value = (sec, bar, row.prev_close)
        if key in rows and rows[key] != value:
            ambiguous.add(key)
        rows[key] = value
    ambiguous.update(k for k in rows if len(known_isins[k[:3]]) != 1)
    for group in observed.values():
        if len(group) > 1:
            ambiguous.update(group)
    for key in sorted(ambiguous):
        rows.pop(key, None)
        result.turnover.pop(key, None)
        if exchange == "NSE":
            result.unmatched.add(key[1:3])
        result.gaps.append(f"{day} {exchange} {key[1]} {key[2]} {key[3]} held: duplicate or conflicting identity")
    if ambiguous:
        result.gaps.append(f"{day} {exchange}: {len(ambiguous)} conflicting listing rows")
    if bse_unknown:
        result.gaps.append(f"{day} BSE: {bse_unknown} rows missing instrument type or group")
    return rows, nse_isins


def _ca(folder: Path, signal_day: date, cutoff: datetime, root: Path, result: _Evidence):
    """Verified NSE receipt covers splits/bonuses/rights in the collector's actual query window."""
    reference = folder / "reference_data"
    path = reference / f"ca_feed_{date.fromisoformat(folder.name):%d%m%Y}.csv"
    events, by_symbol = defaultdict(list), defaultdict(list)
    raw = _source(path, cutoff, root, result, "ca_feed")
    rec = _json(reference / "fetch_reference_data_summary.json")["fetches"]["ca_feed"]
    source = urlparse(rec["source_url"])
    if not corporate_action_source(rec["source_url"]):
        raise ValueError("unverified corporate-action source")
    query = parse_qs(source.query)
    start, end = [datetime.strptime(query[k][0], "%d-%m-%Y").date() for k in ("from_date", "to_date")]
    reader = _csv(raw)
    needed = {"symbol", "isin", "ca_type", "ex_date", "price_factor", "needs_manual_review"}
    if not needed.issubset(reader.fieldnames or []):
        raise ValueError("corporate-action columns missing")
    source_actions = list(reader)
    for row in source_actions:
        ex = date.fromisoformat(row["ex_date"])
        if ex > signal_day:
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
        if row["isin"].strip() and row["symbol"].strip():
            by_symbol[row["symbol"].strip().upper()].append(
                (key, ex, factor if row["ca_type"] == "bonus" else None, row.get("purpose") or "")
            )
    result.gaps.append("NSE adjustment coverage is limited to the dated equity corporate-action feed.")
    return start, end, events, by_symbol, source_actions


def _reconcile_actions(actions, by_symbol, daily, nse_isins, result):
    """Never join different bars by ticker. Reconcile only the event against the signal master."""
    by_name = defaultdict(set)
    for exchange, symbol, _, isin in daily:
        if exchange == "NSE":
            by_name[symbol].add(isin)
    for symbol, entries in by_symbol.items():
        for source, ex, factor, purpose in entries:
            for current in sorted(by_name.get(symbol, ())):
                if current == source:
                    continue
                # Restrict carry to a unique ordinary-share bonus, a matching Indian issuer
                # and security class, and the same factor independently parsed from the ratio.
                kind, parsed, manual = parse_ca_purpose(purpose)
                existing = actions[current] + actions[symbol]
                safe = (len(by_name[symbol]) == 1 and source not in nse_isins
                        and re.fullmatch(r"INE[A-Z0-9]{6}[0-9]{3}", source)
                        and re.fullmatch(r"INE[A-Z0-9]{6}[0-9]{3}", current)
                        and current[:9] == source[:9] and source[7:9] == "01"
                        and re.fullmatch(r"(?i)bonus(?: issue)?\s+\d+\s*:\s*\d+", purpose.strip())
                        and kind == "bonus" and not manual and factor is not None
                        and parsed == factor and 0 < factor < 1
                        and not any(day == ex for day, _ in existing))
                if safe:
                    actions[current].append((ex, factor))
                    result.sources.append(f"{symbol} bonus {ex} {source} to {current} factor {factor}")
                else:
                    # Stop at the boundary. Leave every post-event observation intact.
                    actions[current].append((ex, None))
                    result.gaps.append(f"{symbol} {ex} changed action identifier {source} to {current}. "
                                       "No cross-event history without confirmation.")


def _restore_conflicts(archive: Path, staged: StagedSessionData, cutoff: datetime) -> dict:
    path = archive / ".restore.json"
    if not path.is_file():
        return {}
    receipt = _json(path)
    mode = "morning" if staged.staging_dir.parent.name == "ingest-morning" else "evening"
    if (receipt.get("job_session_date") != staged.session_date or receipt.get("mode") != mode
            or datetime.fromisoformat(receipt["cutoff"]) > cutoff):
        return {}
    return {
        (day, exchange): datetime.fromisoformat(timestamp)
        for day, issues in receipt["window"].get("conflicts", {}).items()
        for exchange, timestamp in issues.items()
    }


def _bse_actions(staged, signal, cutoff, result):
    """Validate the BSE window. Raw terms can corroborate a separate dated NSE action."""
    run = _json(staged.staging_dir / "ingest_summary.json")
    if run["date_tag"] != staged.session_date:
        raise ValueError("wrong BSE action snapshot")
    records = run["steps"]["bse_data"]["manifest"]["datasets"]
    rec, = [r for r in records if r["dataset"] == "corporate_actions"]
    req, = rec["requests"]
    export, = rec["exports"]
    item, = [f for f in export["files"] if f["file"] == "corporate_actions.csv"]
    stamp = datetime.fromisoformat(rec["finished_at"])
    source = urlparse(req["url"])
    fetched = datetime.fromisoformat(req["retrieved_at"])
    if fetched.utcoffset() is None or stamp.utcoffset() is None or fetched > stamp:
        raise ValueError("BSE action acquisition time mismatch")
    fields = parse_qs(source.query)
    start, end = [datetime.strptime(fields[k][0], "%Y%m%d").date() for k in ("Fdate", "TDate")]
    if (stamp.utcoffset() is None or stamp > cutoff or stamp.astimezone(IST).date().isoformat() != staged.session_date
            or source.scheme != "https" or source.hostname != "api.bseindia.com"
            or source.path != "/BseIndiaAPI/api/DefaultData/w" or fields.get("ddlcategorys") != ["E"]
            or fields.get("scripcode") or fields.get("Purposecode") or fields.get("ddlindustrys")
            or req["http_status"] != 200 or export["source_url"] != req["url"]
            or rec["status"] != "VALIDATED_DATED_RECORDS" or rec["window_dates_match"] is not True
            or rec["requested_report_date"] != staged.session_date or not start <= signal <= end
            or any(len(v) != 1 for v in fields.values())
            or fields.get("segment") != ["0"] or fields.get("strSearch") != ["S"]
            or source.netloc != "api.bseindia.com"
            or not set(fields) <= {"Fdate","TDate","segment","strSearch","ddlcategorys"}):
        raise ValueError("incomplete BSE action source")
    raw = (staged.staging_dir / "bse_data/corporate_actions/corporate_actions.csv").read_bytes()
    rows = list(_csv(raw))
    if not rows or len(rows) != export["rows"] or hashlib.sha256(raw).hexdigest() != item["sha256"]:
        raise ValueError("BSE action checksum or row count mismatch")
    affected = set()
    sessions = session_window(signal, 51)
    if len(sessions) != 51:
        raise ValueError("Incomplete calendar support for BSE window")
    oldest = sessions[-1]
    if start > oldest:
        raise ValueError("BSE action window too short")
    for row in rows:
        code = row["scrip_code"].strip()
        ex = datetime.strptime(row["exdate"], "%Y%m%d").date()
        if not re.fullmatch(r"\d{6}", code) or not row["Purpose"].strip() or not start <= ex <= end:
            raise ValueError("unidentified BSE action")
        if oldest < ex <= signal:
            affected.add(code)
    result.bse_terms = defaultdict(list)
    for row in rows:
        ex = datetime.strptime(row["exdate"], "%Y%m%d").date()
        result.bse_terms[(row["scrip_code"].strip(), ex)].append(row)
    result.sources.append("BSE corporate_actions.csv sha256=" + item["sha256"])
    return start, affected


# Optional image input. This directory is separate from normal-session history.
_CONTINUITY_ROOT = Path(__file__).resolve().parents[1] / "calendars" / "continuity"


def _special_chain(days, key, older_close, expected, fetch):
    """Only test continuity. Never insert special-session observations into a baseline."""
    if not days or not expected or not math.isfinite(expected) or expected <= 0:
        return False
    price = older_close
    for special in days:
        item = fetch(special, key[0]).get(key)
        if item is None:
            return False
        _, bar, previous = item
        if (not previous or not bar.close or not bar.volume or bar.volume <= 0
                or not math.isfinite(bar.close) or bar.close <= 0
                or not math.isclose(previous, price, rel_tol=1e-7, abs_tol=.005)):
            return False
        price = bar.close
    return math.isclose(expected, price, rel_tol=1e-7, abs_tol=.005)


def _carry_labels(day, newer_day, daily, newer, labels, result, actions, special_dates):
    """Index previous quotes by the signal key only for a proven adjacent chain.

    Each input is already dated and verified. Values keep their original security
    and quote. A missing interval can never be skipped. Never change BSE codes,
    borrow a price from another venue, or infer an ISIN from similar prices.
    """
    if not labels:
        return daily, {}
    identities = defaultdict(list)
    pairs = set()
    for key in daily:
        if key[0] == "NSE":
            identities[key[2:]].append(key)
            pairs.add(key[1:3])
    recent = {k[1:3] for k in newer if k[0] == "NSE"}
    active = {}
    aligned = {}
    special = any(day < d < newer_day for d in special_dates)
    for new, signal in labels.items():
        options = identities.get(new[2:], ())
        if len(options) != 1:
            continue
        old = options[0]
        if old != new:
            if (new[1:3] in pairs or old[1:3] in recent or special
                    or not re.fullmatch(r"INE[A-Z0-9]{4}01[A-Z0-9]{2}[0-9]", new[3])
                    or any(day < d <= newer_day for ref in (new[3], new[1], old[1])
                           for d, _ in actions.get(ref, ()))):
                continue
            prior = newer[new][2]
            bar = daily[old][1]
            if (not prior or prior <= 0 or bar.corporate_action_adj_factor != 1
                    or not math.isclose(prior, bar.close, rel_tol=1e-7, abs_tol=.005)):
                continue
            result.sources.append(f"NSE same ISIN {new[3]} {new[2]}: {old[1]} on {day}, "
                                  f"{new[1]} on {newer_day}; dated masters and previous close matched")
        active[old] = signal
        if old != signal:
            aligned[old] = signal
    if not aligned:
        return daily, active
    view = daily.copy()
    for old, signal in aligned.items():
        view[signal] = view.pop(old)
        turnover = result.reported_values.get(old, {})
        if day in turnover:
            series = result.reported_values.setdefault(signal, {})
            if len(series) < 21:
                series[day] = turnover[day]
    return view, active


def read_momentum_history(staged: StagedSessionData, *, cutoff: datetime,
                          closed_context: bool = False) -> MomentumHistory:
    if cutoff.tzinfo is None:
        raise ValueError("Momentum evidence requires a timezone-aware cutoff")
    day = date.fromisoformat(staged.session_date)
    morning = staged.staging_dir.parent.name == "ingest-morning"
    signal_day = date.fromisoformat(previous_trading_day(day.isoformat())) if morning or closed_context else day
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
    archive = root.parent / "eod_history"
    result.gaps.extend(staged.price_load_errors)
    try:
        conflicts = _restore_conflicts(archive, staged, cutoff)
    except _READ_ERRORS as exc:
        result.gaps.append(f"Invalid EOD restore receipt: {exc}")
        return result
    # Never fall back to an old warm staging directory for a closed-day comparison.
    ca_dir = archive / "NSE" / str(signal_day) if closed_context else staged.staging_dir
    try:
        start, end, actions, by_symbol, source_actions = _verified_copy(
            ca_dir, None if morning or closed_context else archive / "NSE" / str(day), result,
            lambda folder, evidence: _ca(folder, signal_day, cutoff, root, evidence),
            conflict_at=None if morning and not closed_context else conflicts.get((str(signal_day), "NSE")),
        )
    except _READ_ERRORS as exc:
        result.gaps.append(f"NSE corporate-action coverage unavailable at cutoff; raw comparisons unverified ({exc})")
        start, end, actions, by_symbol, source_actions = None, None, defaultdict(list), {}, []
    try:
        bse_start, bse_affected = _bse_actions(staged, signal_day, cutoff, result)
    except _READ_ERRORS as exc:
        bse_start, bse_affected = None, set()
        result.gaps.append(f"BSE corporate-action evidence unavailable at cutoff ({exc})")
    bridged = defaultdict(int)
    special_cache = {}
    special_dates = sorted(date.fromisoformat(d) for d in specials)
    discontinuities = defaultdict(int)

    def special_rows(special, venue):
        slot = special, venue
        if slot not in special_cache:
            try:
                staged_special = eod / str(special)
                bundled = _CONTINUITY_ROOT / str(special)
                # Prefer staged observations. Image support is for retrospective use from acquisition only.
                fallback = bundled if bundled.is_dir() and not staged_special.exists() else staged_special
                rows, _ = _verified_copy(
                    fallback, archive / venue / str(special), result,
                    lambda folder, proof: _daily(folder, special, venue, cutoff,
                                                 _CONTINUITY_ROOT if folder == bundled else root, proof, set()),
                    conflict_at=conflicts.get((str(special), venue)),
                )
            except _READ_ERRORS as exc:
                result.gaps.append(f"{special} {venue} continuity evidence unavailable: {exc}")
                rows = {}
            special_cache[slot] = rows
        return special_cache[slot]

    dates = session_window(signal_day, 51)
    # No fetch or extension of the restore window. Use an annual comparison
    # only when both local archives and action windows already span it.
    boundary = signal_day - timedelta(weeks=52)
    if not closed_context and start and bse_start and max(start, bse_start) <= boundary:
        calendar = session_window(signal_day, 270)
        annual = [d for d in calendar if d >= boundary]
        if (calendar and calendar[-1] < boundary and annual[:51] == dates and len(annual) > 51
                and all((eod / str(d)).is_dir() or all((archive / v / str(d)).is_dir()
                         for v in ("NSE", "BSE")) for d in annual[51:])):
            dates = annual
            result.annual_dates = annual
    result.reference = SourceBook(dates, start, end, source_actions,
                                  bse_start, bse_affected, special_dates, special_cache)
    open_exchanges = {"NSE", "BSE"}
    active = {}
    newer_close = {}
    from titan.pipeline.action_boundary import SplitHistory, saved_confirmation
    joins = SplitHistory(source_actions, saved_confirmation(eod, archive, cutoff, result))
    cumulative = {}
    truncated = defaultdict(int)
    verified_sessions = defaultdict(set)
    next_day = signal_day
    labels, newer_raw = {}, {}
    for offset in range(2 if closed_context else max(51, len(dates))):
        day = next_day
        nse_isins = set()
        daily = {}
        sme = None
        folder = staged.staging_dir if offset == 0 else eod / str(day)
        if closed_context:
            folder = archive / "NSE" / str(day)
        if ("NSE" in open_exchanges and
                (folder / "nse_reports" / f"sme_bands_complete_{day:%d%m%Y}.csv").is_file()):
            from titan.pipeline.sme_identity import read
            try:
                sme = read(folder, day, cutoff)
            except _READ_ERRORS + (EOFError,) as exc:
                result.gaps.append(f"{day} separate SME evidence held ({type(exc).__name__})")
        elif ("NSE" in open_exchanges and (offset or morning or closed_context)
              and getattr(staged, "sme_history", None) is not None):
            sme = staged.sme_history.get(archive, day, cutoff, result.gaps)
        for exchange in ("NSE", "BSE"):
            if exchange not in open_exchanges:
                continue
            try:
                local, shadow = eod / str(day), archive / exchange / str(day)
                conflict = conflicts.get((str(day), exchange))
                recovery = not closed_context and nse_dated_history.eligible(
                    day, signal_day, exchange, local, shadow, conflict)
                rows, nse_isins = _verified_copy(
                    shadow if closed_context else local,
                    None if closed_context or recovery else shadow, result,
                    lambda folder, evidence: _daily(folder, day, exchange, cutoff, root, evidence,
                                                     nse_isins, sme, prior_recovery=recovery),
                    conflict_at=conflict,
                )
                delivery = getattr(staged, "bse_delivery_history", None)
                if delivery and exchange == "BSE" and offset <= 20:
                    from titan.pipeline.bse_delivery import attach
                    attach(delivery, eod / str(day), day, cutoff, rows)
                    receipt = delivery["status"][str(day)]
                    if receipt.get("source"):
                        result.sources.append(f"BSE delivery {day} sha256={receipt['source']}")
                    if receipt["state"] != "Matched":
                        result.gaps.append(f"BSE delivery {day} {receipt['state']}: "
                                           f"{receipt['matched']}/{receipt['expected']}")
                daily.update(rows)
                if rows:
                    verified_sessions[exchange].add(day)
            except _READ_ERRORS as exc:
                result.gaps.append(f"{day} {exchange}: {exc}")
                open_exchanges.remove(exchange)
        joins.advance(day, daily, result, actions, result.reference, special_dates)
        original = daily
        if offset:
            daily, labels = _carry_labels(day, newer_day, daily, newer_raw, labels,
                                          result, actions, special_dates)
        else:
            labels = {k: k for k in daily if k[0] == "NSE"}
        newer_raw = original
        if result.reference is not None:
            try:
                result.reference.capture(day, daily, nse_isins)
            except (ArithmeticError, ValueError, TypeError, LookupError, AttributeError) as error:
                result.gaps.append(f"Reference capture unavailable on {day} ({type(error).__name__})")
                result.reference = None
        if offset == 0:
            _reconcile_actions(actions, by_symbol, daily, nse_isins, result)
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
                if sec.exchange == "BSE":
                    # A dated BSE report can establish no action. Do not infer a factor from free text.
                    # An overlapping NSE action still requires resolution.
                    if bse_start is not None:
                        verified = bool(start and start <= day <= end and sec.ticker not in bse_affected
                                        and not actions.get(isin))
                listing = MomentumListing(sec, bar, [], prev, verified)
                if any(ex == day for ex, _ in actions[isin] + actions[sec.ticker]):
                    # Validate the comparable previous close on the actual previous bar below.
                    listing.prev_close = None
                result.listings.append(listing)
                active[key] = listing
                newer_close[key] = prev
                cumulative[key] = 1.0
        else:
            between = tuple(d for d in special_dates if day < d < newer_day)
            for key, listing in list(active.items()):
                if key not in daily:
                    truncated["listing absent, ineligible or invalid on prior session"] += 1
                    del active[key]
                    continue
                sec, bar, prev = daily[key]
                if bar.corporate_action_adj_factor != 1:
                    truncated["pre-adjusted raw input"] += 1
                    del active[key]
                    continue
                factor = 1.0
                transition = []
                if listing.adjustment_verified:
                    if day < start or (key[0] == "BSE" and bse_start and day < bse_start):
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
                direct = expected and any(math.isclose(expected, c, rel_tol=1e-7, abs_tol=.005)
                                          for c in (bar.close, bar.close * factor))
                # A first-lag gap could change the quoted reference price. Leave it quarantined.
                if not direct and not (listing.prior and listing.adjustment_verified and not transition
                                       and _special_chain(between, key, bar.close, expected, special_rows)):
                    discontinuities[(day, newer_day, key[0])] += 1
                    truncated["previous-close basis mismatch"] += 1
                    if not listing.prior:
                        listing.prev_close = None
                    del active[key]
                    continue
                if not direct:
                    bridged[(day, newer_day, key[0])] += 1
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
    # A closed report uses two price sessions only. Where the second date was
    # a split, one additional already archived identity can establish a predecessor.
    # No extra bar is appended to the signal, the estimator or the validation book.
    if (closed_context and joins.after and joins.after[0] == dates[1]
            and any(e['ca_type']=='split' for e in joins.by_date.get(dates[1], ()))):
        try:
            prior = dates[2]
            before = {}
            original_ids = set()
            for venue in ('NSE','BSE'):
                rows, original_ids = _verified_copy(
                    archive / venue / str(prior), None, result,
                    lambda folder, evidence: _daily(folder, prior, venue, cutoff, root, evidence, original_ids),
                    conflict_at=conflicts.get((str(prior),venue)))
                before.update(rows)
            joins.advance(prior, before, result, actions, result.reference, special_dates)
        except _READ_ERRORS as exc:
            result.gaps.append(f"Historical classification predecessor unavailable ({type(exc).__name__})")
    if not closed_context:
        from titan.pipeline.history_window import record_window
        record_window(result, signal_day, verified_sessions)
    staged.split_predecessors = joins.confirmed
    result.sources.extend(f"Continuity only {older} to {newer} {venue} matched listings: {total}"
                          for (older, newer, venue), total in sorted(bridged.items()))
    result.gaps.extend(f"{older} to {newer} {venue} previous-close mismatches: {total}"
                       for (older, newer, venue), total in sorted(discontinuities.items()))
    for listing in result.listings:
        listing.prior.reverse()
        if listing.prior:
            listing.prev_close = listing.prior[-1].close
    unverified_bse = sum(s.security.exchange == "BSE" and not s.adjustment_verified for s in result.listings)
    if unverified_bse:
        result.gaps.append(f"BSE listings without verified corporate-action coverage: {unverified_bse}")
    result.gaps.extend(f"{reason}: {count} listing(s)" for reason, count in sorted(truncated.items()))
    return result
