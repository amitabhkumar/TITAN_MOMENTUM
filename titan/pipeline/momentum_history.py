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

from titan.common.calendar_gate import IST, _load_calendar_year_metadata, load_exchange_calendar, previous_trading_day
from titan.common.nse_sources import corporate_action_source
from titan.features.market_metrics import DailyOhlcvBar, _adjusted_bar, validate_ohlcv_bar
from titan.features.universe import classify_equity_segment, is_ordinary_equity
from titan.ingest.bse_bhavcopy import csv_bytes, parse_bse_udiff_bhavcopy
from titan.ingest.nse_market_data import parse_equity_delivery_csv
from titan.ingest.reference_data import populate_universe_from_equity_l, parse_ca_purpose
from titan.pipeline.staged_loader import StagedSessionData
from titan.schemas.sop_v3_models import SecurityIdentifier
from titan.storage.eod_history import session_window
from titan.storage.eod_support import delivery_rows, staged_supplement
from titan.storage import dated_sme
from titan.storage.nse_historical_identity import identity_master, udiff_name


@dataclass
class MomentumListing:
    security: SecurityIdentifier
    signal: DailyOhlcvBar
    prior: list[DailyOhlcvBar]
    prev_close: float | None
    adjustment_verified: bool
    action_free_from: str | None = None


@dataclass
class MomentumHistory:
    signal_session: str
    listings: list[MomentumListing] = field(default_factory=list)
    gaps: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)
    last_ex: dict[str, date] = field(default_factory=dict)


@dataclass
class _Evidence:
    sources: list[str] = field(default_factory=list)
    hashes: dict[str, str] = field(default_factory=dict)
    gaps: list[str] = field(default_factory=list)
    received: datetime | None = None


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
        # A byte-identical core can also have an optional, independently validated
        # SME master in the staged edition. Never combine partial acquisitions.
        if ("sme_identity" in evidence.hashes) != ("sme_identity" in other.hashes):
            if "sme_identity" in other.hashes:
                evidence, value, other, other_value = other, other_value, evidence, value
            if ({k: v for k, v in evidence.hashes.items() if k != "sme_identity"} != other.hashes
                    or not {"nse", "equity_l"} <= other.hashes.keys()
                    or not other_value[1] <= value[1]
                    or any(value[0].get(k) != v for k, v in other_value[0].items())
                    or any(k[0] != "NSE" or k[2] not in {"SM", "ST"}
                           for k in value[0].keys() - other_value[0].keys())):
                raise ValueError("conflicting SME acquisition or core identity")
        elif evidence.hashes != other.hashes or value != other_value:
            raise ValueError("conflicting verified copies at the same acquisition time")
    result.sources.extend(evidence.sources)
    result.gaps.extend(evidence.gaps)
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
           result: _Evidence, nse_isins: set[str]):
    """Return unambiguous, validated bars keyed by listing; preserve ISIN and series across history."""
    rows = {}
    ambiguous = set()
    known_isins = defaultdict(set)
    nse_isins = set(nse_isins)
    bse_unknown = 0
    if exchange == "NSE":
        path = folder / "nse_market_data" / f"sec_bhavdata_full_{day:%d%m%Y}.csv"
        prices = _source(path, cutoff, root, result, "nse")
        proof = path.parent / udiff_name(day)
        if proof.is_file() and not (folder / "reference_data" / "EQUITY_L.csv").is_file():
            manifest = _json(path.parent / "manifest.json")
            receipt = manifest["historical_identity"]
            master = identity_master(day, proof.read_bytes(), prices, receipt, datetime.fromisoformat(manifest["finished_at"]))
            result.hashes["historical_identity"] = receipt["sha256"]
            result.sources.append(f"{proof.name} sha256={receipt['sha256']}")
        else:
            master = _source(folder / "reference_data" / "EQUITY_L.csv", cutoff, root, result, "equity_l")
        registry = populate_universe_from_equity_l(master)
        symbols = defaultdict(list)
        for isin, listings in registry._by_isin.items():
            nse_isins.add(isin)
            for rec in listings:
                symbols[rec.security.ticker, rec.security.series].append(rec.security)
        data = parse_equity_delivery_csv(prices)
        needed = {(r.symbol, r.series) for r in data if r.series in {"SM", "ST"} and
                  (r.symbol, r.series) not in symbols}
        cm = folder / dated_sme.filename(day)
        if needed and cm.is_file():
            try:
                summary = _json(folder / "ingest_summary.json")
                if "steps" not in summary and (cm.parent / "security_access_evidence.json").is_file():
                    receipt = _json(cm.parent / "security_access_evidence.json")
                    if receipt["report_date"] != str(day):
                        raise ValueError("Mismatched historical master date")
                    summary = {"steps": {"nse_reports": {"manifest": {"datasets": [receipt["master"]]}}}}
                additional, sha, received = dated_sme.verified(day, cm.read_bytes(), summary, cutoff)
                result.hashes["sme_identity"] = sha
                result.received = max(result.received, received)
                result.sources.append(f"{cm.name} sha256={sha}")
                for symbol, series in sorted(needed & additional.keys()):
                    isin, name = additional[symbol, series]
                    if isin in registry._by_isin:
                        continue
                    symbols[symbol, series].append(SecurityIdentifier(
                        exchange="NSE", ticker=symbol, series=series, isin=isin, issuer_name=name,
                        segment=classify_equity_segment(exchange="NSE", series=series,
                                                        has_nse_listing=True, has_bse_listing=False)))
                    nse_isins.add(isin)
            except _READ_ERRORS as exc:
                result.gaps.append(f"{day} unmatched SME rows withheld: {exc}")
        missing = sum(not symbols.get(pair) for pair in needed if not pair[0].endswith("-RE"))
        if missing:
            result.gaps.append(f"{day} unmatched SME symbol/series rows: {missing}")
    else:
        path = folder / "bse_bhavcopy" / f"BhavCopy_BSE_CM_0_0_0_{day:%Y%m%d}_F_0000.csv"
        raw = csv_bytes(_source(path, cutoff, root, result, "bse"))
        data = parse_bse_udiff_bhavcopy(raw)
        # Eligibility requires an explicitly reported exchange group.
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
    return rows, nse_isins


def _ca(folder: Path, signal_day: date, cutoff: datetime, root: Path, result: _Evidence):
    """Verified NSE receipt covers splits/bonuses/rights in the collector's actual query window."""
    reference = folder / "reference_data"
    path = reference / f"ca_feed_{date.fromisoformat(folder.name):%d%m%Y}.csv"
    events, by_symbol = defaultdict(list), defaultdict(list)
    raw = _source(path, cutoff, root, result, "ca_feed")
    rec = _json(reference / "fetch_reference_data_summary.json")["fetches"]["ca_feed"]
    if not corporate_action_source(rec["source_url"]):
        raise ValueError("unverified corporate-action source")
    query = parse_qs(urlparse(rec["source_url"]).query)
    start, end = [datetime.strptime(query[k][0], "%d-%m-%Y").date() for k in ("from_date", "to_date")]
    reader = _csv(raw)
    needed = {"symbol", "isin", "ca_type", "ex_date", "price_factor", "needs_manual_review"}
    if not needed.issubset(reader.fieldnames or []):
        raise ValueError("corporate-action columns missing")
    for row in reader:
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
            # A published event may precede a change in the exchange security identifier.
            by_symbol[row["symbol"].strip().upper()].append((key, ex, factor, row.get("purpose", "")))
    result.gaps.append(
        "NSE adjustments cover the dated equity feed only. BSE-only comparisons require an independently "
        "verified action-free window. Other actions require review."
    )
    return start, end, events, by_symbol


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
    """Only prove absence of actions. Never guess an adjustment factor from free text."""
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
    fields = parse_qs(source.query)
    start, end = [datetime.strptime(fields[k][0], "%Y%m%d").date() for k in ("Fdate", "TDate")]
    if (stamp.utcoffset() is None or stamp > cutoff or stamp.astimezone(IST).date().isoformat() != staged.session_date
            or source.scheme != "https" or source.hostname != "api.bseindia.com"
            or source.path != "/BseIndiaAPI/api/DefaultData/w" or fields.get("ddlcategorys") != ["E"]
            or fields.get("scripcode") or fields.get("Purposecode") or fields.get("ddlindustrys")
            or req["http_status"] != 200 or export["source_url"] != req["url"]
            or rec["status"] != "VALIDATED_DATED_RECORDS" or rec["window_dates_match"] is not True
            or rec["requested_report_date"] != staged.session_date or not start <= signal <= end):
        raise ValueError("incomplete BSE action source")
    raw = (staged.staging_dir / "bse_data/corporate_actions/corporate_actions.csv").read_bytes()
    rows = list(_csv(raw))
    if not rows or len(rows) != export["rows"] or hashlib.sha256(raw).hexdigest() != item["sha256"]:
        raise ValueError("BSE action checksum or row count mismatch")
    affected, latest = set(), {}
    oldest = session_window(signal, 51)[-1]
    for row in rows:
        code = row["scrip_code"].strip()
        ex = datetime.strptime(row["exdate"], "%Y%m%d").date()
        if not re.fullmatch(r"\d{6}", code) or not row["Purpose"].strip() or not start <= ex <= end:
            raise ValueError("unidentified BSE action")
        if oldest < ex <= signal:
            affected.add(code)
            latest[code] = max(ex, latest.get(code, ex))
    result.last_ex = latest
    result.sources.append("BSE corporate_actions.csv sha256=" + item["sha256"])
    return start, affected


def _bridge_matches(specials, day, newer_day, key, older_close, expected):
    """Check each leg of an intervening special session without counting its price or volume."""
    between = sorted(d for d in specials if day < d < newer_day)
    if not between or not expected:
        return False
    close = older_close
    for d in between:
        row = specials[d].get(key)
        if not row or not row[2] or not math.isclose(row[2], close, rel_tol=1e-7, abs_tol=.005):
            return False
        close = row[1].close
    return math.isclose(expected, close, rel_tol=1e-7, abs_tol=.005)


def _read_support(archive, signal_day, cutoff, root, result, specials):
    folder = archive / "support"
    bridges = {}
    if not (folder / "available_at").is_file():
        return None, bridges
    try:
        if datetime.fromisoformat((folder / "available_at").read_text()) > cutoff:
            return None, bridges
    except (OSError, ValueError, TypeError):
        result.gaps.append("Invalid supplement cutoff")
        return None, bridges
    for text in sorted(specials):
        special = date.fromisoformat(text)
        path = folder / text
        if special >= signal_day or not path.is_dir():
            continue
        bridges[special] = {}
        isins = set()
        for exchange in ("NSE", "BSE"):
            try:
                proof = _Evidence()
                rows, isins = _daily(path, special, exchange, cutoff, root, proof, isins)
                bridges[special].update(rows)
                result.sources.extend(proof.sources)
            except _READ_ERRORS as exc:
                result.gaps.append(f"{special} {exchange} special-session evidence unavailable: {exc}")
    return folder, bridges


def read_momentum_history(staged: StagedSessionData, *, cutoff: datetime,
                          previous_only: bool = False) -> MomentumHistory:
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
    archive = root.parent / "eod_history"
    result.gaps.extend(staged.price_load_errors)
    try:
        conflicts = _restore_conflicts(archive, staged, cutoff)
    except _READ_ERRORS as exc:
        result.gaps.append(f"Invalid EOD restore receipt: {exc}")
        return result
    try:
        start, end, actions, by_symbol = _verified_copy(
            staged.staging_dir, None if morning else archive / "NSE" / str(day), result,
            lambda folder, evidence: _ca(folder, signal_day, cutoff, root, evidence),
            conflict_at=None if morning else conflicts.get((str(day), "NSE")),
        )
    except _READ_ERRORS as exc:
        result.gaps.append(f"NSE corporate-action coverage unavailable at cutoff; raw comparisons unverified ({exc})")
        start, end, actions, by_symbol = None, None, defaultdict(list), {}
    bse_start, affected = None, set()
    if (staged.staging_dir / "bse_data/corporate_actions/corporate_actions.csv").is_file():
        try:
            bse_start, affected = _bse_actions(staged, signal_day, cutoff, result)
        except _READ_ERRORS as exc:
            result.gaps.append(f"BSE action snapshot unavailable: {exc}")
    support, bridges = _read_support(archive, signal_day, cutoff, root, result, specials)
    open_exchanges = {"NSE", "BSE"}
    active = {}
    newer_close = {}
    cumulative = {}
    truncated = defaultdict(int)
    next_day = signal_day
    for offset in range(2 if previous_only else 51):
        day = next_day
        nse_isins = set()
        daily = {}
        for exchange in ("NSE", "BSE"):
            if exchange not in open_exchanges:
                continue
            try:
                gap = staged.history_health.get("receipts", {}).get(str(day), {}).get(exchange, {}).get("gap")
                if gap:
                    raise ValueError(gap)
                rows, nse_isins = _verified_copy(
                    eod / str(day), archive / exchange / str(day), result,
                    lambda folder, evidence: _daily(folder, day, exchange, cutoff, root, evidence, nse_isins),
                    conflict_at=conflicts.get((str(day), exchange)),
                )
                if exchange == "BSE" and (
                        str(day) in staged.verified_delivery or support or (eod / str(day) / "bse_data/delivery").is_dir()):
                    name = day.strftime("SCBSEALL%d%m.zip")
                    try:
                        health = staged.history_health.get("receipts", {}).get(str(day), {}).get("delivery")
                        if health and health.get("gap"):
                            raise ValueError(health["gap"])
                        if str(day) in staged.verified_delivery:
                            raw = staged.verified_delivery[str(day)]
                        elif support and (support / str(day) / name).is_file():
                            raw = (support / str(day) / name).read_bytes()
                        else:
                            raw = staged_supplement(eod / str(day), cutoff)[name]
                        if health and health["sha256"] != hashlib.sha256(raw).hexdigest():
                            raise ValueError("BSE delivery evidence changed")
                        delivery = delivery_rows(raw, day)
                        result.sources.append(f"{name} sha256={hashlib.sha256(raw).hexdigest()}")
                        missing = 0
                        for k, (security, bar, prev) in rows.items():
                            item = delivery.get(security.ticker)
                            if item is not None and item[0] == bar.volume:
                                rows[k] = security, bar.model_copy(update={"deliverable_qty": item[1]}), prev
                            else:
                                missing += 1
                        if missing:
                            result.gaps.append(f"{day} BSE delivery missing or volume mismatch: {missing}")
                    except _READ_ERRORS as exc:
                        result.gaps.append(f"{day} BSE delivery unavailable: {exc}")
                daily.update(rows)
            except _READ_ERRORS as exc:
                result.gaps.append(f"{day} {exchange}: {exc}")
                open_exchanges.remove(exchange)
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
                bse_clear = (sec.exchange == "BSE" and start and bse_start and bse_start <= start
                             and sec.ticker not in affected)
                verified = bool(start and start <= day <= end and (isin in nse_isins or bse_clear))
                prev = prev if prev and math.isfinite(prev) and prev > 0 else None
                listing = MomentumListing(sec, bar, [], prev, verified)
                # Bound raw-price evidence independently of full indicator eligibility.
                if start and start <= day <= end:
                    floor = max([start] + [ex for ex, _ in actions[isin] + actions[sec.ticker] if ex <= day])
                    if sec.exchange == "NSE" and isin in nse_isins:
                        listing.action_free_from = str(floor)
                    elif sec.exchange == "BSE" and bse_start and bse_start <= day:
                        listing.action_free_from = str(max(bse_start, floor, result.last_ex.get(sec.ticker, floor)))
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
                        listing.adjustment_verified = False
                        truncated["unverified corporate action"] += 1
                        del active[key]
                        continue
                    factor = math.prod(transition)
                expected = newer_close[key]
                # Exchanges can report the previous close on its own basis or restate it on ex-date.
                same_basis = expected and any(math.isclose(expected, c, rel_tol=1e-7, abs_tol=.005)
                                              for c in (bar.close, bar.close * factor))
                if not same_basis and not (factor == 1 and _bridge_matches(
                        bridges, day, newer_day, key, bar.close, expected)):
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
                    listing.adjustment_verified = False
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
