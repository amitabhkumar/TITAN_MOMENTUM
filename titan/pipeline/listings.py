"""Exact venue/series resolution with dated evidence and no eligibility expansion."""
from collections import defaultdict
from datetime import datetime
import re

from titan.common.identity import listing_id
from titan.pipeline.session_checks import dated_snapshot, review, same_listing, target_index
from titan.features.universe import is_ordinary_equity, classify_equity_segment
from titan.ingest.nse_access import reconciled_record_to_access_status
from titan.schemas.sop_v3_models import AccessStatus, SecurityIdentifier


def instant(text):
    try:
        stamp = datetime.fromisoformat(text)
        return stamp if stamp.utcoffset() is not None else None
    except (TypeError, ValueError):
        return None


def bind(sec, *, code=None, source=None):
    anchor = sec.isin if sec.exchange == "NSE" else sec.ticker
    return sec.model_copy(update={
        "listing_id": listing_id(sec.exchange, anchor, sec.series),
        "scrip_code": code or (sec.ticker if sec.exchange == "BSE" else None),
        "identity_source": source or sec.identity_source or "Exchange listing reference",
    })


def unresolved(exchange, key, name, gap, conflict=False):
    return SecurityIdentifier(
        issuer_name=name or key, exchange=exchange, ticker=key, series=None, isin=None, segment=None,
        listing_id=listing_id(exchange, key, None), scrip_code=key if exchange == "BSE" else None,
        identity_state="Conflict" if conflict else "Unresolved", identity_gap=gap,
    )


def access_target(data):
    from titan.common.calendar_gate import next_trading_day
    folder = getattr(data, "staging_dir", None)
    if folder and folder.parent.name == "ingest-eod":
        return next_trading_day(data.session_date)
    return data.session_date


def load_access(data, payload, signal, cutoff):
    target = access_target(data)
    master = payload.get("master") or {}
    retrieved = instant(master.get("retrieved_at"))
    valid = (payload.get("target_date") == target and payload.get("report_date") == signal
             and master.get("status") == "VALIDATED_DOWNLOAD" and master.get("file_date") == signal
             and retrieved and (cutoff is None or retrieved <= cutoff))
    proofs = defaultdict(set)
    data.next_session_index = target_index(payload.get("records", []), target) if valid else {}
    for row in payload.get("records", []):
        key = row.get("symbol"), row.get("series")
        if not all(key):
            continue
        current = valid and dated_snapshot(row, target)
        snapshot = row.get("master_snapshot") or {}
        exact = (current and key == (snapshot.get("symbol"), snapshot.get("series"))
                 and (snapshot.get("raw_codes") or {}).get("DelFlg") == "N")
        if exact:
            proofs[key].add(snapshot.get("isin"))
        access = reconciled_record_to_access_status(row)
        if not exact or key in data.access_by_symbol_series:
            access = AccessStatus(label="Unknown", notes="Missing, stale or ambiguous dated record")
        else:
            access.effective_date = row["target_date"]
            access.exchange_notice_ref = master.get("source_url", "")
        if exact and access.label.value == "Unknown":
            checks = list(row.get("pending_checks") or []) + list(
                (row.get("gsm_esm_constraints") or {}).get("remaining_checks") or [])
            data.access_gaps[key] = list(dict.fromkeys(c.strip() for c in checks if isinstance(c, str) and c.strip()))
        data.access_by_symbol_series[key] = access
    for pair, values in proofs.items():
        if len(values) == 1 and re.fullmatch(r"INE[A-Z0-9]{8}[0-9]", next(iter(values)) or ""):
            data.master_isins[pair] = next(iter(values))
        else:
            data.conflicts.add(pair)


def index_listings(data):
    reference = defaultdict(set)
    names = {}
    for listings in data.universe._by_isin.values():
        for record in listings:
            sec = record.security
            if sec.exchange == "NSE":
                reference[sec.ticker, sec.series].add(sec.isin)
                names[sec.ticker, sec.series] = sec.issuer_name
    for pair, isin in data.master_isins.items():
        reference[pair].add(isin)
    for pair, choices in reference.items():
        sym, series = pair
        if len(choices) != 1 or pair in data.conflicts:
            data.conflicts.add(pair)
            data.access_by_symbol_series[pair] = AccessStatus(label="Unknown", notes="Conflicting ISIN")
            continue
        isin = next(iter(choices))
        if sym in data.etf_symbols or not is_ordinary_equity(exchange="NSE", series=series, isin=isin):
            continue
        sec = SecurityIdentifier(issuer_name=names.get(pair, sym), exchange="NSE", ticker=sym,
            series=series, isin=isin, segment=classify_equity_segment(
                exchange="NSE", series=series, has_nse_listing=True, has_bse_listing=False))
        data.nse_listings[pair] = bind(sec, source="NSE dated master" if pair in data.master_isins else "EQUITY_L")


def deal_security(data, symbol, name=""):
    rows = {r.series for r in data.nse_equity_rows if r.symbol == symbol}
    candidates = [sec for (sym, series), sec in data.nse_listings.items()
                  if sym == symbol and (not rows or series in rows)]
    conflict = any(sym == symbol and (not rows or series in rows) for sym, series in data.conflicts)
    if len(candidates) != 1 or conflict:
        return unresolved("NSE", symbol, name, "No unique dated NSE security and series", conflict)
    sec = candidates[0]
    return sec.model_copy(update={"issuer_name": name}) if name and sec.issuer_name == symbol else sec


def cash_access(data, sec):
    if sec.exchange == "NSE" and sec.identity_state == "Verified":
        if not same_listing(data, sec):
            return AccessStatus(label="Unknown", notes="Conflicting dated identity. Check exact exchange and series.")
        access = data.access_by_symbol_series.get((sec.ticker, sec.series))
        if access and (not access.effective_date or access.effective_date == access_target(data)):
            checked = AccessStatus.model_validate(access.model_dump())
            why, row = review(getattr(data, "next_session_index", {}), sec.ticker, sec.isin, sec.series)
            if row and row["series"] == sec.series and checked.label.value == "Unavailable":
                checked.instrument_scope = "NSE normal cash market"
                if row["master_snapshot"].get("session_mode") == "PERIODIC_CALL_AUCTION":
                    checked.notes += " " + why + "."
            return checked
    return AccessStatus(label="Unknown", notes="No verified cash market access evidence for this listing")
