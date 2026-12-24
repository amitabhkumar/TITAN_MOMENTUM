"""Supplementary market observations for existing technical reviews only."""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import time
from zoneinfo import ZoneInfo

import requests

from titan.pipeline.session_evidence import digest

IST = ZoneInfo("Asia/Kolkata")
MOUNT = Path("/etc/titan-market/analytics")
KEY = re.compile(r"(NSE|BSE)_EQ\|IN[A-Z0-9]{9}[0-9]")
BATCH = 120


def now():
    return datetime.now(IST)


class Stop(Exception):
    """Only fixed reason codes may be reported."""


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise Stop("DUPLICATE_FIELD")
    return result


class Reader:
    """No ambient auth, redirects, retries, arbitrary URLs or provider messages."""

    def __init__(self, receipts):
        self.receipts = receipts
        self.http = requests.Session()
        self.http.trust_env = False
        self.start = time.monotonic()

    def fetch(self, name, keys=()):
        if len(self.receipts) >= 32 or time.monotonic() - self.start > 105:
            raise Stop("BUDGET")
        params = {}
        headers = {}
        public = name in ("NSE", "BSE", "suspended-instrument")
        if public and not keys:
            url = "https://assets.upstox.com/market-quote/instruments/exchange/" + name + ".json.gz"
        else:
            if name in ("status/NSE", "status/BSE") and not keys:
                url = "https://api.upstox.com/v2/market/" + name
            elif (name == "quotes" and 0 < len(keys) <= BATCH and len(set(keys)) == len(keys)
                  and all(KEY.fullmatch(k) for k in keys)):
                url = "https://api.upstox.com/v2/market-quote/quotes"
                params["instrument_key"] = ",".join(keys)
            else:
                raise Stop("INVALID_REQUEST")
            secret = MOUNT.read_text(encoding="ascii").strip()
            if not re.fullmatch("[!-~]+", secret):
                raise Stop("CONFIGURATION")
            headers = {"Authorization": "Bearer " + secret, "Accept": "application/json"}
        receipt = dict(source=name, requested_at=now().isoformat(), count=len(keys),
                       selection=digest(list(keys)))
        self.receipts.append(receipt)
        with self.http.get(url, params=params, headers=headers, timeout=(5, 14),
                           stream=True, allow_redirects=False) as resp:
            receipt["http"] = resp.status_code
            if resp.status_code != 200:
                raise Stop("HTTP_ERROR")
            buf = bytearray()
            for part in resp.iter_content(65536):
                buf.extend(part)
                if len(buf) > 32_000_000 or time.monotonic() - self.start > 120:
                    raise Stop("BUDGET")
        receipt.update(received_at=now().isoformat(), sha256=hashlib.sha256(buf).hexdigest())
        if buf.startswith(b"\x1f\x8b"):
            with gzip.GzipFile(fileobj=io.BytesIO(buf)) as f:
                buf = f.read(96_000_001)
            if len(buf) > 96_000_000:
                raise Stop("SIZE")
        obj = json.loads(buf, object_pairs_hook=_unique)
        if public:
            if not isinstance(obj, list) or not obj:
                raise Stop("DIRECTORY")
            return obj
        if obj.get("status") != "success" or not isinstance(obj.get("data"), dict):
            raise Stop("PROVIDER")
        return obj["data"]


def plan(report, register, index):
    if (index["status"] != "INDEXED" or register["status"] != "INDEXED"
            or digest(register) != index["register_sha"]):
        raise Stop("INDEX")
    live = {p.pending_id: p.security for p in report.pending_items}
    records = register["records"]
    refs = {r["id"]: r.get("current") for r in records}
    active = [v for v in refs.values() if v]
    # A retained evening question has no current listing. Never quote its ID.
    if (len(live) != len(report.pending_items) or len(refs) != len(records)
            or len(active) != len(set(active))
            or any(not r.get("current") and not (r.get("group") == "Parent only" and r.get("parent"))
                   for r in records)
            or any(not refs.get(i) or refs[i] not in live for i in index["technical"])):
        raise Stop("INDEX")
    return {i: (s.exchange, s.isin, s.ticker, s.series)
            for i in index["technical"] for s in [live[refs[i]]]}


def _paisa(x):
    if type(x) not in (float, int) or not 0 < x < 1e10:
        raise ValueError()
    exact = Decimal(str(x)) * 100
    n = round(exact)
    if n < 1 or abs(exact - n) > Decimal("0.09"):
        raise ValueError()
    return n


def _millis(v):
    if not re.fullmatch("[0-9]{13}", str(v)):
        raise ValueError()
    return datetime.fromtimestamp(int(v) / 1000, IST)


def observation(row, received, signal, target):
    try:
        stamp = datetime.fromisoformat(row["timestamp"])
        trade = _millis(row["last_trade_time"])
        if not stamp.tzinfo or not trade <= stamp <= received + timedelta(seconds=1):
            raise ValueError()
        stamp = stamp.astimezone(IST)
        day = stamp.date().isoformat()
        volume = row["volume"]
        lower, last, upper = [_paisa(row[k]) for k in
                              ("lower_circuit_limit", "last_price", "upper_circuit_limit")]
        if type(volume) is not int or volume < 0 or lower >= upper:
            raise ValueError()
        result = dict(quote_time=stamp.isoformat(), trade_time=trade.isoformat(), volume=volume,
                      lower_paise=lower, last_paise=last, upper_paise=upper)
        if day not in (signal, target) or day != received.date().isoformat():
            return dict(result, state="STALE")
        if not volume or trade.date() != stamp.date():
            return dict(result, state="NO_CURRENT_PRINT")
        if not lower <= last <= upper:
            return dict(result, state="OUTSIDE_RANGE")
        return dict(result, state="TARGET_PRINT" if day == target else "SIGNAL_PRINT",
                    location="LOWER" if lower == last else "UPPER" if upper == last else "INSIDE")
    except (TypeError, KeyError, ValueError, OverflowError, OSError):
        return {"state": "INVALID_QUOTE"}


def reference_ranges(listings, staged, index):
    references = {}
    archive = getattr(staged, "market_references", {})
    for i, (venue, isin, symbol, series) in listings.items():
        if venue != "NSE":
            continue
        row = archive.get((symbol, series))
        if row and digest(row) == index["technical"][i].get("snapshot_sha"):
            master = row["master_snapshot"]
            if (master["isin"], master["symbol"], master["series"]) != (isin, symbol, series):
                raise Stop("REFERENCE_IDENTITY")
            references[i] = (str(master["instrument_id"]), master.get("price_range"))
    return references


def _compare(ref, fact):
    if not ref or not ref[1] or "lower_paise" not in fact:
        return "UNVERIFIED"
    try:
        limits = tuple(Decimal(str(ref[1][k])) * 100 for k in ("lower_inr", "upper_inr"))
        if not all(v.is_finite() and v > 0 and v == round(v) for v in limits):
            return "UNVERIFIED"
        return "MATCH" if limits == (fact["lower_paise"], fact["upper_paise"]) else "DIFFERENCE"
    except (KeyError, TypeError, ArithmeticError, ValueError):
        return "UNVERIFIED"


def _collect(reader, listings, result, references):
    rows = result["by_id"]
    wanted = defaultdict(list)
    for i, (venue, isin, symbol, series) in listings.items():
        key = f"{venue}_EQ|{isin}"
        if not KEY.fullmatch(key) or not series or not symbol:
            rows[i] = {"state": "IDENTITY_HOLD"}
        else:
            wanted[key].append(i)
    if not wanted:
        return
    venues = sorted({k[:3] for k in wanted})
    active, suspended = defaultdict(list), defaultdict(list)
    for name in ["suspended-instrument", *venues]:
        for r in reader.fetch(name):
            k = r.get("instrument_key")
            if k not in wanted:
                continue
            if k != str(r.get("segment")) + "|" + str(r.get("isin")):
                raise Stop("DIRECTORY_IDENTITY")
            series, code = r.get("instrument_type"), str(r.get("exchange_token") or "")
            if name == "suspended-instrument":
                suspended[k].append((series, code))
            elif k.startswith(name + "_EQ|"):
                active[k].append((series, code, r.get("trading_symbol")))
    eligible = {}
    for k, ids in wanted.items():
        matches = active[k]
        for i in ids:
            venue, _, symbol, series = listings[i]
            state = "DIRECTORY_HOLD"
            if len(matches) == 1:
                group, code, ticker = matches[0]
                if not code.isdigit() or group != series or symbol != (code if venue == "BSE" else ticker):
                    state = "LISTING_MISMATCH"
                elif i in references and references[i][0] != code:
                    state = "TOKEN_MISMATCH"
                elif any(not s or not c or c == code or (s == group and i not in references)
                         for s, c in suspended[k]):
                    state = "SUSPENSION_CONFLICT"
                else:
                    state = "AWAITING_QUOTE"
                    eligible.setdefault(k, []).append(i)
            rows[i] = {"state": state}
    for venue in venues:
        data = reader.fetch("status/" + venue)
        status = data.get("status")
        updated = _millis(data["last_updated"])
        if (data.get("exchange") != venue or not re.fullmatch("[A-Z_]{2,48}", status)
                or updated > now() + timedelta(seconds=1)):
            raise Stop("MARKET_STATUS")
        result["market"][venue] = dict(status=status, updated=updated.isoformat(),
                                       same_day=updated.date() == now().date())
    keys = sorted(eligible)
    for start in range(0, len(keys), BATCH):
        batch = keys[start:start+BATCH]
        data = reader.fetch("quotes", batch)
        received = now()
        quotes = defaultdict(list)
        for row in data.values():
            key = row["instrument_token"]
            if key not in batch:
                raise Stop("UNEXPECTED_INSTRUMENT")
            quotes[key].append(row)
        for k in batch:
            fact = {"state": "MISSING_OR_DUPLICATE"}
            if len(quotes[k]) == 1:
                fact = observation(quotes[k][0], received, result["signal"], result["target"])
            for i in eligible[k]:
                rows[i] = dict(fact, receipt=len(result["receipts"])-1,
                               range_comparison=_compare(references.get(i), fact))


def evidence(report, register, index, processed, evening, staged=None):
    """One observation per mode, session and plan. Stored observations retain their time."""
    result = dict(status="HELD", access_clearance=False, forecast_credit=False, decisions_issued=0,
                  retain_all_pending=True, scope="Supplementary snapshot only", by_id={}, market={},
                  receipts=[], reused=False)
    try:
        if not MOUNT.is_file():
            return dict(result, status="NOT_CONFIGURED")
        listings = plan(report, register, index)
        signal, target = index["signal"], index["target"]
        day = signal if evening else target
        if now().date().isoformat() != day:
            raise Stop("HISTORICAL_REPLAY")
        if not listings:
            return dict(result, status="NO_TECHNICAL_REVIEWS")
        path = processed / ("upstox_evening.json" if evening else "upstox_morning.json")
        references = reference_ranges(listings, staged, index)
        key = digest([1, signal, target, evening, listings, references])
        if path.is_file():
            saved = json.loads(path.read_bytes())
            prior = saved["result"]
            if digest(prior) != saved["sha256"]:
                raise Stop("CHECKPOINT")
            if prior["plan"] == key:
                if (set(prior["by_id"]) != set(listings) or prior["access_clearance"]
                        or prior["forecast_credit"] or prior["decisions_issued"] or not prior["retain_all_pending"]):
                    raise Stop("CHECKPOINT")
                return dict(prior, reused=True)
        result.update(signal=signal, target=target, plan=key, started=now().isoformat(),
                      by_id={i: {"state": "NOT_OBSERVED"} for i in listings})
        reader = Reader(result["receipts"])
        try:
            _collect(reader, listings, result, references)
            result["status"] = "OBSERVED"
        except Stop as error:
            result["reason"] = str(error)
        except Exception:
            result["reason"] = "PROVIDER_OR_TRANSPORT"
        finally:
            reader.http.close()
        result["counts"] = dict(Counter(r["state"] for r in result["by_id"].values()))
        result["ended"] = now().isoformat()
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(dict(result=result, sha256=digest(result)), allow_nan=False), encoding="utf-8")
        temp.replace(path)
    except Stop as error:
        result.update(status="HELD", reason=str(error))
    except Exception:
        result.update(status="HELD", reason="INDEX_OR_STORAGE")
    return result
