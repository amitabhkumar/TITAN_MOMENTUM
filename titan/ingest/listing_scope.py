"""Read-only exchange context for R92 ownership evidence.

A holding belongs to a dated issuer filing. It does not transfer to a new
instrument, venue or merger successor. No path in this module grants access.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from urllib.parse import urlparse

from titan.ingest.ownership_selection import IST

REGISTER = "https://www.bseindia.com/corporates/Delist_Comp"
TYPES = {"Compulsory Delisting": "compulsory_delisting",
         "AMALGAMATION/ MERGER": "merger_delisting"}
BSE_STATES = {"S": "suspended", "A": "active_flag_only", "I": "inactive"}
MAX_MASTER = 48 * 1024 * 1024


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(b):
    return hashlib.sha256(b).hexdigest()


def instant(value):
    dt = datetime.fromisoformat(value)
    require(dt.utcoffset() is not None, "Missing observation timezone")
    return dt.astimezone(IST)


@dataclass(frozen=True)
class NSE:
    day: date
    observed: datetime
    sha256: str
    by_isin: dict
    by_symbol: dict


def read_nse(blob, receipt, expected_hash, cutoff):
    """Load the original compressed archive only with its separate dated pin."""
    day = date.fromisoformat(receipt["file_date"])
    name = day.strftime("NSE_CM_security_%d%m%Y.csv.gz")
    received = instant(receipt["retrieved_at"])
    url = urlparse(receipt["source_url"])
    require(cutoff.utcoffset() is not None and day <= received.date() and received <= cutoff,
            "Invalid NSE cutoff")
    require(receipt["status"] == "VALIDATED_DOWNLOAD" and receipt["filename"] == name
            and url.scheme == "https" and url.netloc in {"nsearchives.nseindia.com", "nsearchives.nseindia.in"}
            and url.path == "/content/cm/" + name and not url.query and not url.fragment
            and receipt["bytes"] == len(blob) <= MAX_MASTER
            and digest(blob) == receipt["sha256"] == expected_hash, "Unbound NSE input")
    with gzip.GzipFile(fileobj=io.BytesIO(blob)) as f:
        raw = f.read(MAX_MASTER + 1)
    require(len(raw) == receipt["csv_bytes"] <= MAX_MASTER and digest(raw) == receipt["csv_sha256"],
            "Changed or oversized NSE file")
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    require(reader.fieldnames and len(set(reader.fieldnames)) == len(reader.fieldnames)
            and {"ISIN", "TckrSymb", "SctySrs"} <= set(reader.fieldnames), "NSE schema mismatch")
    by_isin, by_symbol = defaultdict(list), defaultdict(set)
    n = 0
    for r in reader:
        n += 1
        require(None not in r and all(isinstance(r[k], str) for k in ("ISIN", "TckrSymb", "SctySrs")),
                "Malformed NSE security")
        i, ticker, series = (r[k].strip().upper() for k in ("ISIN", "TckrSymb", "SctySrs"))
        if i and ticker and series:
            by_isin[i].append((ticker, series))
            by_symbol[ticker].add(i)
    require(n == receipt["rows"] and by_isin, "Incomplete NSE universe")
    return NSE(day, received, expected_hash, dict(by_isin), dict(by_symbol))


def verified_register(data, pin, cutoff):
    """Parse separately reviewed BSE register rows. A hash alone proves no source."""
    require(cutoff.utcoffset() is not None and digest(data) == pin, "Unbound register")
    obj = json.loads(data)
    observed = instant(obj["observed_ist"])
    require(obj["source"] == REGISTER and obj["security_type"] == "Equity"
            and observed <= cutoff, "Wrong venue, scope or time")
    start, end = [date.fromisoformat(obj[x]) for x in ("from", "through")]
    require(start <= end <= observed.date(), "Invalid register window")
    output = {}
    for x in obj["rows"]:
        key = x["code"]
        day = date.fromisoformat(x["delisted"])
        require(key not in output and re.fullmatch(r"\d{6}", key) and x["issuer"].strip()
                and x["reason"] in TYPES and start <= day <= end, "Unverified register row")
        output[key] = dict(x, observed_ist=observed.isoformat(), register_sha256=pin)
    return output


def normalize(name):
    s = re.sub(r"[^a-z0-9]", "", name.lower())
    return re.sub(r"(limited|ltd)$", "", s)


def check(row, bse, nse, events, cutoff):
    """Interpret each venue separately. Missing records stay unknown."""
    require(cutoff.utcoffset() is not None, "Undated review")
    h = row["ownership_header"]
    code, isin = row["scrip_code"], h["body_isin"]
    require(re.fullmatch(r"\d{6}", code) and h["body_code"] == code
            and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", isin)
            and h["body_end"] == row["index_end_date"][:10], "Filing mismatch")
    pub = datetime.fromisoformat(row["publication_time"])
    pub = pub.replace(tzinfo=IST) if pub.tzinfo is None else pub.astimezone(IST)
    period = date.fromisoformat(h["body_end"])
    require(period <= pub.date() and pub <= cutoff, "Future filing")
    flags = []
    bse_state, nse_state = "unobserved", "unobserved"
    other, matches = (), ()
    if bse is not None:
        require(bse.as_of <= cutoff and bse.day <= cutoff.astimezone(IST).date(), "Future BSE data")
        other = bse.pairs.get(code, ())
        states = bse.statuses.get(code, ())
        if not other:
            bse_state = "absent"
        elif len(other) != 1 or len(states) != 1:
            bse_state = "ambiguous"
        else:
            bse_state = BSE_STATES.get(states[0], "unclassified")
            if other[0] != isin:
                flags.append("different_bse_isin")
        if period > bse.day:
            flags.append("bse_predates_period")
    event = (events or {}).get(code)
    disposition = "unverified_listing"
    if event:
        when = date.fromisoformat(event["delisted"])
        require(code == event["code"] and event["reason"] in TYPES
                and when <= instant(event["observed_ist"]).date()
                and instant(event["observed_ist"]) <= cutoff and normalize(row["issuer"])
                and normalize(event["issuer"]) == normalize(row["issuer"]), "Cross-issuer or future event")
        if bse is not None and bse.day >= when and bse_state != "absent":
            flags.append("post_event_security_row")
        elif period >= when:
            flags.append("post_event_filing")
        else:
            disposition = TYPES[event["reason"]]
    elif bse_state in {"suspended", "inactive"}:
        disposition = bse_state
    elif bse_state == "active_flag_only" and not flags:
        disposition = "active_flag_only"
    if nse is not None:
        require(nse.observed <= cutoff and nse.day <= cutoff.astimezone(IST).date(), "Future NSE data")
        matches = nse.by_isin.get(isin, ())
        nse_state = "isin_present" if matches else "absent"
        ticker = row.get("filing_nse_symbol", "").strip().upper()
        if ticker and ticker not in ("NOTLISTED", "NA", "N/A", "-"):
            if ticker in nse.by_symbol and isin not in nse.by_symbol[ticker]:
                flags.append("different_nse_isin")
            if matches and ticker not in {x[0] for x in matches}:
                flags.append("nse_symbol_mismatch")
        elif ticker == "NOTLISTED" and matches:
            flags.append("filing_venue_discrepancy")
        if len(set(matches)) != len(matches):
            flags.append("duplicate_nse_row")
        if period > nse.day:
            flags.append("nse_predates_period")
    return dict(bse_as_of=bse.day.isoformat() if bse else None,
                bse_status=bse_state, bse_reference_isins=list(other),
                bse_disposition=disposition, nse_as_of=nse.day.isoformat() if nse else None,
                nse_status=nse_state, nse_series=sorted(set(matches)), review_flags=flags,
                approved_for_current_ownership=False, historical_record_retained=True,
                identity_auto_substitution=False, trading_permission="unverified",
                transfer_to_successor=False, settlement_verified=False)
