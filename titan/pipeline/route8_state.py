"""Dated reference, aligned price windows and checksummed research evidence."""
from __future__ import annotations

import hashlib
import json
import os
from datetime import date, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

from titan.storage.eod_history import session_window

WINDOWS = (1, 3, 5, 20)
REFERENCE = "sop_v3_route8_reference.json"
REFERENCE_SHA = "b8310914c016001abd537e52bd92ee699eb9fb62d96b3663ec88b9e79bb70522"
FEED = "sop_v3_route8_inputs.json"
CONTEXT = "sop_v3_route8_context.json"
EXCEPTIONS = (OSError, ValueError, TypeError, LookupError, AttributeError, OverflowError)


def digest(b):
    return hashlib.sha256(b).hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def stamp(value):
    dt = datetime.fromisoformat(value)
    if dt.utcoffset() is None:
        raise ValueError("Timestamp without offset")
    return dt


def processed(data):
    return data.staging_dir.parent.parent.parent / "processed"


def read(path):
    record = json.loads(path.read_bytes())
    if digest(encode(record["payload"])) != record["sha256"]:
        raise ValueError("Invalid receipt")
    return record["payload"]


def write(path, payload):
    raw = encode(dict(payload=payload, sha256=digest(encode(payload))))
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temp.write(raw)
        temp.flush()
        os.fsync(temp.fileno())
    try:
        os.replace(temp.name, path)
    finally:
        Path(temp.name).unlink(missing_ok=True)
    return digest(raw)


def load_reference(data, cutoff):
    """The accepted master has its own evidence clock, independent of the price date."""
    if data is None or not getattr(data, "staging_dir", None):
        return
    folder = processed(data)
    path = folder / REFERENCE
    data.route8_ref = {}
    data.route8_errors = []
    data.route8_returns = {}
    data.route8_summary = None
    if not path.is_file():
        return
    try:
        raw = path.read_bytes()
        if digest(raw) != REFERENCE_SHA:
            raise ValueError("Unexpected reference hash, review the new reference before use")
        doc = json.loads(raw)
        if stamp(doc["evidence_recorded_IST"]) > cutoff:
            raise ValueError("Four-layer evidence arrived after the cutoff")
        for i, r in doc["rows"].items():
            if not r["accepted_for_research"]:
                continue
            path = doc["paths"][r["basic_code"]]
            existing = getattr(data, "classifications", {}).get(i, {})
            if (i in getattr(data, "classification_conflicts", set()) or
                    getattr(data, "classification_review", {}).get(i) == "Conflict" or any(
                    existing.get(k) not in (None, "", path[n]) for k, n in
                    (("macro", 1), ("sector", 3), ("industry", 5), ("basic_code", 6), ("basic_industry", 7)))):
                data.route8_errors.append(f"{i} conflicting industry evidence")
                continue
            data.route8_ref[i] = path
        data.route8_ref_time = doc["evidence_recorded_IST"]
        data.route8_ref_day = doc["snapshot"]
        data.route8_scope = doc["scope"]
    except EXCEPTIONS as exc:
        data.route8_ref = {}
        data.route8_errors.append(str(exc)[:160])


def collect_returns(data, listing, row, dates):
    """Consume the already adjusted history in chronological order. No second price pass."""
    if not dates or not row.adjustment_verified:
        return
    returns = {}
    for n in WINDOWS:
        if len(listing.prior) < n or len(dates) <= n:
            continue
        if [v.session_date for v in listing.prior[-n:]] != dates[n:0:-1]:
            continue
        first = listing.prior[-n].close
        if first and first > 0:
            returns[str(n)] = (row.returns.get(str(n)) if hasattr(row, "returns")
                               else (row.close / first - 1) * 100)
    data.route8_returns[(row.exchange, row.ticker, row.series, row.isin)] = returns


def prepare(data, session, cutoff):
    load_reference(data, cutoff)
    if session and getattr(data, "route8_ref", None):
        return [str(d) for d in session_window(date.fromisoformat(session))]
    return []
