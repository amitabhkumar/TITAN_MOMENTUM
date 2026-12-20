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
ADDITIONS = "sop_v3_classification_additions.json"
ADDITIONS_SHA = "aefa693ec6c1c38bcc217316a003da673f137d98984e43917567be9ea75421dc"
SME = "sop_v3_sme_profiles.json"
SME_SHA = "6b8f1fc36723ea1535c9b2f4ca48461cb9b10534a1d3c15cb7cb182d3927b9ef"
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


def additions(path, doc, cutoff, *, parent=None):
    """An independent late snapshot may add research paths. Never rewrite a decision."""
    raw = path.read_bytes()
    if digest(raw) != (ADDITIONS_SHA if parent is None else SME_SHA):
        raise ValueError("Unapproved additions receipt")
    change = json.loads(raw)
    prepared = stamp(change["prepared"])
    if (change["reference"] != REFERENCE_SHA or prepared > cutoff
            or set(change["rows"]) & doc["rows"].keys()):
        raise ValueError("Wrong parent, late or overlapping classification additions")
    if parent is not None and (not parent or change.get("parent") != ADDITIONS_SHA
                               or prepared < stamp(parent["prepared"])):
        raise ValueError("Dated parent unavailable or mismatched")
    extra = {}
    for isin, row in change["rows"].items():
        p = row["path"]
        if doc["paths"].get(p[6]) != p or stamp(row["observed"]) > prepared:
            raise ValueError("Conflicting taxonomy or future observation")
        extra[isin] = dict(basic_code=p[6], accepted_for_research=True)
    return extra, change


def load_reference(data, cutoff):
    """The accepted master has its own evidence clock, independent of the price date."""
    if data is None or not getattr(data, "staging_dir", None):
        return
    folder = processed(data)
    path = folder / REFERENCE
    data.route8_ref = {}
    data.route8_errors = []
    data.route8_returns = {}
    data.route8_limited = {}
    data.route8_additions = {}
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
        if (folder / ADDITIONS).is_file():
            try:
                extra, data.route8_additions = additions(folder / ADDITIONS, doc, cutoff)
                doc["rows"].update(extra)
            except EXCEPTIONS as exc:
                data.route8_errors.append("Supplementary classification withheld. " + str(exc)[:100])
        if (folder / SME).is_file():
            try:
                parent = data.route8_additions
                extra, change = additions(folder / SME, doc, cutoff, parent=parent)
                # Retain independent evidence clocks and identify both original receipts.
                data.route8_additions = dict(change, parent_prepared=parent["prepared"],
                                             source_sha256=SME_SHA, rows=parent["rows"] | change["rows"])
                doc["rows"].update(extra)
            except EXCEPTIONS as exc:
                data.route8_errors.append("SME classification withheld. " + str(exc)[:100])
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
    floor = getattr(listing, "action_free_from", None)
    limited = not row.adjustment_verified
    if not dates or (limited and (not floor or row.signal_session != dates[0])):
        return
    returns = {}
    for n in WINDOWS:
        if len(listing.prior) < n or len(dates) <= n:
            continue
        if [v.session_date for v in listing.prior[-n:]] != dates[n:0:-1]:
            continue
        if limited and (dates[n] < floor or not listing.signal.volume or listing.signal.volume <= 0
                        or any(not b.volume or b.volume <= 0 for b in listing.prior[-n:])):
            continue
        first = listing.prior[-n].close
        if first and first > 0:
            returns[str(n)] = (row.returns.get(str(n)) if not limited and hasattr(row, "returns")
                               else (row.close / first - 1) * 100)
    key = (row.exchange, row.ticker, row.series, row.isin)
    if limited:
        if returns:
            data.route8_limited[key] = dict(floor=floor, pct=returns)
        return
    data.route8_returns[key] = returns


def prepare(data, session, cutoff):
    load_reference(data, cutoff)
    if session and getattr(data, "route8_ref", None):
        return [str(d) for d in session_window(date.fromisoformat(session))]
    return []
