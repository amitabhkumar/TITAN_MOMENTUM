"""Separate verified NSE ETF exclusions from unresolved stock identities."""
import csv
from datetime import date, datetime, time
from hashlib import sha256
import io
import json
from pathlib import Path
import re
import zlib

from titan.pipeline.reference_checks import IST, dated_master


def _check(ok):
    if not ok:
        raise ValueError("Unverified ETF evidence")


def _read(folder, day, cutoff):
    meta = json.loads((folder / "ingest_summary.json").read_bytes())
    reference = meta["steps"]["reference_data"]["manifest"]
    rec = reference["fetches"]["etf_list"]
    expected = date.fromisoformat(day)
    name = f"etf_list_{expected:%d%m%Y}.csv"
    morning = folder.parent.name == "ingest-morning"
    _check(rec["status"] == "ok" and rec["method"] == "NSE_VISIBLE_PAGE"
           and rec["file"] == name and rec["source_url"] in {
               "https://www.nseindia." + domain + "/market-data/exchange-traded-funds-etf"
               for domain in ("com", "in")})
    stamp = datetime.fromisoformat(rec["as_of"])
    start = datetime.fromisoformat(reference["generated_at_ist"])
    end = datetime.fromisoformat(meta["finished_at_ist"])
    _check(all(t.utcoffset() is not None for t in (stamp, start, end, cutoff))
           and stamp.astimezone(IST).date() == expected
           and stamp >= datetime.combine(expected, time(15, 30), IST)
           and stamp <= end <= cutoff and start <= end
           and start.astimezone(IST).date().isoformat() == folder.name
           and end.astimezone(IST).date().isoformat() == folder.name)
    if morning:
        _check(folder.name > day and rec["edition_scope"] == "PRIOR_CLOSE_EXCLUSIONS_ONLY")
    else:
        _check(folder.name == day and rec["edition_scope"] == "SAME_DAY")
    raw = (folder / "reference_data" / name).read_bytes()
    _check(0 < len(raw) <= 2_000_000 and sha256(raw).hexdigest() == rec["sha256"])
    data = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), strict=True))
    funds = {r["SYMBOL"].strip() for r in data}
    _check(type(rec["rows"]) is int and len(funds) == len(data) == rec["rows"] > 0
           and all(s and s == s.upper() for s in funds))
    master = dated_master(folder, day, cutoff)
    master_file = f"NSE_CM_security_{expected:%d%m%Y}.csv.gz"
    [evidence] = [r for r in meta["steps"]["nse_reports"]["manifest"]["datasets"]
                  if r.get("filename") == master_file]
    return funds, master, dict(source=name, as_of=rec["as_of"], edition=rec["edition_scope"],
                               etf_sha256=rec["sha256"], master_sha256=evidence["sha256"])


def partition(staged, history, cutoff):
    """A held or conflicting stock never disappears based on a ticker alone."""
    pairs = set(history.unmatched)
    day = history.signal_session
    receipt = dict(session=day, raw_count=len(pairs), excluded=[], remaining=len(pairs))
    if not pairs or not day:
        return set(), dict(receipt, status="NO_INPUT")
    try:
        folder = Path(staged.staging_dir)
        _check(date.fromisoformat(day).isoformat() == day)
        if folder.parent.name == "ingest-morning":
            prior = folder.parent.parent / "ingest-eod" / day
            if (prior / "reference_data" / f"etf_list_{date.fromisoformat(day):%d%m%Y}.csv").is_file():
                folder = prior
        funds, master, proof = _read(folder, day, cutoff)
        claimed = {item.security.ticker for item in history.listings
                   if item.security.exchange == "NSE"}
        excluded = {(symbol, series) for symbol, series in pairs
                    if series == "EQ" and symbol in funds and symbol not in claimed
                    and re.fullmatch(r"INF[A-Z0-9]{8}[0-9]", master.get((symbol, series), ""))}
    except (OSError, EOFError, ValueError, TypeError, KeyError, IndexError,
            AttributeError, OverflowError, csv.Error, zlib.error) as exc:
        return set(), dict(receipt, status="UNVERIFIED", reason=type(exc).__name__)
    receipt.update(proof, status="CHECKED", remaining=len(pairs - excluded),
                   excluded=sorted("/".join(k) for k in excluded))
    return excluded, receipt
