"""Compact evidence from the existing post-market capture. Never an EOD or trading input."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from math import isfinite
import logging
import re
from zoneinfo import ZoneInfo

from titan.pipeline.review_contract import parse

IST = ZoneInfo("Asia/Kolkata")
LOG = logging.getLogger(__name__)
SOURCES = {
    "market_quotes": "https://api.bseindia.com/BseIndiaAPI/api/GetMktData/w?strType=AllMkt&strfilter=All&ordcol=TT",
    "high_low": "https://api.bseindia.com/BseIndiaAPI/api/MktHighLowDataNew/w?scripcode=&HLflag=null&Grpcode=&indexcode=&EQflag=1",
}


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _stamp(raw, day, *, local=False):
    _check(isinstance(raw, str) and "T" in raw, "timestamp")
    dt = datetime.fromisoformat(raw)
    if local and dt.tzinfo is None:
        dt = dt.replace(tzinfo=IST)
    _check(dt.utcoffset() is not None and dt.astimezone(IST).date().isoformat() == day, "session")
    return dt.astimezone(IST)


def _read(path, receipt):
    data = path.read_bytes()
    _check(len(data) == receipt["bytes"] and sha256(data).hexdigest() == receipt["sha256"], "file integrity")
    return parse(data)


def _positive(value):
    _check(not isinstance(value, bool), "numeric field")
    n = float(value)
    _check(isfinite(n) and n > 0, "missing or nonpositive value")
    return n


def _extract(rows, name, day, retrieved):
    """Preserve the venue and source code. No inference about instrument type, access or fills."""
    is_quote = name == "market_quotes"
    ident = "scrip_cd" if is_quote else "SCRIP_CD"
    codes = [str(row[ident]) for row in rows]
    _check(len(set(codes)) == len(rows) and all(re.fullmatch("[0-9]{6}", c) for c in codes),
           "ambiguous identity")
    out, held = [], []
    for code, row in zip(codes, rows):
        try:
            stamp = _stamp(row["dt_tm"], day, local=True)
            _check(stamp <= retrieved, "future observation")
            if is_quote:
                file_at = _stamp(row["FileDTTM"], day, local=True)
                _check(stamp <= file_at <= retrieved, "file time")
                vol, trades = _positive(row["trd_vol"]), _positive(row["nooftrd"])
                _check(vol.is_integer() and trades.is_integer(), "volume or count")
                last = _positive(row["ltradert"])
                low, high, op = [_positive(row[k]) for k in ("lowrate", "highrate", "openrate")]
                _check(low <= last <= high and low <= op <= high, "price range")
                prior = _positive(row["prevdayclose"]) if row.get("prevdayclose") not in (None, 0, "") else None
                out.append([code, stamp.isoformat(), file_at.isoformat(), last, prior, op, high, low,
                            int(vol), int(trades)])
            else:
                key = "Cur52wk" + ("High" if name == "52_week_high" else "Low")
                event = _stamp(row[key + "DT"], day, local=True)
                _check(event <= stamp, "future extreme")
                out.append([code, stamp.isoformat(), event.isoformat(), _positive(row[key])])
        except (TypeError, KeyError, ValueError, OverflowError):
            held.append(code)
    cols = ["bse_code", "row_time_ist"]
    cols += (["file_time_ist", "last_inr", "reported_previous_inr", "open_inr", "high_inr",
              "low_inr", "reported_volume", "reported_trades"] if is_quote else ["event_time_ist", "level_inr"])
    return dict(source_rows=len(rows), usable=len(out), columns=cols, rows=out,
                held_codes=held, hold_reason="Missing or inconsistent time, price or participation")


def _section(folder, summary, dataset, day, cutoff):
    start, end = [_stamp(summary[key], day) for key in ("started_at_ist", "finished_at_ist")]
    _check(start <= end <= cutoff, "capture outside cutoff")
    manifest = summary["steps"]["bse_postmarket_snapshots"]["manifest"]
    _check(manifest["requested_report_date"] == day, "manifest session")
    part, = [m for m in manifest["datasets"] if m["dataset"] == dataset]
    _check(part["requested_report_date"] == day and part["status"] == "VALIDATED_SNAPSHOT"
           and part["page_http_status"] == 200 and part["access_errors"] == [], "unverified source")
    source = SOURCES[dataset]
    targets = (("market_quotes", "Table"),) if dataset == "market_quotes" else (
        ("52_week_high", "Table"), ("52_week_low", "Table1"))
    responses = [r for r in part["responses"] if r.get("url") == source]
    _check(responses and all(r["http_status"] == 200 and r["method"] == "GET" for r in responses),
           "response evidence")
    # The collector exports its last matching response. Bind every row to that body.
    response = responses[-1]
    _check("capture_error" not in response, "response capture")
    recorded = _stamp(response["retrieved_at"], day)
    finished = _stamp(part["finished_at"], day)
    if "response_clock" in part:
        _check(part["response_clock"] == "RESPONSE_AND_BODY_V1", "unknown response clock")
        observed = _stamp(response["response_observed_at"], day)
        retrieved = recorded.isoformat()
        basis = "BODY_READ"
    else:
        # Earlier collectors called the observation retrieved_at before reading the body.
        # Only a verified dataset finish bounds that read. Never backfill an exact time.
        _check("response_observed_at" not in response, "missing clock version")
        observed = recorded
        retrieved = None
        basis = "LEGACY_OBSERVATION_ONLY"
    _check(start <= _stamp(part["started_at"], day) <= observed <= recorded <= finished <= end,
           "response window")
    _check(re.fullmatch(r"response_[0-9]+[.]json", response["file"]), "filename")
    body = _read(folder / response["file"], response)
    out = dict(source=source, retrieved_at_ist=retrieved, source_file=response["file"],
               response_observed_at_ist=observed.isoformat(), retrieval_basis=basis,
               retrieval_upper_bound_ist=retrieved or finished.isoformat(),
               source_sha256=response["sha256"], tables={})
    _check(len(part["exports"]) == len(targets), "export count")
    for (name, table), export in zip(targets, part["exports"]):
        _check(export["source_url"] == source and export["rows"] == len(body[table]) > 0, "table scope")
        files = [f for f in export["files"] if f["file"].endswith(".json")]
        rows = []
        for i, f in enumerate(files, 1):
            suffix = "_part%03d" % i if len(files) > 1 else ""
            _check(f["file"] == name + suffix + ".json" and f["first_row"] == len(rows)+1, "part order")
            rows.extend(_read(folder / f["file"], f))
            _check(f["last_row"] == len(rows), "part length")
        _check(rows == body[table], "export mismatch")
        out["tables"][name] = dict(_extract(rows, name, day, observed),
                                   export_sha256=[f["sha256"] for f in files])
    counts = [t["usable"] for t in out["tables"].values()]
    out["status"] = ("UNAVAILABLE" if not any(counts) else
                     "PARTIAL" if any(t["held_codes"] for t in out["tables"].values()) else "PROVISIONAL")
    return out


def snapshot(staging, day, cutoff):
    """Never replace a missing official close or treat absent data as an empty population."""
    root = staging / "ingest-postmarket" / day
    result = dict(session=day, venue="BSE", status="UNAVAILABLE", sections={},
                  scope="All returned instruments. Type, identity, adjustments and trading access require separate checks.",
                  time_basis="BSE timestamps without an offset interpreted as IST. Last rate is not an official close.",
                  official_close=False, eligible_for_recall=False, trade_clearance=False, forecast_credit=False)
    errors = (OSError, TypeError, KeyError, IndexError, ValueError, OverflowError, AttributeError)
    try:
        raw = (root / "ingest_summary.json").read_bytes()
        doc = parse(raw)
        _check(doc["job"] == "ingest-postmarket" and doc["date_tag"] == day and doc["is_trading_day"] is True
               and cutoff.utcoffset() is not None and cutoff.astimezone(IST).date().isoformat() == day,
               "foreign capture")
        result.update(summary_sha256=sha256(raw).hexdigest(), cutoff_ist=cutoff.isoformat())
    except errors as exc:
        return dict(result, reason="UNVERIFIED_CAPTURE_" + type(exc).__name__)
    for kind in SOURCES:
        try:
            folder = root / "bse_postmarket_snapshots" / kind
            part = _section(folder, doc, kind, day, cutoff)
        except errors as exc:
            part = dict(status="UNAVAILABLE", reason="UNVERIFIED_SECTION_" + type(exc).__name__)
        result["sections"][kind] = part
    counts = Counter(s["status"] for s in result["sections"].values())
    if counts["PROVISIONAL"] == len(SOURCES):
        result["status"] = "PROVISIONAL"
    elif counts["UNAVAILABLE"] < len(SOURCES):
        result["status"] = "PARTIAL"
    LOG.info("TITAN_BSE_REVIEW session=%s sections=%s official_close=False", day, dict(counts))
    return result


def evidence_note(packet, continuity):
    """Keep a dated inventory visible in the frozen record if the publication is held."""
    from titan.pipeline.review_contract import digest
    rows = [f"BSE observations for {packet['session']} ({packet['status']})."]
    for dataset, section in packet["sections"].items():
        if "tables" not in section:
            rows.append(f"{dataset} unavailable.")
        for name, table in section.get("tables", {}).items():
            stamp = section["retrieved_at_ist"]
            when = (f"retrieved at {stamp}" if stamp else
                    f"retrieved by {section['retrieval_upper_bound_ist']} (exact time unknown)")
            rows.append(f"{name} {table['usable']}/{table['source_rows']} {when}.")
    if "frozen_only_pending" in continuity:
        count = len(continuity["frozen_only_pending"])
        rows.append(f"Separate morning inventory of {count} rows. Publication unverified. Overlap unknown.")
    rows.append("Provisional, mixed instruments. No official close, accuracy or access inference.")
    rows.append("Observation SHA256 " + digest(packet))
    return " ".join(rows)
