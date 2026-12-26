"""R92. Classify verified, already collected ownership filings for dated evidence only.

No network, inference of beneficial ownership, trading clearance or settlement.
The original qualification remains immutable. Use the signed-off archive hash and
actual decision cutoff when binding an optional, separately verified BSE master.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import zipfile
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime

from titan.ingest.ownership_selection import IST, header

TYPES = {"Quarterly": "b", "Half yearly": "b",
         "Pre-listing": "a", "Capital Restructuring": "c"}
SOURCE = "https://www.bseindia.com/downloads/Help/file/scrip.zip"


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _sha(b):
    return hashlib.sha256(b).hexdigest()


def _ist(value):
    t = datetime.fromisoformat(value)
    return t.replace(tzinfo=IST) if t.tzinfo is None else t.astimezone(IST)


@dataclass(frozen=True)
class DatedMaster:
    day: date
    as_of: datetime
    sha256: str
    pairs: dict
    statuses: dict = field(default_factory=dict)


def read_master(blob, manifest, expected_sha256, cutoff):
    """Use the date in a validated export. Reject request-date substitutions."""
    _require(cutoff.utcoffset() is not None, "Undated cutoff")
    day = date.fromisoformat(manifest["report_date"])
    _require(manifest["dataset"] == "regulatory_files"
             and manifest["status"] == "VALIDATED_DATED_RECORDS"
             and manifest["record_dates_match"] is True
             and day.isoformat() == manifest["requested_report_date"]
             and day <= cutoff.astimezone(IST).date(), "Unverified report date")
    entries = [x for x in manifest["downloads"] if x["source_url"] == SOURCE]
    _require(len(entries) == 1, "Ambiguous SCRIP receipt")
    entry = entries[0]
    retrieved = datetime.fromisoformat(entry["retrieved_at"])
    _require(retrieved.utcoffset() is not None and
             day <= retrieved.astimezone(IST).date() and retrieved <= cutoff
             and entry["bytes"] == len(blob)
             and entry["sha256"] == _sha(blob) == expected_sha256, "Unbound SCRIP")
    name = day.strftime("SCRIP/BSE_EQ_SCRIP_%d%m%Y.csv")
    members = [m for m in manifest["archive_members"]
               if m["archive"] == entry["file"] and m["member"] == name]
    _require(len(members) == 1, "Missing dated member")
    m = members[0]
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        _require(z.namelist().count(name) == 1 and
                 z.getinfo(name).file_size == m["bytes"] <= 32 * 1024**2, "Invalid member")
        raw = z.read(name)
    _require(_sha(raw) == m["sha256"], "Changed member")
    rows = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    _require(rows.fieldnames and len(set(rows.fieldnames)) == len(rows.fieldnames)
             and {"FinInstrmId", "ISIN"} <= set(rows.fieldnames), "Invalid security columns")
    pairs = defaultdict(list)
    statuses = defaultdict(list)
    for row in rows:
        _require(None not in row and row.get("FinInstrmId") and row["ISIN"] is not None,
                 "Incomplete security row")
        code = row["FinInstrmId"].strip()
        pairs[code].append(row["ISIN"].strip())
        statuses[code].append((row.get("Sts") or "").strip())
    _require(pairs and sum(map(len, pairs.values())) + 1 == m["line_count"], "Truncated master")
    return DatedMaster(day, cutoff, expected_sha256,
                       {k: tuple(v) for k, v in pairs.items()},
                       {k: tuple(v) for k, v in statuses.items()})


def table_evidence(tables):
    """Summarize inside the verified parse/restore path. Keep no bulk table copies."""
    try:
        h = header(tables)
        regs = [v for k, v in (x for x in tables[0] if len(x) == 2)
                if k.strip().casefold() == "shareholding pattern filed under"]
        letter = TYPES.get(h["filing_type"])
        _require(letter and len(regs) == 1 and
                 re.sub(r"\s+", "", regs[0]).lower() == f"regulation31(1)({letter})",
                 "Unverified filing purpose")
        day = date.fromisoformat(h["body_end"])
        event_day = None
        if letter == "b":
            ends = {(3, 31), (9, 30)}
            if h["filing_type"] == "Quarterly":
                ends.update({(6, 30), (12, 31)})
            _require((day.month, day.day) in ends, "Nonstandard reporting date")
        else:
            events = [v for k, v in (x for x in tables[0] if len(x) == 2)
                      if k.lower().startswith("date of allotment")]
            _require(len(events) == 1, "Ambiguous event date")
            event_day = datetime.strptime(events[0], "%d-%m-%Y").date()
            if letter == "c":
                _require(event_day <= day, "Future restructuring cannot establish holdings")
        counts = {}
        for row in tables[2]:
            if len(row) < 8:
                continue
            key = row[0] or row[1]
            if key not in {"(A)", "(B)", "(C)", "(C1)", "(C2)", "Total"}:
                continue
            field = row[6].strip()
            _require(key not in counts and (field.isascii() and field.isdecimal()
                     or field == "" and key != "Total"), "Invalid share count")
            counts[key] = int(field or 0)
        c = counts["(C1)"] + counts["(C2)"]
        _require(counts["(C)"] in (0, c) and counts["Total"] > 0
                 and counts["(A)"] + counts["(B)"] + c == counts["Total"], "Totals differ")
        symbols = {v.strip() for k, v in (x for x in tables[0] if len(x) == 2)
                   if k.strip().casefold() == "nse symbol"}
        return dict(valid=True, header=h, filed_under=regs[0], shares=counts,
                    filing_nse_symbol=next(iter(symbols)) if len(symbols) == 1 else "",
                    event_day=event_day.isoformat() if event_day else None,
                    holdings_sha256=_sha(json.dumps(tables[1:], separators=(",", ":")).encode()))
    except (KeyError, TypeError, IndexError, AttributeError, ValueError):
        return dict(valid=False, reason="unverified_type_date_or_totals")


def review_batch(rows, target, *, master=None, expected=None):
    """Return one sidecar decision per URL. No mutation, access or re-collection.

    rows are verified R91 receipts plus table_evidence. Include the selected
    companion filings for ties. expected contains the original index selection.
    """
    day = date.fromisoformat(target)
    end = day.replace(month=(day.month - 1) // 3 * 3 + 1, day=1).toordinal() - 1
    quarter = date.fromordinal(end)
    if master is not None:
        _require(master.as_of.astimezone(IST).date() == day, "Review date mismatch")
    expected = rows if expected is None else expected
    def key(r):
        return (r["scrip_code"], _ist(r["publication_time"]).replace(second=0, microsecond=0))
    groups, seen, output = defaultdict(list), {}, {}
    for x in expected:
        groups[key(x)].append(x["url"])
        _require(x["url"] not in seen, "Duplicate planned filing")
        seen[x["url"]] = x
    by_url = {r["url"]: r for r in rows}
    _require(len(by_url) == len(rows) and by_url.keys() <= seen.keys(), "Duplicate or unplanned filing")
    for url, r in by_url.items():
        item = seen[url]
        code, minute = key(r)
        h = r["ownership_header"]
        proof = r.get("table_evidence", {})
        q = r["qualification"]
        flags = set(q["holds"])
        kind, isin = h["filing_type"], h["body_isin"]
        event = TYPES.get(kind) in ("a", "c")
        reasons = flags - {"nonperiodic_or_unknown", "earlier_period",
                           "tied_publication", "tied_revision", "identity_unconfirmed"}
        if ("nonperiodic_or_unknown" in flags) != event:
            reasons.add("purpose_mismatch")
        if not (proof.get("valid") and proof.get("header") == h and
                q.get("header") == h and q.get("selection") == item.get("selection") and
                code == h["body_code"] == item["scrip_code"] and
                r["index_end_date"] == item["index_end_date"] and
                r["publication_time"] == item["publication_time"] and
                re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", isin or "") and kind in TYPES):
            reasons.add("unverified_document")
        try:
            period = date.fromisoformat(h["body_end"])
            if period.isoformat() != item["index_end_date"][:10] or period > minute.date():
                reasons.add("date_mismatch")
        except (TypeError, ValueError):
            period = None
            reasons.add("invalid_period")
        if minute.date() > day or (master and _ist(r["publication_time"]) > master.as_of):
            reasons.add("after_cutoff")
        if master:
            ids = master.pairs.get(code, ())
            if len(ids) != 1:
                reasons.add("identity_missing_or_ambiguous")
            elif ids[0] != isin:
                reasons.add("identity_mismatch")
            if period and period > master.day:
                reasons.add("reference_predates_period")
        elif "identity_unconfirmed" in flags:
            reasons.add("identity_unconfirmed")
        companions = [v for v in groups[key(r)] if v != url]
        if (flags & {"tied_publication", "tied_revision"}) and not companions:
            reasons.add("missing_companion")
        same = False
        for peer in companions:
            other = by_url.get(peer, {})
            t = other.get("table_evidence", {})
            oh = other.get("ownership_header", {})
            if (not t.get("valid") or t.get("header") != oh or oh.get("body_code") != code
                    or oh.get("body_isin") != isin or oh.get("body_end") != seen[peer]["index_end_date"][:10]
                    or other.get("publication_time") != seen[peer]["publication_time"]
                    or (master and _ist(other["publication_time"]) > master.as_of)):
                reasons.add("unverified_companion")
            elif oh["body_end"] == h["body_end"]:
                if not proof.get("holdings_sha256") or t.get("holdings_sha256") != proof["holdings_sha256"]:
                    reasons.add("competing_revision")
                else:
                    same = True
        role = "event_only" if event else "previous_period"
        if not event and period == quarter:
            role = "quarter_ended"
        if not event and period and period > quarter:
            reasons.add("quarter_in_progress")
        if flags & {"tied_revision"} and not same:
            reasons.add("revision_not_reconciled")
        permitted = not reasons
        observation = None
        if permitted:
            observation = _sha("|".join([code, isin, h["body_end"], proof["holdings_sha256"]]).encode())
        output[url] = dict(role=role if permitted else "held", holds=sorted(reasons),
                           evidence_key=observation, shared_observation=same and permitted,
                           event_date_as_filed=proof.get("event_day"), implementation_verified=False,
                           reference_date=master.day.isoformat() if master else None,
                           reference_scope="dated_scrip" if master else "R91_reference_only",
                           current_position_verified=False, settlement_verified=False,
                           trade_clearance=False)
    return output
