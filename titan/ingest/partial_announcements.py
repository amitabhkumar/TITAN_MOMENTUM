"""Read-only evidence from an observed traversal with unresolved count changes.

A failed capture can establish individual observations. It can never establish
the absence of a filing, advance a watermark or authorize a publication.
"""
from collections import defaultdict
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
import re
from urllib.parse import parse_qs

from titan.ingest.bse_data import _same_announcement_page, page_blocked
from titan.pipeline.review_contract import IST, parse

_UI = "https://www.bseindia.com/corporates/ann.html"
_ENDPOINT = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
_CROSSOVER = "ValueError: Unbounded or unverified announcement ROWCNT"
_RETURN_ONLY = "ValueError: Return crossed original announcement page boundary"
_ERRORS = {
    _RETURN_ONLY,
    _CROSSOVER,
    "ValueError: Unobserved announcement position",
    "ValueError: Unconfirmed announcement pivot or final total",
    "ValueError: Uncorroborated announcement return",
    "ValueError: Missing independent announcement count anchors",
    "ValueError: Ambiguous announcement count recurrence",
    "ValueError: Unconfirmed final announcement total",
}


def _check(ok):
    if not ok:
        raise ValueError("Partial announcement evidence not authenticated")


def _stamp(value):
    t = datetime.fromisoformat(value)
    _check(t.utcoffset() is not None)
    return t.astimezone(IST)


def _bytes(path, ref=None):
    _check(not path.is_symlink() and path.is_file() and 0 < path.stat().st_size <= 50_000_000)
    b = path.read_bytes()
    if ref is not None:
        _check(ref["file"] == path.name and ref["bytes"] == len(b)
               and ref["sha256"] == sha256(b).hexdigest())
    return b


def _shape(group, error):
    """Accept an interrupted return only at a verified one-page upward crossing.

    Keep the original turn and sequence. The last count sizes diagnostics only.
    Each receipt and its underlying body are checked independently below.
    """
    requests, total = group["requests"], group["expected_rows"]
    _check(type(total) is int and 0 < total <= 50_000)
    pages = (total + 49) // 50
    if error == _RETURN_ONLY:
        split = group["return_boundary_at"]
        counts = [r["official_rows"] for r in requests]
        _check(type(split) is int and pages >= 3 and pages <= split < len(counts) == 2 * pages - 1
               and group["first_page_rows"] == 50
               and all(type(c) is int and 0 < c <= 50_000 for c in counts)
               and all((c + 49) // 50 == pages + int(i >= split) for i, c in enumerate(counts))
               and max(counts[:split]) == total and max(counts) == group["return_boundary_high"]
               and max(counts) - min(counts) < 50)
        return pages, max(counts)
    if error != _CROSSOVER:
        _check(pages >= 2 and len(requests) == 2 * pages - 1)
        return pages, total
    _check(pages >= 3 and pages < len(requests) <= 2 * pages - 1
           and group["first_page_rows"] == 50)
    counts = [r["official_rows"] for r in requests]
    _check(all(type(n) is int and 0 < n <= 50_000 for n in counts)
           and all((n + 49) // 50 == pages for n in counts[:-1])
           and max(counts[:-1]) == total and (counts[-1] + 49) // 50 == pages + 1
           and counts[-1] - min(counts) < 50)
    return pages, counts[-1]


def _read(folder, day, cutoff):
    _check(not folder.is_symlink() and day == date.fromisoformat(day).isoformat())
    raw = _bytes(folder / "manifest.json")
    m = parse(raw)
    start, end = _stamp(m["started_at"]), _stamp(m["finished_at"])
    _check(cutoff.utcoffset() is not None and start <= end <= cutoff
           and start.date().isoformat() == end.date().isoformat() == day
           and m["dataset"] == "announcements" and m["requested_report_date"] == day
           and m["status"] == "FAILED" and m["coverage"] == "UNVERIFIED"
           and m["error"] in _ERRORS and m["source_url"] == _UI
           and m["page_http_status"] == 200 and m["access_errors"] == []
           and m["response_clock"] == "RESPONSE_AND_BODY_V1" and m["exports"] == [])
    daily = m["daily_reconciliation"]
    _check(daily[-1]["date"] == day and len({d["date"] for d in daily}) == len(daily)
           and all(d["date"] < day and d["status"] == "VALIDATED_DATED_RECORDS" for d in daily[:-1]))
    group = daily[-1]
    requests = group["requests"]
    pages, total = _shape(group, m["error"])
    responses = defaultdict(list)
    for response in m["responses"]:
        _check(response["http_status"] == 200)
        if response["url"].startswith(_ENDPOINT + "?"):
            _check(response["method"] == "GET" and response["content_type"].split(";")[0] == "application/json")
            responses[response["url"], response["sha256"], response["bytes"]].append(
                (_stamp(response["response_observed_at"]), _stamp(response["retrieved_at"])))
    held, first, hashes, rows = {}, {}, {}, {}
    slots, positions = defaultdict(set), defaultdict(set)
    counts, previous = [], start
    date_arg = day.replace("-", "")
    for i, rec in enumerate(requests):
        backward = i >= pages
        n = 2 * pages - i - 1 if backward else i + 1
        name = day + ("_ann_recheck_" if backward else "_ann_page_") + f"{n:03d}"
        url, _, query = rec["url"].partition("?")
        when = _stamp(rec["retrieved_at"])
        _check(rec["page_number"] == n and rec["backward"] is backward and rec["http_status"] == 200
               and previous < when <= end and url == _ENDPOINT and "#" not in query
               and parse_qs(query, keep_blank_values=True, strict_parsing=True) == dict(
                   pageno=[str(n)], strCat=["-1"], strPrevDate=[date_arg], strScrip=[""],
                   strSearch=["P"], strToDate=[date_arg], strType=["C"], subcategory=["-1"]))
        seen = responses[rec["url"], rec["sha256"], rec["bytes"]]
        _check(sum(previous <= a <= b <= when for a, b in seen) == 1)
        dom = parse(_bytes(folder / (name + "_after_dom.json"), rec["after_dom"]))
        _check(dom["url"] in (_UI, _UI.removesuffix(".html")) and dom["text"].strip()
               and not page_blocked(dom["text"]))
        data = parse(_bytes(folder / (name + ".json"), rec))
        [counter] = data["Table1"]
        count = rec["official_rows"]
        changed = ((m["error"] == _CROSSOVER and i == len(requests) - 1)
                   or (m["error"] == _RETURN_ONLY and i >= group["return_boundary_at"]))
        expected_pages = pages + int(changed)
        _check(type(count) is int and 0 < count <= total and (count + 49) // 50 == expected_pages
               and str(counter["ROWCNT"]) == str(count) and isinstance(data["Table"], list)
               and len(data["Table"]) == min(50, count - 50 * (n - 1)))
        counts.append(count)
        previous = when
        for j, row in enumerate(data["Table"], start=1):
            key = row["NEWSID"]
            _check(isinstance(key, str) and re.fullmatch(r"[a-z0-9_-]{1,100}", key, re.I))
            k = key.lower()
            pos = 50 * (n - 1) + j + total - count
            slots[pos].add(k)
            positions[k].add(pos)
            try:
                public = datetime.fromisoformat(row["DissemDT"])
                valid = (re.fullmatch(r"[0-9]{6}", str(row["SCRIP_CD"])) and public.tzinfo is None
                         and public.date().isoformat() == row["NEWS_DT"][:10] == day
                         and public.replace(tzinfo=IST) <= when and row["NEWSSUB"].strip())
            except (ValueError, KeyError, TypeError, AttributeError):
                valid = False
            if not valid:
                held[k] = "unverified identity or dissemination"
            elif k in rows and not _same_announcement_page([rows[k]], [row]):
                held[k] = "contradictory disclosure"
            elif k not in rows:
                rows[k], first[k], hashes[k] = row, rec["retrieved_at"], rec["sha256"]
    _check(max(counts) == total and 0 < total - min(counts) < 50)
    for k, observed in positions.items():
        if len(observed) != 1 or any(len(slots[j]) != 1 for j in observed):
            held[k] = "position conflict"
    accepted = [k for k in rows if k not in held]
    _check(accepted)
    return dict(status="PARTIAL", scope="OBSERVED_ROWS_ONLY", session=day, source_error=m["error"],
                manifest_sha256=sha256(raw).hexdigest(), available_at=end.isoformat(), page_counts=counts,
                reported_peak=total, unobserved_positions=[j for j in range(1, total + 1) if j not in slots],
                quarantined=held, rows=[rows[k] for k in accepted],
                retrieved_at={rows[k]["NEWSID"]: first[k] for k in accepted},
                page_hash={rows[k]["NEWSID"]: hashes[k] for k in accepted},
                publishable=False, forecast_credit=False, trade_clearance=False, watermark_advance=False,
                coverage_complete=False)


def read_partial(folder: Path, day: str, cutoff: datetime) -> dict:
    """Validate a retained source group. This method makes no exchange calls."""
    try:
        return _read(Path(folder), day, cutoff)
    except (OSError, LookupError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
        raise ValueError("Partial announcement evidence not readable") from exc
