"""Validate one BSE Industry Watch table against its optional native CSV export."""
import csv
from datetime import datetime
from hashlib import sha256
from io import StringIO
import re
from urllib.parse import parse_qs, urlsplit

from titan.common.calendar_gate import IST
from titan.common.industry import encode
from titan.common.industry_reference import WATCH, HIERARCHY, normalize, require, timestamp

DIRECTORY = WATCH.rsplit("/", 1)[0] + "/industrywatchlist"
HEADERS = ({"securitycode", "scripcode"}, {"securityname", "securityid", "scripid", "scripname"},
           {"date", "dateandtime", "tradedate", "lasttradeddate", "lasttradedatetime"})


def digest(data):
    return sha256(data).hexdigest()


def same_report(url, code, kind):
    p = urlsplit(url)
    expected = WATCH.rsplit("/", 1)[0] + "/" + kind
    q = parse_qs(p.query, keep_blank_values=True)
    require(url.split("?")[0].lower() == expected and q.get("page") == [code]
            and not p.fragment, "Unexpected BSE report or ambiguous page code")


def trade_day(value):
    value = value.partition("|")[0].strip()
    for fmt in ("%d %b %Y", "%d-%b-%Y", "%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            pass
    raise ValueError("Unrecognised trade date")


def canonical_rows(rows):
    items = []
    codes = set()
    for scrip, symbol, trade in rows:
        scrip, symbol = scrip.strip(), symbol.strip()
        require(re.fullmatch("[0-9]{6}", scrip) and scrip not in codes, "Malformed or duplicate BSE code")
        require(symbol and len(symbol) <= 128 and "\n" not in symbol, "Missing or invalid security ID")
        codes.add(scrip)
        items.append([scrip, symbol, trade_day(trade).strftime("%d %b %Y")])
    require(items, "Empty table")
    return items


def parse_export(raw):
    require(0 < len(raw) <= 5000000 and b"\x00" not in raw, "Invalid file size or binary data")
    doc = raw.decode("utf-8-sig")
    require(not re.search(r"(?i)<\s*(!doctype|html|body|script)\b", doc), "HTML response")
    rows = list(csv.reader(StringIO(doc, newline=""), strict=True))
    for n, row in enumerate(rows[:12]):
        indices = [[j for j, name in enumerate(row) if normalize(name) in group] for group in HEADERS]
        if all(len(parts) == 1 for parts in indices):
            cols = [parts[0] for parts in indices]
            data = []
            for cells in rows[n+1:]:
                if not any(s.strip() for s in cells):
                    continue
                require(len(cells) > max(cols), "Truncated CSV record")
                data.append([cells[j] for j in cols])
            return canonical_rows(data)
    raise ValueError("Missing security code, name or trade date column")


def checked_report(taxonomy, code, label, industry_url, list_url, caption, rows, observed, raw=None):
    """Reject stale screens, cross-industry links, duplicate keys and partial downloads."""
    require(digest(encode(taxonomy)) == HIERARCHY and code in taxonomy, "Unrecognized taxonomy or code")
    require(normalize(taxonomy[code][-1]) == normalize(label), "Classification name changed")
    same_report(industry_url, code, "industrywatch")
    same_report(list_url, code, "investorview")
    allowed = {normalize(label), normalize(label.split("&")[0])}
    for url in (industry_url, list_url):
        names = parse_qs(urlsplit(url).query, keep_blank_values=True).get("scripname", [])
        require(len(names) == 1 and normalize(names[0]) in allowed, "Unexpected industry link label")
    heading, sep, asof = caption.replace("List of Scrips", "", 1).partition("As on")
    heading = heading.strip().removeprefix("-").strip()
    require(sep and normalize(heading) in allowed,
            "Report heading does not match selected industry")
    asof = datetime.strptime(" ".join(asof.split()), "%d %b %Y | %I:%M %p").replace(tzinfo=IST)
    require(observed.utcoffset() is not None and asof <= observed, "Report not yet available")
    items = canonical_rows(rows)
    require(all(trade_day(r[2]) <= asof.date() for r in items), "Trade after report date")
    meta = dict(label=label, heading=heading, report_as_of_ist=asof.isoformat(), observed_by_ist=observed.isoformat(),
                industry_url=industry_url, list_url=list_url, expected_rows=len(items), method="Visible table")
    if raw is not None:
        def keys(data):
            return sorted((s, n.casefold(), t) for s, n, t in data)
        require(keys(items) == keys(parse_export(raw)), "CSV and visible company list differ")
        meta.update(method="CSV matched to visible table", file_sha256=digest(raw),
                    file=f"{code}_{asof.date()}.csv")
    return dict(meta=meta, rows_sha256=digest(encode(items)), rows=items)


def read_checked(folder, stem, tax, cutoff):
    """Accept a saved export only when both files and all original checks still agree."""
    from titan.ingest.industry_build import load

    require(re.fullmatch(r"IN[0-9]{9}_\d{4}-\d{2}-\d{2}", stem), "Invalid file key")
    proof = load(folder / (stem+".json"))
    m = proof["meta"]
    observed = timestamp(m["observed_by_ist"])
    require(observed <= cutoff and m["file"] == stem+".csv", "Wrong evidence window or filename")
    csv_bytes = (folder / (stem+".csv")).read_bytes()
    checked = checked_report(tax, stem.split("_")[0], m["label"], m["industry_url"], m["list_url"],
                             proof["caption"], proof["rows"], observed, csv_bytes)
    require(checked == {k:proof[k] for k in ("meta", "rows", "rows_sha256")}, "Export receipt mismatch")
    return checked
