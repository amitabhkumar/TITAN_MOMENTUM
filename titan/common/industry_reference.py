"""Point-in-time exchange research. Candidate codes do not confer peer eligibility."""
from datetime import datetime, timedelta
from hashlib import sha256
import json
import re
from urllib.parse import urlsplit

from titan.common.industry import FIELDS, encode, sector_name, verify_isin

# 197 paths independently compared to the two exchange-published hierarchies.
HIERARCHY = "f7c427fe1701e3c72a1d8c72caf35881ff1a04e2240c648de2a59da167a2a586"
SCREEN = "https://data.nseindia.com/stock-screener"
WATCH = "https://www.bseindia.com/markets/equity/eqreports/investorview"
VENUES = {"www.nseindia.in", "www.nseindia.com", "www.bseindia.com", "www.bseindices.com",
          "www.niftyindices.com", "data.nseindia.com"}


def require(test, message):
    if not test:
        raise ValueError(message)


def timestamp(value):
    t = datetime.fromisoformat(value)
    require(t.utcoffset() is not None, "Naive classification timestamp")
    return t


def normalize(s):
    return re.sub("[^a-z0-9]", "", s.casefold().replace("&", "and"))


def checked(reference, cutoff):
    """Validate the entire reference before its first join, including evidence withheld from use."""
    require(reference["version"] == 1, "Unsupported reference version")
    published = timestamp(reference["available"])
    require(published <= cutoff, "Future reference")
    taxonomy = reference["taxonomy"]
    require(sha256(encode(taxonomy)).hexdigest() == HIERARCHY, "Unrecognised taxonomy version")
    rows = reference["rows"]
    require(isinstance(rows, dict) and rows and len(rows) == reference["count"]
            and sha256(encode(rows)).hexdigest() == reference["rows_sha256"], "Reference count/hash mismatch")
    seen = set()
    sheets = reference["sheets"]
    for name, sheet in sheets.items():
        raw = (json.dumps(sheet, indent=1, ensure_ascii=False) + "\n").encode()
        require(sha256(raw).hexdigest() == reference["reports"][name], "NSE source hash mismatch")
    for isin, r in rows.items():
        verify_isin(isin)
        state = r["state"]
        require(state in {"Profile", "Reference", "Provisional", "Conflict", "Sector", "Macro only", "Missing"},
                "Unexpected classification state")
        code = r.get("basic_code")
        require(bool(code) == (state in ("Reference", "Provisional")), "Unexpected basic code")
        if not code:
            continue
        require(code in taxonomy and timestamp(r["observed"]) <= published, "Invalid industry observation")
        require(re.fullmatch(r"[a-f0-9]{64}", r["source_sha256"]), "Invalid classification hash")
        link = urlsplit(r["url"])
        require(link.scheme == "https" and link.netloc in VENUES, "Unrecognised classification source")
        identity = (r["url"], r["locator"])
        require(identity not in seen, "Duplicate report row")
        seen.add(identity)
        if state == "Reference":
            require(r["url"] == SCREEN and re.fullmatch(r"(market50|next50|mid400|micro250)#[1-9]\d*",
                    r["locator"]), "Reference needs a traceable exchange observation")
            require(r.get("symbol") and r["source_sha256"] == reference["reports"][r["locator"].split("#")[0]],
                    "Exchange report or symbol missing")
            sheet, number = r["locator"].split("#")
            require(int(number) <= len(sheets[sheet]), "NSE locator outside report")
            label, _, basic = sheets[sheet][int(number)-1]
            require(label.partition("\n")[0] == r["symbol"] and normalize(basic) == normalize(taxonomy[code][-1]),
                    "NSE classification differs from cited record")
        else:
            require(re.fullmatch("[1-9][0-9]*", r["locator"]) and
                    r["url"].split("?")[0].lower() == WATCH and
                    re.fullmatch(r"\d{6}", r["scrip"]) and
                    link.query.split("&")[0] == "page=" + code, "Invalid Industry Watch row")
    from titan.common.industry_support import check_support
    check_support(reference)
    if "review" in reference:
        from titan.common.industry_reconciliation import review_records
        review_records(reference, cutoff)
    return rows


def _align_peer_labels(taxonomy, result, blocked):
    """Use the pinned spelling only for a unique, already accepted four-level path."""
    def key(labels):
        return tuple(" ".join(label.replace(",", " ").split()).casefold() for label in labels)

    paths = {}
    for code, path in taxonomy.items():
        labels = list(path[1::2])
        labels[1] = sector_name(labels[1])
        index = key(labels)
        require(index not in paths, "Ambiguous industry path in pinned taxonomy")
        paths[index] = (code, labels)

    for isin, info in result.items():
        if isin in blocked or not all(info.get(f) for f in FIELDS):
            continue
        match = paths.get(key(info[f] for f in FIELDS))
        if match is None:
            continue
        code, labels = match
        if info.get("basic_code", code) != code:
            blocked.add(isin)
            continue
        # Never rewrite a receipt or the exchange's original profile cells.
        result[isin] = {**info, **dict(zip(FIELDS, labels, strict=True)), "basic_code": code}


def merge(reference, result, conflicts, cutoff):
    """A fresh corroborated path may coexist with a provisional observation. Never infer from the latter."""
    from titan.common.industry_support import supported_levels
    rows = checked(reference, cutoff)
    blocked = set(conflicts)
    notes = {}
    if "review" in reference:
        from titan.common.industry_reconciliation import review_records
        matches, notes = review_records(reference, cutoff)
        for isin, matched in matches.items():
            prior = result.get(isin, {})
            if any(k in prior and normalize(prior[k]) != normalize(matched[k]) for k in FIELDS):
                blocked.add(isin)
            elif "basic_industry" not in prior and isin not in blocked:
                result[isin] = matched
    for isin, r in rows.items():
        state = r["state"]
        if state == "Conflict":
            from titan.common.industry_reconciliation import research_choice
            choice = research_choice(reference, isin, notes, cutoff, result.get(isin, {}))
            if choice and isin not in blocked:
                result[isin] = choice
            else:
                blocked.add(isin)
            continue
        if state not in {"Reference", "Provisional"} or isin in blocked:
            continue
        observed = timestamp(r["observed"])
        if observed < cutoff - timedelta(days=90):
            continue
        path = reference["taxonomy"][r["basic_code"]]
        info = dict(zip(FIELDS, path[1::2], strict=True))
        info["sector"] = sector_name(info["sector"])
        prior = result.get(isin, {})
        if any(k in prior and normalize(prior[k]) != normalize(value) for k, value in info.items()):
            blocked.add(isin)
            continue
        if state == "Provisional":
            supported = supported_levels(reference, isin, cutoff)
            if supported and "basic_industry" not in prior:
                result[isin] = supported
            continue
        if "basic_industry" in prior and timestamp(prior["observed"]) > observed:
            continue
        result[isin] = dict(info, basic_code=r["basic_code"], observed=r["observed"], url=r["url"],
                            source="NSE Stock Screener", locator=r["locator"],
                            source_sha256=r["source_sha256"], classification_state="Reference")
    _align_peer_labels(reference["taxonomy"], result, blocked)
    for isin in blocked:
        result.pop(isin, None)
    conflicts[:] = sorted(blocked)
