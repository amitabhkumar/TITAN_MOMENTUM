"""Cross-document evidence for exchange quotes and conflicting issuer classifications."""
from datetime import datetime, timedelta
from hashlib import sha256
import re

from titan.common.calendar_gate import IST
from titan.common.industry import FIELDS, encode, profile, sector_name, validate_url
from titan.common.industry_reference import normalize, require, timestamp


def digest(item):
    return sha256(encode(item)).hexdigest()


def checked_quote(isin, record, taxonomy, published):
    """A missing ISIN in a non-EQ heading needs an exact NSE filing and three dated masters."""
    q, filing = record["quote"], record["filing"]
    seen = timestamp(record["observed"])
    require(timestamp(record["quote_observed"]) <= seen <= published, "Late quote or filing")
    name, code, series = q["name"], q["code"], record["series"]
    require(series in ("BE", "BZ") and q["venue"] == "NSE" and isin == q["isin"] == filing["isin"]
            and code == filing["code"] and name.casefold() == filing["name"].casefold(),
            "Inconsistent issuer identity")
    doc = re.fullmatch(r"https://nsearchives\.nseindia\.com/corporate/ixbrl/INTEGRATED_FILING_"
                       r"(?:INDAS|GOVERNANCE)_\d+_(\d{14})_iXBRL_WEB\.html", filing["url"])
    require(doc and datetime.strptime(doc[1], "%d%m%Y%H%M%S").replace(tzinfo=IST) <= seen, "Invalid NSE filing")
    validate_url("NSE", code, q["url"])
    require(q["obs"]["url"] == q["url"] and not q["obs"]["identity"]
            and q["heading"].strip() == f'- heading "{name}" [level=1]'
            and f"- generic: {code}" in q["fields"] and q["series"].strip() == f'- text: "Series: {series}"',
            "Unconfirmed public quote")
    masters = record["masters"]
    require(len(masters) == len({m["date"] for m in masters}) == 3, "Need three dated masters")
    for m in masters:
        day = datetime.strptime(m["date"], "%Y-%m-%d").date()
        require(0 <= (seen.astimezone(IST).date() - day).days <= 7 and
                re.fullmatch("[0-9a-f]{64}", m["file_sha256"]) and
                [m["row"][k] for k in ("SYMBOL", "NAME OF COMPANY", "ISIN NUMBER", "SERIES")] ==
                [code, name, isin, series], "Inconsistent dated master")
    require(len({m["file_sha256"] for m in masters}) == 3, "Duplicated master receipt")
    cells = q["obs"]["cells"]
    require(len(cells) == 1 and len(cells[0]) == 5 and cells[0][0] == ["Industry Classification"]
            and [x[0] for x in cells[0][1:] if len(x) == 2] ==
            ["Macro-Economic Sector", "Sector", "Industry", "Basic Industry"],
            "Ambiguous company classification")
    path = taxonomy[record["basic_code"]]
    require([normalize(x[1]) for x in cells[0][1:]] == [normalize(x) for x in path[1::2]], "Wrong taxonomy")
    return dict(macro=path[1], sector=sector_name(path[3]), industry=path[5], basic_industry=path[7],
                basic_code=path[6], observed=seen.isoformat(), url=q["url"], source_sha256=digest(record),
                classification_state="NSE filing and dated listing", source="NSE quote and integrated filing",
                corroboration_url=filing["url"], locator=code+" "+series)


def review_records(ref, cutoff):
    """Keep competing paths intact. A business comparison cannot overwrite exchange evidence."""
    packet = ref.get("review")
    answers, notes = {}, {}
    if packet is None:
        return answers, notes
    published = timestamp(ref["available"])
    require(published <= cutoff and packet["version"] == 1 and
            digest(packet["items"]) == packet["sha256"], "Invalid review packet")
    for isin, item in packet["items"].items():
        entry = ref["rows"][isin]
        seen = timestamp(item["observed"])
        require(seen <= published, "Future issuer observation")
        if item["type"] == "NSE filing":
            require(entry["state"] == "Missing", "Quote would override an existing assignment")
            value = checked_quote(isin, item, ref["taxonomy"], published)
            if min(seen, timestamp(item["quote_observed"])) >= cutoff - timedelta(days=90):
                answers[isin] = value
            continue
        require(item["type"] == "Business review" and entry["state"] == "Conflict", "Review without conflict")
        both = item["profiles"]
        require(set(both) == {"NSE", "BSE"} and item["basis"].strip() and item["limitation"].strip()
                and item["business"].strip() and item["evidence"], "Incomplete review")
        paths = {}
        for venue, record in both.items():
            p = record["record"]
            at = timestamp(p["observed"])
            require(seen - timedelta(days=90) <= at <= seen and digest(p) == record["sha256"]
                    and profile(venue, p["code"], isin, p["url"], p["identity"], p["cells"], at) == p,
                    "Wrong exchange observation")
            key = record["basic_code"]
            require([normalize(p[k]) for k in FIELDS] == [normalize(x) for x in ref["taxonomy"][key][1::2]],
                    "Profile path mismatch")
            paths[venue] = key
        require(len(set(paths.values())) == 2, "No exchange mismatch")
        for url in item["evidence"]:
            require(re.fullmatch(r"https://(?:nsearchives\.nseindia\.(?:com|in)|www\.rbi\.org\.in|"
                                 r"www\.srf\.com|www\.wpil\.co\.in|www\.kamaholdings\.com)/[^\s]+", url),
                    "Invalid company evidence URL")
        if min(timestamp(v["record"]["observed"]) for v in both.values()) >= cutoff - timedelta(days=90):
            nse, bse = (ref["taxonomy"][paths[v]] for v in ("NSE", "BSE"))
            shared = {}
            for level, field in enumerate(FIELDS):
                pos = level * 2
                if nse[pos:pos+2] != bse[pos:pos+2]:
                    break
                shared[field] = nse[pos+1]
            notes[isin] = dict(shared_for_review=shared, business=item["business"], basis=item["basis"], limitation=item["limitation"],
                               exchange_basic_codes=paths, evidence=item["evidence"], observed=item["observed"],
                               automatic_peer_eligible=False, review_sha256=digest(item))
    return answers, notes


# Exact owner-approved decisions from 17 Dec 2026, including time and evidence hashes.
APPROVAL_SHA256 = "94b7f2340a8feb6d9f69364414d29439cf615011da0817972de35afde4eea9b6"


def repeats_reviewed_path(ref, isin, row):
    """True for an unchanged exchange path, False for a new dispute, None if unreviewed."""
    packet = ref.get("research_choices")
    if not packet or digest(packet) != APPROVAL_SHA256 or isin not in packet["items"]:
        return None
    item = ref.get("review", {}).get("items", {}).get(isin)
    if (not item or digest(item) != packet["items"][isin]["review_sha256"]
            or isin in ref.get("reopened", {})):
        return False
    old = item["profiles"][row["venue"]]["record"]
    return (row["code"] == old["code"] and row["isin"] == old["isin"] == isin
            and all(normalize(row[k]) == normalize(old[k]) for k in FIELDS)
            and row["identity"] == old["identity"])


def research_choice(ref, isin, notes, cutoff, prior):
    """Resolve only a named dispute on its unchanged, still-current observations."""
    packet = ref.get("research_choices")
    if (not packet or digest(packet) != APPROVAL_SHA256 or isin not in notes
            or isin in ref.get("reopened", {})):
        return None
    pick = packet["items"].get(isin)
    note = notes[isin]
    if (not pick or pick["review_sha256"] != note["review_sha256"]
            or not timestamp(note["observed"]) <= timestamp(packet["recorded"])
            <= min(cutoff, timestamp(ref["available"]))):
        return None
    profiles = ref["review"]["items"][isin]["profiles"]
    venue, code = pick["venue"], pick["basic_code"]
    source = profiles[venue]
    if (source["basic_code"] != code or profiles["NSE"]["record"]["code"] != pick["symbol"]
            or profiles["BSE"]["record"]["code"] != pick["scrip"]):
        return None
    values = dict(zip(FIELDS, ref["taxonomy"][code][1::2], strict=True))
    values["sector"] = sector_name(values["sector"])
    if (prior.get("basic_code", code) != code or
            any(prior.get(k) and normalize(prior[k]) != normalize(v) for k, v in values.items())):
        return None
    record = source["record"]
    result = dict(values, basic_code=code, selected_venue=venue, source=venue + " profile",
                  observed=record["observed"], url=record["url"], source_sha256=source["sha256"],
                  classification_state="User-approved research", effective=packet["recorded"],
                  choice_sha256=APPROVAL_SHA256, choice_basis=pick["basis"],
                  exchange_basic_codes=note["exchange_basic_codes"])
    if prior.get("profile_notice") or "| SDD Non-Compliant" in profiles["BSE"]["record"]["identity"]:
        result["profile_notice"] = prior.get("profile_notice") or "SDD Non-Compliant"
    return result
