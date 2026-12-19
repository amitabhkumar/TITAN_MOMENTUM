"""Dated issuer facts. Index membership is kept outside this master."""
import csv
from datetime import datetime, timedelta
from hashlib import sha256
from io import StringIO
import json
import re
from urllib.parse import unquote, urlsplit

from titan.common.calendar_gate import IST

MASTER = "issuer_industry_master.json"
NIFTY = "https://www.niftyindices.com/IndexConstituent/ind_nifty1000_list.csv"
FIELDS = ("macro", "sector", "industry", "basic_industry")
SECTORS = {
    "Automobile and Auto Components", "Capital Goods", "Chemicals", "Construction",
    "Construction Materials", "Consumer Durables", "Consumer Services", "Diversified",
    "Fast Moving Consumer Goods", "Financial Services", "Forest Materials", "Healthcare",
    "Information Technology", "Media, Entertainment & Publication", "Metals & Mining",
    "Oil, Gas & Consumable Fuels", "Power", "Realty", "Services", "Telecommunication",
    "Textiles", "Utilities",
}
ERRORS = (ValueError, TypeError, KeyError, OSError, AttributeError, csv.Error)


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      allow_nan=False).encode()


def sector_name(value):
    label = " ".join(value.split())
    if label == "Oil Gas & Consumable Fuels":
        label = "Oil, Gas & Consumable Fuels"
    if label == "Media Entertainment & Publication":
        label = "Media, Entertainment & Publication"
    if label not in SECTORS:
        raise ValueError("Unrecognised sector")
    return label


def verify_isin(isin):
    if not re.fullmatch(r"IN[A-Z0-9]{9}\d", isin):
        raise ValueError("Missing or malformed ISIN")
    digits = "".join(str(int(c, 36)) for c in isin)
    if sum(sum(map(int, str(int(d) * (1 + i % 2)))) for i, d in enumerate(digits[::-1])) % 10:
        raise ValueError("Invalid ISIN check digit")
    return isin


def constituents(raw):
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")))
    if reader.fieldnames != ["Company Name", "Industry", "Symbol", "Series", "ISIN Code"]:
        raise ValueError("Unexpected Nifty constituent columns")
    result = {}
    for row in reader:
        key = verify_isin(row["ISIN Code"].strip())
        if None in row or not row["Symbol"].strip() or key in result:
            raise ValueError("Ambiguous constituent row")
        result[key] = sector_name(row["Industry"])
    if len(result) != 1000:
        raise ValueError("Incomplete Nifty 1000 snapshot")
    return result


def validate_url(venue, code, url):
    p = urlsplit(url)
    if p.scheme != "https" or p.query or p.fragment or any(c in url for c in ("\\", "\n", "\r")):
        raise ValueError("Unexpected profile URL")
    path = unquote(p.path).rstrip("/")
    if venue == "BSE" and re.fullmatch(r"\d{6}", code):
        if p.netloc == "www.bseindia.com" and re.fullmatch(
                r"/stock-share-price/[\w.&()-]+/[\w.&()-]+/" + code, path):
            return
    if venue == "NSE" and re.fullmatch(r"[A-Z0-9&.-]+", code):
        if p.netloc == "www.nseindia.in" and re.fullmatch(
                r"/get-quote/equity/" + re.escape(code) + r"/[\w.&()-]+", path):
            return
    raise ValueError("Issuer or exchange does not match profile URL")


def bse_profile_heading(code, isin):
    """Only the observed compliance suffix can follow the exact code and ISIN."""
    return re.compile(
        r"^\s*\([^|()\n]+\|\s*" + re.escape(code) + r"\s*\|\s*" + re.escape(isin) +
        r"(?:\s*\|\s*SDD Non-Compliant\s*\|\s*Details of Compliance Officer)?\s*\)\s*$"
    )


def profile(venue, code, isin, url, identity, cells, observed):
    validate_url(venue, code, url)
    verify_isin(isin)
    if (venue == "BSE" and not bse_profile_heading(code, isin).fullmatch(identity)
            or venue == "NSE" and not identity.strip().endswith("(" + isin + ")")):
        raise ValueError("Displayed ISIN or scrip mismatch")
    if venue == "BSE" and not any(f"({code})" in c for row in cells for c in row):
        raise ValueError("Classification dialog belongs to a different listing")
    labels = ["Macro-Economic Indicator" if venue == "BSE" else "Macro-Economic Sector",
              "Sector", "Industry", "Basic Industry"]
    values = {}
    for row in cells:
        if len(row) not in (2, 3):
            continue
        label = row[0].strip().rstrip(":").rstrip()
        if label not in labels or (len(row) == 3 and row[1].strip() != ":"):
            continue
        text = row[-1]
        text = " ".join(text.lstrip(" :").split())
        if (text.lower() in {"", "-", "na", "n/a", "unknown", "others", "other", "unclassified"}
                or len(text) > 180 or label in values):
            raise ValueError("Ambiguous or missing profile classification")
        values[label] = text
    if set(values) != set(labels):
        raise ValueError("Incomplete classification")
    fields = dict(zip(FIELDS, (values[k] for k in labels), strict=True))
    fields["sector"] = sector_name(fields["sector"])
    return dict(venue=venue, code=code, isin=isin, url=url, identity=identity, cells=cells,
                observed=observed.isoformat(), **fields)


def validate_cache(raw, proof, day, cutoff):
    if (proof.get("status") not in {"Partial", "Done"} or
            proof["sha256"] != sha256(raw).hexdigest() or proof["file"] != MASTER):
        raise ValueError("Classification receipt mismatch")
    saved = datetime.fromisoformat(proof["completed"])
    obj = json.loads(raw)
    if (obj["session"] != str(day) or saved.astimezone(IST).date().isoformat() != str(day)
            or saved.tzinfo is None or saved > cutoff or obj["version"] != 1
            or not isinstance(obj["gaps"], list) or not isinstance(obj["last_attempt"], dict)
            or any(datetime.fromisoformat(t) > saved for t in obj["last_attempt"].values())):
        raise ValueError("Classification snapshot outside requested window")
    batch = obj.get("nifty")
    if batch:
        if (batch["url"] != NIFTY or len(batch["sectors"]) != 1000 or
                not re.fullmatch("[a-f0-9]{64}", batch["sha256"]) or
                datetime.fromisoformat(batch["observed"]) > saved):
            raise ValueError("Invalid Nifty receipt")
        for isin, name in batch["sectors"].items():
            verify_isin(isin)
            sector_name(name)
    if proof.get("profiles", len(obj["profiles"])) != len(obj["profiles"]):
        raise ValueError("Profile count mismatch")
    for key, row in obj["profiles"].items():
        t = datetime.fromisoformat(row["observed"])
        if t > saved or row != profile(row["venue"], row["code"], key, row["url"],
                                       row["identity"], row["cells"], t):
            raise ValueError("Inconsistent issuer profile")
    from titan.common.industry_extract import checked_extract
    for batch in obj.get("extracts", []):
        checked_extract(batch, saved)
    if "reference" in obj:
        from titan.common.industry_reference import checked
        checked(obj["reference"], saved)
    return obj


def resolve(obj, cutoff):
    """No stale, late or conflicting classification is eligible for peer selection."""
    result, conflicts = {}, []
    batch = obj.get("nifty")
    if batch and cutoff - timedelta(days=7) <= datetime.fromisoformat(batch["observed"]) <= cutoff:
        for isin, sector in batch["sectors"].items():
            result[isin] = dict(sector=sector_name(sector), url=NIFTY, observed=batch["observed"])
    for isin, row in obj["profiles"].items():
        if not cutoff - timedelta(days=90) <= datetime.fromisoformat(row["observed"]) <= cutoff:
            continue
        ref = obj.get("reference", {})
        if "research_choices" in ref and ref["rows"].get(isin, {}).get("state") == "Conflict":
            from titan.common.industry_reconciliation import repeats_reviewed_path
            repeated = repeats_reviewed_path(ref, isin, row)
            if repeated is not None:
                if not repeated:
                    conflicts.append(isin)
                # An unchanged observation cannot extend or reverse the user decision.
                continue
        if isin in result and result[isin]["sector"] != row["sector"]:
            conflicts.append(isin)
            del result[isin]
            continue
        result[isin] = {key: row[key] for key in (*FIELDS, "url", "observed")}
        if row.get("venue") == "BSE" and "| SDD Non-Compliant" in row.get("identity", ""):
            result[isin]["profile_notice"] = "SDD Non-Compliant"
    from titan.common.industry_extract import merge_extracts
    merge_extracts(obj, result, conflicts, cutoff)
    if "reference" in obj:
        from titan.common.industry_reference import merge
        merge(obj["reference"], result, conflicts, cutoff)
    return result, conflicts
