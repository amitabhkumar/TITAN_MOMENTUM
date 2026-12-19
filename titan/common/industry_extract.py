"""Optional pre-verified extracts. Never infer a publisher's raw layout or fabricate page text."""
from datetime import datetime, timedelta
from hashlib import sha256
import re

from titan.common.calendar_gate import IST
from titan.common.industry import FIELDS, encode, sector_name, validate_url, verify_isin


def checked_extract(batch, cutoff):
    """Validate a normalized input and retain its separate original-file pin for source trace."""
    source = batch["source"]
    if source not in ("BSE Sectoral Classification", "BSE profile verification"):
        raise ValueError("Unsupported issuer reference")
    if not re.fullmatch("[0-9a-f]{64}", batch["source_sha256"]):
        raise ValueError("Missing SHA-256 of original reference")
    if batch["rows_sha256"] != sha256(encode(batch["rows"])).hexdigest() or not batch["rows"]:
        raise ValueError("Issuer extract checksum mismatch")
    observed = datetime.fromisoformat(batch["observed"])
    effective = datetime.fromisoformat(batch["effective"])
    if (effective.tzinfo is None or observed.tzinfo is None
            or not effective <= observed <= cutoff):
        raise ValueError("Issuer extract outside as-of window")
    result, codes = {}, set()
    for row in batch["rows"]:
        isin, code = verify_isin(row["isin"]), row["bse_code"]
        if isin in result or not re.fullmatch("[0-9]{6}", code) or code in codes:
            raise ValueError("Ambiguous issuer key")
        codes.add(code)
        if source == "BSE profile verification":
            validate_url("BSE", code, row["url"])
        item = {field: " ".join(row[field].split()) for field in FIELDS}
        if any(v.casefold() in {"", "-", "unknown", "unclassified", "n/a", "others", "na"}
               or len(v) > 180 for v in item.values()):
            raise ValueError("Missing issuer field")
        item["sector"] = sector_name(item["sector"])
        item.update(observed=observed.astimezone(IST).isoformat(), effective=batch["effective"],
                    source=source, source_sha256=batch["source_sha256"], bse_code=code)
        if source == "BSE profile verification":
            item["url"] = row["url"]
        result[isin] = item
    return result if cutoff - effective <= timedelta(days=90) else {}


def merge_extracts(obj, result, conflicts, cutoff):
    for batch in obj.get("extracts", []):
        for isin, row in checked_extract(batch, cutoff).items():
            prior = result.get(isin, {})
            if isin in conflicts or any(prior[k] != row[k] for k in FIELDS if k in prior):
                result.pop(isin, None)
                if isin not in conflicts:
                    conflicts.append(isin)
            elif ("basic_industry" not in prior or
                  datetime.fromisoformat(row["observed"]) > datetime.fromisoformat(prior["observed"])):
                result[isin] = row
