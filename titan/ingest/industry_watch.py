"""Reconcile saved Industry Watch snapshots to dated security lists outside the price filter."""
from collections import defaultdict
from datetime import datetime
from hashlib import sha256
import re

from titan.common.industry import encode, verify_isin
from titan.common.industry_reference import WATCH, HIERARCHY, normalize, require, timestamp
from titan.features.universe import is_ordinary_equity


def index_securities(masters):
    """Keep every dated observation. Never replace one ISIN with another after a code change."""
    codes = defaultdict(list)
    for day, records in sorted(masters.items()):
        datetime.strptime(day, "%Y-%m-%d")
        seen = set()
        for row in records:
            code = row["SCRIP_CD"].strip()
            require(code not in seen, "Duplicate BSE scrip code within one master")
            seen.add(code)
            if row["Status"] == "Active" and row["Segment"] == "Equity":
                codes[code].append((day, row))
    return codes


def lookup(codes, scrip, day, symbol=None):
    records = [(d, r) for d, r in codes.get(scrip, []) if d <= day]
    if not records:
        return {"gap": "No dated active BSE equity entry"}
    ids = {r["ISIN_NUMBER"].strip() for _, r in records}
    if len(ids) != 1:
        return {"gap": "ISIN changed across snapshots"}
    stamp, row = records[-1]
    if symbol and symbol.strip().casefold() != row["scrip_id"].strip().casefold():
        return {"gap": "Different security ID"}
    try:
        isin = verify_isin(ids.pop())
    except ValueError:
        return {"gap": "Invalid ISIN in dated master"}
    group = row["GROUP"].strip()
    eligible = is_ordinary_equity(exchange="BSE", series=group, isin=isin)
    return dict(isin=isin, master_date=stamp, group=group, company=row["Issuer_Name"],
                ordinary_group=eligible, gap="" if eligible else "Excluded group or instrument")


def reconcile(reports, codes, taxonomy, cutoff):
    """Report counts are observations, never proof of exchange-wide completeness."""
    require(sha256(encode(taxonomy)).hexdigest() == HIERARCHY, "Unknown taxonomy")
    observations, paths = [], defaultdict(set)
    seen = set()
    for record in reports:
        meta = record["meta"]
        url = meta["list_url"]
        path, _, query = url.partition("?page=")
        code = query.split("&")[0]
        require(path.lower() == WATCH and code in taxonomy and code not in seen
                and normalize(meta["label"]) == normalize(taxonomy[code][-1])
                and normalize(meta["heading"]) in {normalize(meta["label"]), normalize(meta["label"].split("&")[0])},
                "Unknown, mismatched or duplicate report")
        seen.add(code)
        on = timestamp(meta["report_as_of_ist"])
        require(on <= timestamp(meta["observed_by_ist"]) <= cutoff, "Report outside window")
        rows = record["rows"]
        require(len(rows) == meta["expected_rows"] > 0 and
                sha256(encode(rows)).hexdigest() == record["rows_sha256"], "Invalid report count/hash")
        scrips = set()
        for pos, (scrip, symbol, trade) in enumerate(rows, 1):
            require(re.fullmatch(r"\d{6}", scrip) and symbol.strip() and scrip not in scrips,
                    "Missing or repeated security")
            scrips.add(scrip)
            day = datetime.strptime(trade.split("|")[0].strip(), "%d %b %Y").date()
            require(day <= on.date(), "Trade date after report")
            result = lookup(codes, scrip, on.date().isoformat(), symbol)
            if result.get("isin"):
                paths[result["isin"]].add(code)
            observations.append(dict(scrip=scrip, symbol=symbol, basic_code=code, last_trade=day.isoformat(),
                 report_as_of=on.isoformat(), observed=meta["observed_by_ist"], source=url, position=pos,
                 report_hash=record["rows_sha256"], **result))
    for r in observations:
        if len(paths.get(r.get("isin"), ())) > 1:
            r["gap"] = "Different basic industries for one ISIN"
        r["state"] = "Hold" if r["gap"] else "Provisional"
    return observations
