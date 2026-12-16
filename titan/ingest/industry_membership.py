"""Map checked BSE exports to the price universe for the offline industry builder.

This is a research input. A valid listing join alone never upgrades an industry
classification, changes scan eligibility or changes a frozen record.
"""
import argparse
from collections import Counter
from datetime import datetime
from pathlib import Path

from titan.common.calendar_gate import IST
from titan.common.industry import encode, verify_isin
from titan.common.industry_reference import require
from titan.ingest.industry_build import load, table, unique
from titan.ingest.industry_export import digest, read_checked
from titan.ingest.industry_watch import index_securities, reconcile


def membership(reports, taxonomy, masters, universe, cutoff):
    """Preserve positions and hashes, keeping mismatched or out-of-scope rows apart."""
    require(reports and masters and universe, "Missing report, master or universe")
    for isin in universe:
        verify_isin(isin)
    observations = reconcile(reports, index_securities(masters), taxonomy, cutoff)
    packs = {}
    for r in reports:
        m = r["meta"]
        key = m["list_url"]
        packs[key] = dict(meta=m, rows_sha256=r["rows_sha256"], matches=[], exclusions=Counter())
    for record in observations:
        pack = packs[record["source"]]
        i = record.get("isin")
        scrip = record["scrip"]
        reason = record["gap"]
        if not reason and i not in universe:
            reason = "Outside price universe"
        if not reason and universe[i]["BSE_Scrip_Code"] != scrip:
            reason = "Listing mismatch"
        if reason:
            pack["exclusions"][reason] += 1
            continue
        trade = record["last_trade"]
        pin = digest(encode([record["basic_code"], scrip, record["symbol"].strip().casefold(), trade]))
        pack["matches"].append([record["position"], i, trade, pin])
    for pack in packs.values():
        hits = pack["matches"]
        require(len(hits) == len({row[1] for row in hits}), "Multiple listings for one issuer")
        require(len(hits) + sum(pack["exclusions"].values()) == pack["meta"]["expected_rows"],
                "Unreconciled report membership")
    return [packs[key] for key in sorted(packs)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("exports", "taxonomy", "universe", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--master", action="append", required=True, metavar="YYYY-MM-DD=PATH")
    parser.add_argument("--report", action="append", required=True, metavar="CODE_YYYY-MM-DD")
    args = parser.parse_args()
    now = datetime.now(IST)
    tax = load(args.taxonomy)
    masters = {}
    for item in args.master:
        day, sep, path = item.partition("=")
        require(sep and day not in masters and day <= now.date().isoformat(), "Invalid master date")
        masters[day] = table(Path(path))
    reports = [read_checked(args.exports, tag, tax, now) for tag in args.report]
    packs = membership(reports, tax, masters, unique(table(args.universe), "ISIN"), now)
    with args.output.open("xb") as dst:
        dst.write(encode(packs))
    require(load(args.output) == packs, "Membership readback failed")


if __name__ == "__main__":
    main()
