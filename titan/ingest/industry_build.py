"""Build a new, versioned industry seed offline from saved exchange observations."""
import argparse
import csv
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from titan.common.calendar_gate import IST
from titan.common.industry import MASTER, encode, resolve, validate_cache, verify_isin
from titan.common.industry_reference import SCREEN, checked, normalize, require, timestamp


def table(path):
    with path.open(encoding="utf-8-sig", newline="") as src:
        return list(csv.DictReader(src))


def load(path):
    return json.loads(path.read_bytes())


def fingerprint(raw):
    return sha256(raw).hexdigest()


def unique(records, field):
    indexed = {r[field]: r for r in records}
    require(len(records) == len(indexed) and "" not in indexed, "Ambiguous identifier")
    return indexed


def assemble(kit, seed, now):
    """Do not accept a CSV status on trust. Reconcile both types of observations by ISIN."""
    inp = kit / "inputs"
    src = inp / "baseline"
    receipt = load(src / "receipt.json")
    hashes = load(kit / "input_hashes.json")
    for filename, digest in hashes.items():
        path = (inp / filename).resolve()
        require(path.is_relative_to(inp.resolve()) and fingerprint(path.read_bytes()) == digest, "Input pin mismatch")
    verification = load(kit / "results/verification.json")
    name = "TITAN_SOP_V3_Four_Level_Master.csv"
    master = kit / "results" / name
    require(fingerprint(master.read_bytes()) == verification["output_sha256"][name], "Crosswalk changed")
    require(timestamp(verification["snapshot_observed_by_ist"]) <= now, "Future crosswalk")
    old = load(seed)
    obj = old["snapshot"]
    validate_cache(encode(obj), old["receipt"], obj["session"], now)
    profiles, prior_conflicts = resolve(obj, now)
    prior = {r["ISIN"] for r in table(inp / "prior_conflicts.csv")} | set(prior_conflicts)
    taxonomy = load(src / "btax.json")
    nse = unique(table(src / "nse.csv"), "SYMBOL")
    bse = unique(table(src / "bse.csv"), "SCRIP_CD")
    universe = unique(table(master), "ISIN")
    require(len(universe) == verification["universe"] == len(table(src / "baseline.csv"))
            and set(universe) == {r["ISIN"] for r in table(src / "baseline.csv")}, "Coverage mismatch")
    rows = {}
    reports, sheets = {}, {}
    # Iterate issuer records independently of the incoming status or table pointers.
    for sheet in ("market50", "next50", "mid400", "micro250"):
        path = src / (sheet + ".json")
        reports[sheet] = fingerprint(path.read_bytes())
        require(reports[sheet] == receipt["sha256"][path.name] and receipt["urls"][sheet] == SCREEN,
                "NSE source mismatch")
        raw = sheets[sheet] = load(path)
        require(len(raw) == receipt["rows"][sheet], "NSE receipt row mismatch")
        by_label = {normalize(v[7]): k for k, v in taxonomy.items()}
        for ix, (label, index, basic) in enumerate(raw, 1):
            symbol, _, company = label.partition("\n")
            listing = nse.get(symbol)
            if not listing or normalize(company) != normalize(listing["NAME OF COMPANY"]):
                continue
            isin = listing["ISIN NUMBER"]
            code = by_label.get(normalize(basic))
            if not code or isin not in universe or universe[isin]["NSE_Symbol"] != symbol:
                continue
            if isin in rows and rows[isin]["basic_code"] != code:
                prior.add(isin)
            rows[isin] = dict(state="Reference", symbol=symbol, basic_code=code, url=SCREEN,
                              locator=f"{sheet}#{ix}", source_sha256=reports[sheet],
                              observed=receipt["observed_by_ist"])
    candidates = {}
    for pack in load(inp / "watch_evidence.json"):
        meta = pack["meta"]
        for ix, isin, trade, h in pack["matches"]:
            scrip = universe[isin]["BSE_Scrip_Code"]
            security = bse[scrip]
            prefix, sep, tail = meta["list_url"].partition("?page=")
            code = tail.split("&")[0]
            require(sep and prefix.lower() == "https://www.bseindia.com/markets/equity/eqreports/investorview"
                    and timestamp(meta["report_as_of_ist"]) <= timestamp(meta["observed_by_ist"]) <= now,
                    "Invalid BSE report provenance")
            require(code in taxonomy and normalize(meta["label"]) == normalize(taxonomy[code][-1]) and
                    security["ISIN_NUMBER"] == isin and security["Status"] == "Active" and
                    security["Segment"] == "Equity" and 0 < ix <= meta["expected_rows"] and
                    fingerprint(encode([code, scrip, security["scrip_id"].strip().casefold(), trade])) == h,
                    "BSE membership mismatch")
            for collection in (rows, candidates):
                if isin in collection and collection[isin]["basic_code"] != code:
                    prior.add(isin)
            candidates[isin] = dict(state="Provisional", scrip=scrip, basic_code=code,
                                    url=meta["list_url"], observed=meta["observed_by_ist"],
                                    locator=str(ix), source_sha256=h)
    for isin, record in universe.items():
        verify_isin(isin)
        state = record["Status"]
        if isin in prior or state == "Conflict":
            rows[isin] = dict(state="Conflict")
        elif state == "Reference":
            code = record["Basic_Code"]
            if isin in rows:
                require(rows[isin]["basic_code"] == code, "NSE path mismatch")
            else:
                require(profiles.get(isin, {}).get("basic_industry") == taxonomy[code][-1], "Missing exchange profile")
                # The profile already has its own evidence and expiry in the original envelope.
                rows[isin] = dict(state="Profile")
        elif state == "Provisional":
            require(isin in candidates and candidates[isin]["basic_code"] == record["Basic_Code"],
                    "Unsupported provisional observation")
            rows[isin] = candidates[isin]
        else:
            require(state in {"Sector", "Macro only", "Missing"}, "Unrecognised input")
            rows[isin] = dict(state=state)
    reference = dict(version=1, available=now.isoformat(), count=len(rows), taxonomy=taxonomy,
                     reports=reports, sheets=sheets, rows=rows, rows_sha256=fingerprint(encode(rows)))
    checked(reference, now)
    obj.update(reference=reference, session=now.astimezone(IST).date().isoformat())
    proof = dict(file=MASTER, completed=now.isoformat(), status="Partial", profiles=len(obj["profiles"]),
                 sha256=fingerprint(encode(obj)))
    validate_cache(encode(obj), proof, obj["session"], now)
    return dict(snapshot=obj, receipt=proof)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("kit", "seed", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    envelope = assemble(args.kit, args.seed, datetime.now(IST))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("xb") as dst:
        dst.write(encode(envelope))
    saved = load(args.output)
    validate_cache(encode(saved["snapshot"]), saved["receipt"], saved["snapshot"]["session"], datetime.now(IST))


if __name__ == "__main__":
    main()
