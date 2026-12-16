"""Recover validated offline or prior-session industry evidence without backdating observations."""
from datetime import datetime
import json

from titan.common.industry import ERRORS, MASTER, encode, validate_cache


def previous(folder, cutoff):
    root = folder.parent.parent
    errors = []
    # Optional offline reference, independent of the historical staging tree.
    seed = root.parent / "issuer_reference" / "TITAN_Issuer_Reference.json"
    available = []
    if seed.is_file():
        try:
            envelope = json.loads(seed.read_bytes())
            snapshot, proof = envelope["snapshot"], envelope["receipt"]
            obj = validate_cache(encode(snapshot), proof, snapshot["session"], cutoff)
            available.append((datetime.fromisoformat(proof["completed"]), obj))
        except ERRORS as error:
            errors.append(["seed", type(error).__name__])
    for old in sorted((root/"ingest-eod").glob("????-??-??"), reverse=True):
        if old.name > folder.name or not (old/"reference_data"/MASTER).is_file():
            continue
        try:
            summary = json.loads((old/"ingest_summary.json").read_bytes())
            if summary["date_tag"] != old.name:
                raise ValueError("Mismatched cache session")
            proof = summary["industry_master"]
            obj = validate_cache((old/"reference_data"/MASTER).read_bytes(), proof, old.name, cutoff)
            available.append((datetime.fromisoformat(proof["completed"]), obj))
            break
        except ERRORS as error:
            errors.append([old.name, type(error).__name__])
    result = dict(profiles={}, last_attempt={})
    for _, obj in sorted(available, key=lambda pair: pair[0]):
        def newer(item, prior):
            return not prior or datetime.fromisoformat(item["observed"]) > datetime.fromisoformat(prior["observed"])
        if obj.get("nifty") and newer(obj["nifty"], result.get("nifty")):
            result["nifty"] = obj["nifty"]
        if "reference" in obj:
            old = result.get("reference")
            if not old or datetime.fromisoformat(obj["reference"]["available"]) > datetime.fromisoformat(old["available"]):
                result["reference"] = obj["reference"]
        for isin, row in obj["profiles"].items():
            if newer(row, result["profiles"].get(isin)):
                result["profiles"][isin] = row
        extracts = {b["source"]: b for b in result.get("extracts", [])}
        for b in obj.get("extracts", []):
            if newer(b, extracts.get(b["source"])):
                extracts[b["source"]] = b
        result["extracts"] = list(extracts.values())
        result["last_attempt"].update(obj["last_attempt"])
    return result, errors
