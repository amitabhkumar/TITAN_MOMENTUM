"""Attach dated, rendered issuer records to a copy of an offline classification seed."""
from collections import defaultdict
from datetime import datetime
from hashlib import sha256

from titan.common.calendar_gate import IST
from titan.common.industry import (FIELDS, MASTER, encode, profile, resolve, validate_cache)
from titan.common.industry_reference import normalize, require
from titan.common.industry_support import attach_support


def pin(value):
    return sha256(encode(value)).hexdigest()


def match_profiles(captures, listings, taxonomy, cutoff):
    """No ticker-only matches. Require one exact, complete published path per observation."""
    paths = {tuple(normalize(x) for x in path[1::2]): code for code, path in taxonomy.items()}
    require(len(paths) == len(taxonomy), "Ambiguous taxonomy paths")
    matched = defaultdict(list)
    errors = []
    for batch in captures:
        observed = datetime.fromisoformat(batch["observed"])
        require(observed.tzinfo is not None and observed <= cutoff, "Future or undated observation")
        for r in batch["items"]:
            isin, venue, code = r["isin"], r["venue"], r["code"]
            try:
                require(venue in ("NSE", "BSE") and (venue, code, isin) in listings, "No dated listing")
                view = r.get("obs", {})
                require(len(view.get("cells", [])) == 1, "Missing or ambiguous classification")
                identities = [s for s in view["identity"] if isin in s]
                require(len(identities) == 1, "Missing or ambiguous identity")
                item = profile(venue, code, isin, view["url"], identities[0], view["cells"][0], observed)
                key = tuple(normalize(item[f]) for f in FIELDS)
                require(key in paths, "Four levels do not fit the pinned taxonomy")
                matched[isin].append(dict(record=item, basic_code=paths[key], sha256=pin(item)))
            except (AttributeError, TypeError, KeyError, ValueError, IndexError) as exc:
                errors.append(dict(isin=isin, venue=venue, code=code, reason=str(exc)[:140]))
    return matched, errors


def refresh(envelope, captures, listings, cutoff, *, support=None, historical=()):
    """Keep both sides of a conflict in the audit. Never silently overwrite an issuer."""
    obj = validate_cache(encode(envelope["snapshot"]), envelope["receipt"],
                         envelope["snapshot"]["session"], cutoff)
    ref = obj["reference"]
    rows = ref["rows"]
    matches, failures = match_profiles(captures, listings, ref["taxonomy"], cutoff)
    old, blocked = resolve(obj, cutoff)
    changed = {}
    for isin, group in matches.items():
        require(isin in rows, "Profile outside the declared universe")
        if isin in historical:
            changed[isin] = "Historical only"
            continue
        p = max(group, key=lambda x: x["record"]["observed"])
        row, item = rows[isin], p["record"]
        conflict = (len({q["basic_code"] for q in group}) != 1 or row["state"] == "Conflict"
                    or isin in blocked or (row.get("basic_code") and row["basic_code"] != p["basic_code"])
                    or any(normalize(item[f]) != normalize(old[isin][f]) for f in FIELDS if f in old.get(isin, {})))
        if conflict:
            if old.get(isin, {}).get("classification_state") == "User-approved research":
                # A repeat of the same paths leaves the dated decision intact.
                from titan.common.industry_reconciliation import repeats_reviewed_path
                if all(repeats_reviewed_path(ref, isin, q["record"]) for q in group):
                    changed[isin] = "Reviewed paths unchanged"
                    continue
                ref.setdefault("reopened", {})[isin] = dict(observed=cutoff.isoformat(), sha256=pin(group))
            rows[isin] = dict(state="Conflict")
            changed[isin] = "Conflict"
            continue
        existing = obj["profiles"].get(isin)
        if existing and datetime.fromisoformat(existing["observed"]) > datetime.fromisoformat(item["observed"]):
            continue
        obj["profiles"][isin] = item
        if row["state"] not in ("Reference", "Provisional"):
            rows[isin] = dict(state="Profile")
        changed[isin] = "Profile"
    ref.update(available=cutoff.isoformat(), rows_sha256=pin(rows))
    if support:
        attach_support(ref, *support)
    obj["session"] = cutoff.astimezone(IST).date().isoformat()
    obj.setdefault("provenance", {})["offline_profile_checks"] = dict(
        received=cutoff.isoformat(), matches_sha256=pin(matches), failures_sha256=pin(failures))
    proof = dict(file=MASTER, completed=cutoff.isoformat(), status="Partial",
                 profiles=len(obj["profiles"]), sha256=pin(obj))
    validate_cache(encode(obj), proof, obj["session"], cutoff)
    accepted, conflicts = resolve(obj, cutoff)
    for isin, state in changed.items():
        if state == "Profile":
            require(isin in accepted and accepted[isin].get("basic_industry"), "Profile not resolved")
        if state == "Conflict":
            require(isin not in accepted and isin in conflicts, "Conflict leaked into reference")
    return dict(snapshot=obj, receipt=proof), matches, failures, changed
