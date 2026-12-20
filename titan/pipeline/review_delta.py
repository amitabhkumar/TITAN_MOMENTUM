"""Validate signed-off research changes before applying them to a private working copy.

A filing reviewed after the original cutoff remains research only. Neither an
assessment nor a decline in the pending count conveys trading permission.
"""
from datetime import datetime
from hashlib import sha256
import json
import re

from titan.pipeline.working_review import effective_cases


def stamp(value):
    when = datetime.fromisoformat(value)
    if when.utcoffset() is None:
        raise ValueError("Missing time zone")
    return when


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def apply_reviews(events, documents, changes, *, cutoff, as_of, page_text):
    """Pure update. Caller verifies the parent snapshot and the underlying archive bytes."""
    start, end = stamp(cutoff), stamp(as_of)
    if end < start:
        raise ValueError("Review predates cutoff")
    old = {x["event"]: x for x in events}
    if len(old) != len(events) or any(x["forecast_eligible"] for x in events):
        raise ValueError("Expected one research-only record per event")
    docs = {x["event"]: x for x in documents}
    if len(docs) != len(documents):
        raise ValueError("Duplicate document mapping")
    replacements = {}
    receipts = {}
    for change in changes:
        event = change["event"]
        if event in replacements or event not in old or event not in docs:
            raise ValueError("Ambiguous or absent review target")
        item, proof = old[event], docs[event]
        if (item["state"] != "pending" or item["kind"] != "Release" or
                not item["isin"] or change["state"] not in ("routine", "assessed") or
                change["forecast_eligible"] is not False or change["late_evidence"] is not True):
            raise ValueError("Only late, pending filing reviews accepted")
        if any(change[key] != item[key] for key in ("isin", "public", "source_id", "issuer")):
            raise ValueError("Changed issuer, source or timestamp")
        if any(change[key] != proof[key] for key in ("ref", "sha256", "received", "attachment", "archive")):
            raise ValueError("Wrong filing evidence")
        if (not re.fullmatch("[0-9a-f]{64}", proof["sha256"]) or
                not stamp(item["public"]) <= start < stamp(proof["received"])
                <= stamp(change["reviewed_IST"]) <= end):
            raise ValueError("Evidence chronology or hash mismatch")
        required = ("verified_fact", "classification", "read_scope", "catalyst_id")
        if change["state"] == "assessed":
            required += ("direction", "mechanism", "response", "countercase", "unresolved",
                         "materiality", "surprise")
        else:
            required += ("routine_reason",)
        if any(not isinstance(change.get(k), str) or not change[k].strip() for k in required):
            raise ValueError("Incomplete research explanation")
        if not change["anchors"]:
            raise ValueError("No page citations")
        for anchor in change["anchors"]:
            n, quote = anchor["page"], anchor["quote"]
            if (type(n) is not int or not 1 <= n <= proof["page_count"] or
                    not isinstance(quote, str) or not quote.strip() or
                    quote not in page_text(proof["ref"], n)):
                raise ValueError("Invalid citation")
        digest = "review." + sha256(canonical(change).encode()).hexdigest()
        receipts[event] = digest
        evidence = json.loads(item["evidence"])
        if not isinstance(evidence, list) or not evidence or digest in evidence:
            raise ValueError("Invalid prior evidence")
        replacements[event] = dict(item, state=change["state"], summary=change["verified_fact"],
            basis=change.get("mechanism") or change["routine_reason"],
            evidence=canonical(evidence + [digest]), question=None, why=None, checkpoint=None)
    updated = [replacements.get(x["event"], x) for x in events]
    affected = {x["listing"] for x in replacements.values()}
    cases = effective_cases([x for x in updated if x["listing"] in affected])
    return replacements, receipts, cases
