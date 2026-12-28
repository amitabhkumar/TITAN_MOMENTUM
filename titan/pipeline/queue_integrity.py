"""Account for the full discovery queue, independently of optional review views."""
from collections import Counter
from hashlib import sha256
import json


def canonical_hash(data):
    return sha256(json.dumps(data, ensure_ascii=False, allow_nan=False,
                             sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def object_pairs(entries):
    result = {}
    for key, value in entries:
        if key in result:
            raise ValueError("Repeated JSON field")
        result[key] = value
    return result


def inventory(doc):
    triage = doc["triage_summary"]
    queue = triage["pending_items"]
    accounting = triage["accounting"]
    if not isinstance(queue, list) or not isinstance(triage["routine_items"], list):
        raise ValueError("Invalid queue representation")
    counts = [accounting[k] for k in ("routine_items", "assessed_items", "pending_items")]
    if (any(type(n) is not int or n < 0 for n in counts + [accounting['unique_items'], accounting['raw_items']])
            or sum(counts) != accounting["unique_items"]
            or accounting["raw_items"] < accounting["unique_items"]
            or len(triage["routine_items"]) != counts[0] or len(queue) != counts[2]
            or triage.get("pending_items_count", len(queue)) != len(queue)):
        raise ValueError("Queue accounting mismatch")
    for key in ("pending_id", "decision_id"):
        values = [row[key] for row in queue]
        if any(not isinstance(k, str) or not k.strip() for k in values) or len(set(values)) != len(queue):
            raise ValueError("Missing or repeated queue identity")
    scope = "FULL"
    if "postmarket_continuity" in doc:
        from titan.pipeline.postmarket_continuity import validate_inventory
        validate_inventory(doc)
        meta = doc["postmarket_continuity"]
        capture = doc["incoming_evidence"]["bse_announcements"]["acquisition"]
        if (meta["status"] != "PARENT_VERIFIED" or meta["conflicts"]
                or capture["status"] not in ("VERIFIED_EXPORT", "VERIFIED_ZERO")):
            scope = "PARTIAL"
    return {"scope": scope, "run_id": doc["run_metadata"]["run_id"],
            "pending": len(queue), "accounting": dict(accounting),
            "queue_sha256": canonical_hash(queue),
            "triage_sha256": canonical_hash(triage),
            "by_source": dict(Counter(row.get("source") or "Unknown" for row in queue)),
            "consequential": sum(row.get("is_consequential") is not False for row in queue)}


def reconcile_saved(digest_bytes, parent_bytes, *, expected_digest, expected_parent):
    """Offline archive check. No change to the original cutoff, permissions or publication."""
    if (sha256(digest_bytes).hexdigest() != expected_digest
            or sha256(parent_bytes).hexdigest() != expected_parent):
        raise ValueError("Unexpected saved revision")
    doc, source = [json.loads(b, object_pairs_hook=object_pairs) for b in (digest_bytes, parent_bytes)]
    run = doc["run_metadata"]
    if (run["run_id"] != source["run_id"] or run["mode"] != source["mode"]
            or run["session_date"] != source["calendar_gate"]["session_date"]
            or doc["pdf_delivery"]["frozen_sha256"] != expected_parent
            or source["routes_coverage"] != doc["routes_coverage"]):
        raise ValueError("Mismatched archived run")
    triage = doc["triage_summary"]
    for field in ("pending_items", "accounting", "routine_items", "headline_decisions",
                  "flagged_decisions", "developing_restriction_items", "rejected_thesis_items"):
        if canonical_hash(triage[field]) != canonical_hash(source[field]):
            raise ValueError("Changed field in archived queue: " + field)
    return dict(inventory(doc), scope="ARCHIVE_ONLY", source_sha256=expected_parent,
                digest_sha256=expected_digest, trade_clearance=False, forecast_credit=False)
