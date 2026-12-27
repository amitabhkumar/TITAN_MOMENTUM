"""Read-only preliminary research packet. Never issue a forecast or update a ledger."""
from collections import Counter
from datetime import datetime
import json
import re

from titan.pipeline.handoff import fingerprint, read_pair
from titan.pipeline.reference_refresh import route_controls
from titan.pipeline.queue_integrity import inventory, object_pairs
from pathlib import Path


def review_packet(folder, *, session, mode, as_of, expected_run, expected_hash,
                  frozen_sha256, selected=None):
    """Default to the complete pair. An explicit subset is always a labelled preview."""
    if (not expected_run or not re.fullmatch("[0-9a-f]{64}", expected_hash or "")
            or not re.fullmatch("[0-9a-f]{64}", frozen_sha256 or "")
            or as_of.tzinfo is None or as_of.utcoffset() is None):
        raise ValueError("Independently verified run, time and revisions required")
    doc = read_pair(folder, session=session, mode=mode, as_of=as_of,
                    expected_run=expected_run, expected_hash=expected_hash)
    if doc["pdf_delivery"]["frozen_sha256"] != frozen_sha256:
        raise ValueError("Parent report mismatch")
    gates = route_controls(doc)
    if gates != doc.get("route_evidence_checks"):
        raise ValueError("Missing or changed route context")
    meta, triage = doc["handoff"], doc["triage_summary"]
    if meta["purpose"] != "RESEARCH_ONLY" or meta.get("forecast_credit") is not False:
        raise ValueError("Untrusted purpose")
    counts = inventory(doc)
    if selected is None:
        recall = json.loads((Path(folder) / "sop_v3_recall_summary.json").read_bytes(),
                            object_pairs_hook=object_pairs)
        if fingerprint(recall) != meta["recall_sha256"]:
            raise ValueError("Recall changed during export")
        return dict(scope="FULL", status="PRELIMINARY", purpose="RESEARCH_ONLY",
                    inventory=counts, source_digest=doc, source_recall=recall,
                    selected_count=counts["pending"], unselected=0, run_id=expected_run,
                    revision_sha256=expected_hash, trade_clearance=False, forecast_credit=False)
    selected = tuple(selected)
    if (not selected or len(set(selected)) != len(selected) or not all(selected)
            or datetime.fromisoformat(meta["observed"]) > as_of):
        raise ValueError("Invalid research selection")
    cases = triage["pending_items"]
    pending = {p["pending_id"]: p for p in cases}
    if any(k not in pending for k in selected):
        raise ValueError("Selection outside verified queue")
    focus = []
    for key in selected:
        row = pending[key]
        sec = row["security"]
        item = {k: row.get(k) for k in ("event_id", "lineage_id", "pending_id",
                "source", "source_record_id", "public_time", "event_summary",
                "exact_unanswered_question", "why_it_matters", "next_checkpoint", "attachment")}
        item.update(issuer=sec["issuer_name"], exchange=sec["exchange"], ticker=sec["ticker"],
                    access="Unknown", trade_clearance=False, price_join=False)
        if sec["exchange"] == "BSE" and sec["ticker"] in gates["issuer_only"]:
            item["issuer_hold"] = gates["issuer_only"][sec["ticker"]]
        focus.append(item)
    routes = []
    for row in sorted(doc["routes_coverage"], key=lambda x: x["route_id"]):
        state = gates["routes"][str(row["route_id"])]
        routes.append(dict(row, coverage_gaps=state["coverage_gaps"],
                           review_holds=state["review_holds"],
                           measurements=state.get("measurements")))
    return dict(scope="PREVIEW", selected_count=len(selected), full_count=len(cases),
                status="PRELIMINARY", purpose="RESEARCH_ONLY",
                original_status=doc["run_metadata"]["completeness"], run_id=expected_run,
                session=session, mode=mode, target=meta["target"], observed=meta["observed"],
                cutoff=doc["run_metadata"]["cutoff_time_ist"], digest=expected_hash,
                frozen=frozen_sha256, recall=meta["recall_sha256"], routes=routes,
                accounting=triage["accounting"], queue_sha256=fingerprint(cases),
                selected=focus, unselected=len(cases)-len(selected),
                by_source=dict(Counter(x["source"] for x in cases)),
                consequential_pending=sum(x.get("is_consequential", True) is not False for x in cases),
                decisions=[], trade_clearance=False, forecast_credit=False)
