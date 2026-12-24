"""Join bounded research results back to immutable queue keys. Never rewrite issuance records."""
from collections import Counter
from hashlib import sha256
import json
from datetime import datetime


def stable_id(parent, item):
    data = [parent, item["decision_id"], item["event_id"], item["source"], item["source_record_id"],
            item["security"]["isin"], item["attachment"], item["exact_unanswered_question"]]
    return sha256(json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def queue_result(digest, technical, filings, reported):
    """New work is a supplement, never a backdated change to a frozen ledger."""
    run = digest["run_metadata"]["run_id"]
    pending = digest["triage_summary"]["pending_items"]
    ids = {q["decision_id"] for q in pending}
    if len(ids) != len(pending):
        raise ValueError("Ambiguous decision")
    results = {}
    for group, rows in (("Technical", technical), ("Filing", filings), ("Ownership", reported)):
        for row in rows:
            k = row["decision_id"]
            if k in results or k not in ids:
                raise ValueError("Non-unique or foreign result")
            results[k] = (group, row)
    output = []
    for q in pending:
        k = q["decision_id"]
        source = q["source"]
        asset = q["security"]
        group = {"BSE_ANNOUNCEMENTS":"Filing", "NSE_BULK_BLOCK_DEALS":"Ownership",
                 "NSE official EOD BhavCopy":"Technical", "BSE official EOD BhavCopy":"Technical"}.get(source)
        supplied, r = results.get(k, (None, {}))
        state = r.get("status", "Pending")
        if supplied and supplied != group:
            raise ValueError("Research group mismatch")
        if state not in {"Pending", "Assessed", "Routine"} or r.get("trade_clearance") or r.get("forecast_credit"):
            raise ValueError("Unexpected disposition")
        if group == "Technical" and r:
            if r["event_id"] != q["event_id"] or r["security"] != asset or state == "Routine":
                raise ValueError("Wrong technical signal")
        if group == "Filing" and r:
            if r["notice"] != q["source_record_id"].lower() or r["pending_id"] != q["pending_id"]:
                raise ValueError("Different source record")
            if r["isin"] != asset["isin"] and asset["isin"] != "UNRESOLVED:" + r["scrip"]:
                raise ValueError("Changed issuer")
            if state != "Pending" and q["attachment"] and (not r.get("document_sha256")
                    or r["source_url"].split("/")[-1] != q["attachment"]):
                raise ValueError("Filing evidence missing")
        if group == "Ownership" and (state != "Pending" or (r and r["listing"] != asset)):
            raise ValueError("Flow cannot certify holdings")
        if state != "Pending":
            if not all(r.get(field) for field in ("facts","mechanism","prior_response","opposing",
                                                    "direction","gaps","next_check","materiality","surprise")):
                raise ValueError("Incomplete core assessment")
            if state == "Assessed" and group == "Technical" and not r["evidence"]["observed"]:
                raise ValueError("Unknown technical observation")
        output.append(dict(research_key=stable_id(run, q), decision_id=k, event_id=q["event_id"],
                           source_id=q["source_record_id"], issuer=asset["issuer_name"], ticker=asset["ticker"],
                           isin=r.get("isin",asset["isin"]), venue=asset["exchange"],
                           public_time=q["public_time"], group=group, status=state, priority=q["research_priority"],
                           question=q["exact_unanswered_question"] if state=="Pending" else "",
                           reason=r.get("reason") or r.get("issue") or (q["why_it_matters"] if state=="Pending" else ""),
                           checkpoint=(r.get("next_check") or q["next_checkpoint"]),
                           forecast_credit=False, trade_clearance=False))
    counts = Counter(row["status"] for row in output)
    return dict(parent=run, status="PRELIMINARY", rows=output, counts=dict(counts),
                decisions_issued=0, forecast_credit=False, trade_clearance=False)
