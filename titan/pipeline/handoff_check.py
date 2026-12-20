"""Offline checks on the ordinary SOP V3 export. No network or issuance."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from titan.pipeline.evidence_lookup import Lookup, EvidenceIndex, read_pin
from titan.pipeline.research_digest import ROUTES, validate_research


def require(ok, why):
    if not ok:
        raise ValueError(why)


def checked_time(value):
    dt = datetime.fromisoformat(value)
    require(dt.utcoffset() is not None, "Time zone required")
    return dt


def check_coverage(doc):
    validate_research(doc)
    marks = {m["watermark_id"]: m for m in doc["watermarks"]}
    require(set(marks) == set(ROUTES), "Missing or duplicate watermark")
    pending = doc["consequential_pending_event_ids"]
    require(len(set(pending)) == len(pending), "Duplicate pending reference")
    cutoff = checked_time(doc["run"]["cutoff"])
    complete = doc["completeness"] == "COMPLETE"
    if complete:
        require(not pending and doc["run"]["purpose"] != "Retrospective", "Unsupported complete scan")
    for key in ROUTES:
        route = doc["coverage"]["routes"][key]
        mark = marks[key]
        require(mark["route_keys"] == [key] and route["watermark_ids"] == [key] and
                mark["status"] == route["status"], "Unbound route or watermark")
        end = mark["last_success_through"]
        if end:
            require(checked_time(end) <= cutoff, "Coverage exceeds evidence cutoff")
        if complete:
            require(route["status"] == "Done" and end and not route["gaps"] and not mark["gap"],
                    "Missing route coverage")
    for row in doc["events"]:
        tri = row["triage"]
        if row["event_id"] in pending:
            require(tri["status"] == "pending" and all(str(tri.get(k) or "").strip() for k in
                    ("exact_question", "why_it_matters", "next_checkpoint")), "Incomplete research question")


def verify(root, index):
    """Validate pinned inputs, all pages, all aliases, event links and effective access."""
    reader = Lookup(root, index)
    doc = json.loads(read_pin(root, index["audit"]))
    check_coverage(doc)
    expected = EvidenceIndex(root, doc, index["audit"])
    require(reader.refs == expected.refs, "Evidence alias mismatch")
    require(index["record_type"] == "ReviewIndex", "Expected ReviewIndex")
    for key in ("digest_id", "sop_version", "sop_revision", "run", "coverage", "completeness",
                "watermarks", "baseline", "accounting", "prior_rejected_theses", "outstanding_pdfs"):
        require(doc[key] == index[key], "Inconsistent " + key)
    require(index["recall"] == {k:v for k,v in doc["recall"].items() if k != "open_warning_ids"},
            "Recall summary mismatch")
    decision = json.loads(read_pin(root, index["decision_input"]))
    require(decision["record_type"] == "DecisionInput", "Expected DecisionInput")
    require({k:v for k,v in decision.items() if k not in {"groups", "record_type"}} ==
            {k:v for k,v in index.items() if k not in {"decision_input", "record_type"}},
            "Index diverges from decision input")
    pages = {key: reader.fetch(key)["groups"] for key in index["page_ids"]}
    require(set(pages) == set(index["page_counts"]), "Page counts missing")
    records = {}
    event_ids, cases = set(), set()
    counts = Counter()
    access = {a["listing_id"]:a for a in doc["access"]}
    require(len(access) == len(doc["access"]), "Ambiguous permission")
    for key, groups in pages.items():
        require(dict(listings=len(groups), pending=sum(len(g["events"]) for g in groups),
                     candidates=sum(len(g["cases"]) for g in groups)) == index["page_counts"][key],
                "Wrong page totals")
        for group in groups:
            alias = group["listing"]
            lid = reader.refs[alias][0]
            require(alias == expected.resolve(lid) and lid in access and alias not in records,
                    "Invalid or duplicate listing")
            records[alias] = group
            current = access[lid]
            require((group["access"], group["permission"], group["access_ref"]) ==
                    (current["label"], current["session_permission"], expected.resolve(current["access_id"])),
                    "Access changed in transfer")
            for e in group["events"]:
                eid, table, pos = reader.refs[e["event"]]
                row = doc["events"][pos]
                tri = row["triage"]
                require(table == "events" and eid not in event_ids and lid in row["listing_ids"],
                        "Duplicate or misplaced event")
                require([e["question"], e["why"], e["next"]] ==
                        [tri["exact_question"], tri["why_it_matters"], tri["next_checkpoint"]],
                        "Changed pending question")
                require(e["evidence"] == [expected.resolve(k) for k in row["evidence_ids"]],
                        "Changed evidence links")
                event_ids.add(eid)
            for ref, route, aliases, extension in group["cases"]:
                uid, table, pos = reader.refs[ref]
                row = doc["candidates"][pos]
                require(table == "candidates" and uid not in cases and row["listing_id"] == lid and
                        route == row["route"] and [expected.resolve(k) for k in row["event_ids"]] == aliases,
                        "Duplicate or changed case")
                cases.add(uid)
                counts[route] += 1
    require(len(decision["groups"]) == len(records) and
            {g["listing"]:g for g in decision["groups"]} == records, "Decision group mismatch")
    require(cases == {x["candidate_id"] for x in doc["candidates"]} and
            event_ids == set(doc["consequential_pending_event_ids"]) and
            counts == Counter(index["candidate_counts"]), "Incomplete handoff")
    checked = set()

    def read_links(node):
        if isinstance(node, dict):
            if "sha256" in node and str(node.get("file_id","")).startswith("research_archive/"):
                require(node["file_id"] == "research_archive/" + node["sha256"], "Invalid pointer")
                if node["sha256"] not in checked:
                    read_pin(root, node)
                    checked.add(node["sha256"])
            else:
                for child in node.values():
                    read_links(child)
        elif isinstance(node, list):
            for child in node:
                read_links(child)
    read_links([doc, index, reader.index])
    for key in ("baseline","recall"):
        link = doc[key]["snapshot" if key == "baseline" else "summary"]
        if link["state"] == "Verified":
            saved = json.loads(read_pin(root, link["file"]))
            if key == "baseline":
                require(saved["session_date"] == doc["run"]["target_session"] and
                        checked_time(saved["created_at_ist"]) <= checked_time(doc["run"]["cutoff"]) and
                        checked_time(saved["created_at_ist"]) == checked_time(doc["baseline"]["frozen_at"]) and
                        checked_time(saved["cutoff_time_ist"]) == checked_time(doc["baseline"]["cutoff"]) and
                        not saved["is_backfilled_after_outcomes"], "Wrong baseline or late freeze")
            else:
                require(link["file"] == index["recall_pin"], "Incorrect recall pointer")
    return dict(digest_id=doc["digest_id"], research_sha256=index["audit"]["sha256"], pages=len(pages),
                routes=len(ROUTES), pins=len(checked), aliases=len(reader.refs), listings=len(records),
                candidates=len(cases), pending=len(event_ids), status=doc["completeness"],
                purpose=doc["run"]["purpose"], issuance_authorized=False)


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("index", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()
    raw = args.index.read_bytes()
    require(sha256(raw).hexdigest() == args.sha256, "Unexpected review index")
    print(json.dumps(verify(args.index.parent.parent / "research_archive", json.loads(raw)), sort_keys=True))


if __name__ == "__main__":
    main()
