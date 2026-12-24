"""Link overlapping BSE notices using original identifiers, without closing either record."""
from collections import Counter, defaultdict
import re


def compare(triage):
    parent = triage.get("parent_research") or {}
    result = dict(status="NO_PARENT", assessment_credit=False, clear_pending=False,
                  scope="Notice metadata only. Do not infer identical PDF bytes, decisions or current access.")
    if not parent.get("parent_sha256") or not parent.get("parent_run_id"):
        return result
    try:
        old = defaultdict(list)
        for p in parent["carried_open"]:
            if p["source"] == "BSE_ANNOUNCEMENTS":
                old[p["source_record_id"]].append(p)
        rows = [v for v in triage["pending_items"] if v["source"] == "BSE_ANNOUNCEMENTS"]
        count = Counter(r["source_record_id"] for r in rows)
        linked = {}
        held = []
        added = []
        fields = ("lineage_id", "public_time", "event_summary", "attachment", "security",
                  "research_priority", "exact_unanswered_question", "why_it_matters", "is_consequential")
        for row in rows:
            key = row["source_record_id"]
            if not key or count[key] != 1 or len(old.get(key, [])) > 1:
                held.append([row["decision_id"], key, "AMBIGUOUS_ID"])
            elif key not in old:
                added.append(row["decision_id"])
            else:
                [prior] = old[key]
                changed = [k for k in fields if row[k] != prior[k]]
                if changed:
                    held.append([row["decision_id"], key, "CHANGED_" + "_".join(changed)])
                elif not re.fullmatch(r"INE[A-Z0-9]{8}[0-9]", row["security"]["isin"] or ""):
                    held.append([row["decision_id"], key, "UNRESOLVED_IDENTITY"])
                elif not row["attachment"] or not row["lineage_id"] or not row["public_time"]:
                    held.append([row["decision_id"], key, "MISSING_METADATA"])
                else:
                    linked[key] = dict(current=row["decision_id"], parent=prior["decision_id"],
                                       lineage_id=row["lineage_id"])
        result.update(status="COMPARED", parent_sha256=parent["parent_sha256"],
                      parent_run_id=parent["parent_run_id"], compared=len(rows),
                      same_metadata=linked, review_separately=held, absent_from_parent=added)
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        result.update(status="HELD", reason=type(exc).__name__)
    return result
