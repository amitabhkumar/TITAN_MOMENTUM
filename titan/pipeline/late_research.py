"""Append-only evidence overlays. Never repair an issuance, decision or worker receipt."""
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256
import json
import re

PREFIX = "TITAN_LATE_RESEARCH_"
HASH = r"[a-f0-9]{64}"
SCOPE = "RESEARCH_ONLY"
VERSION = "TITAN_LATE_RESEARCH_1"
KEYS = ("decision_id", "pending_id", "event_id", "lineage_id", "source", "source_record_id")


def check(ok):
    if not ok:
        raise ValueError("Unverified research overlay")


def unique(pairs):
    result = dict(pairs)
    check(len(result) == len(pairs))
    return result


def read(body):
    return json.loads(body, object_pairs_hook=unique)


def digest(data):
    return sha256(data).hexdigest()


def stamp(s):
    t = datetime.fromisoformat(s)
    check(t.utcoffset() is not None)
    return t


def binding(row):
    return digest(json.dumps(row, ensure_ascii=False, sort_keys=True, allow_nan=False,
                             separators=(",", ":")).encode())


def _legacy(payload):
    """Optional operator register. Validate its envelope, never accept it as a primary disposition."""
    rows = payload.get("legacy_case_register", [])
    check(isinstance(rows, list))
    if "legacy_case_register" in payload or "legacy_sha256" in payload:
        check(rows and re.fullmatch(HASH, payload["legacy_sha256"]))
    result = {}
    for row in rows:
        check(row["trade_clearance"] is row["forecast_credit"] is False
              and row["status"] in ("Open", "Resolved")
              and all(isinstance(row[k], str) and row[k].strip() for k in (
                  "id", "isin", "ticker", "kind", "question", "next_check", "facts", "signal_session"))
              and row["id"] not in result)
        result[row["id"]] = row
    return result


def _index(current):
    """Do not infer identity from a ticker. Keep same-issuer leads distinct from exact repeats."""
    sources, issuers, ids = defaultdict(list), defaultdict(list), set()
    for obj in current:
        row = obj if isinstance(obj, dict) else obj.model_dump(mode="json")
        key = row["decision_id"]
        check(isinstance(key, str) and key and key not in ids)
        ids.add(key)
        isin = row["security"]["isin"]
        if re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", isin):
            issuers[isin].append(key)
        if row.get("source_record_id"):
            sources[row["source"], row["source_record_id"]].append(row)
    return sources, issuers


def _follow_up(original, task, sources, issuers):
    security = original.get("security") or {}
    isin = security.get("isin")
    task.update(security=security, question=original.get("exact_unanswered_question"),
                original_checkpoint=original.get("next_checkpoint"),
                why_it_matters=original.get("why_it_matters"), public_time=original.get("public_time"),
                **{k: original.get(k) for k in ("source", "source_record_id", "lineage_id", "attachment")})
    same = sources.get((original["source"], original["source_record_id"]), [])
    related = set(issuers.get(isin, ()))
    exact, conflicts, unverified = [], [], []
    for item in same:
        key = item["decision_id"]
        related.discard(key)
        fields = ("event_id", "lineage_id", "event_summary", "public_time")
        if (len(same) != 1 or original.get("attachment") != item.get("attachment")
                or any(original.get(k) and item.get(k) and original[k] != item[k] for k in fields)):
            conflicts.append(key)
        elif (not all(original.get(k) and item.get(k) for k in fields)
              or not all(re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", v or "")
                         for v in (isin, item["security"]["isin"]))):
            unverified.append(key)
        elif item["security"] != security:
            conflicts.append(key)
        else:
            exact.append(key)
    task.update(same_source_decisions=exact, source_conflicts=conflicts,
                unverified_matches=unverified, issuer_only_decisions=sorted(related))


def verify(payload, raw, seal, fid, observed, cutoff, *, index=None):
    """Require an independently fetched frozen record, seal, whole queue and exact lineage."""
    proof = read(seal)
    parent = read(raw)
    rid, mode = parent["run_id"], parent["mode"]
    day = parent["calendar_gate"]["session_date"]
    stem = f"TITAN_V3.0_{day}_{mode}_{rid}"
    check(parent["sop_version"] == payload["sop"] == "V3.0_Rev1"
          and mode in ("MORNING_SCAN", "EVENING_DISCOVERY", "POST_MARKET_REVIEW")
          and re.fullmatch("[A-Za-z0-9_-]{1,120}", rid)
          and parent["freeze_record"]["artifact_basename"] == payload["parent"] == stem
          and proof["artifact_basename"] == stem and proof["durably_frozen"] is True
          and proof["json_state"] == "Verified" and fid and fid == proof["json_file_id"]
          and proof["json_sha256"] == digest(raw) == payload["parent_sha256"]
          and payload["seal_sha256"] == digest(seal))
    prepared = stamp(payload["recorded"])
    check(stamp(proof["verified_at_ist"]) <= prepared <= observed <= cutoff)
    check(payload["version"] == VERSION and payload["scope"] == SCOPE
          and payload["forecast_credit"] is payload["trade_clearance"] is payload["published_parent"] is False
          and payload["updates_original"] is False and payload["selections"] == []
          and (payload["supersedes"] is None or re.fullmatch(HASH, payload["supersedes"])))
    source = parent["pending_items"]
    queue = {row["decision_id"]: row for row in source}
    rows = payload["rows"]
    check(len(rows) == len(source) == len(queue) == parent["accounting"]["pending_items"]
          and len({v["decision_id"] for v in rows}) == len(rows)
          and binding(source) == payload["queue_sha256"])
    tasks = []
    sources, issuers = index or ({}, {})
    for row in rows:
        original = queue[row["decision_id"]]
        check(set(row) == set(KEYS) | {"bound_item", "status", "facts", "next_check", "evidence"}
              and all(row[k] == original[k] for k in KEYS)
              and row["bound_item"] == binding(original)
              and row["status"] in ("Pending", "Routine", "Assessed")
              and all(isinstance(row[k], str) and row[k].strip() for k in ("facts", "next_check", "evidence")))
        if row["status"] == "Pending":
            tasks.append(dict(decision_id=row["decision_id"], event_id=row["event_id"],
                              next_check=row["next_check"], evidence=row["evidence"],
                              prior_finding=row["facts"]))
            _follow_up(original, tasks[-1], sources, issuers)
    counts = dict(Counter(row["status"] for row in rows))
    check(counts == payload["counts"])
    legacy = []
    for item in _legacy(payload).values():
        if item["status"] == "Open":
            legacy.append(dict({k: item[k] for k in (
                "id", "ticker", "isin", "kind", "signal_session", "question", "facts", "next_check")},
                issuer_only_decisions=sorted(issuers.get(item["isin"], ()))))
    # Keep signed corrections and remaining warnings visible even when the
    # question itself is answered. Never insert them into a live candidate list.
    referenced = payload.get("review_references", [])
    check(isinstance(referenced, list) and len(referenced) == len(set(referenced))
          and set(referenced) <= queue.keys())
    follow = []
    wanted = set(referenced)
    for row in rows:
        key = row["decision_id"]
        if key in wanted and row["status"] != "Pending":
            follow.append(dict(row, security=queue[key].get("security"),
                               question=queue[key].get("exact_unanswered_question")))
    references = dict(
        scope=SCOPE, trade_clearance=False, forecast_credit=False, updates_original=False,
        reviewed_with_warnings=follow,
        legacy_open=legacy, legacy_source_reference=payload.get("legacy_sha256"),
        linked_questions=sum(bool(t["same_source_decisions"] or t["issuer_only_decisions"])
                             for t in tasks) + sum(bool(t["issuer_only_decisions"]) for t in legacy),
        conflicts=sum(bool(t["source_conflicts"]) for t in tasks),
        unverified=sum(bool(t["unverified_matches"]) for t in tasks),
        instruction="Read open_items, reviewed_with_warnings and legacy_open alongside current questions. Check original evidence "
                    "and new amendments. Issuer links are leads only. A repeated source does not authorize "
                    "a disposition. Preserve conflicting and unmatched questions. Do not sum overlapping books. "
                    "Legacy notes are historical context only. The independent question ledger still controls.")
    return dict(parent=stem, parent_sha256=proof["json_sha256"], queue_sha256=binding(source),
                recorded=payload["recorded"], counts=counts, open_items=tasks,
                follow_up=references,
                scope=SCOPE, forecast_credit=False, trade_clearance=False, published_parent=False)


def chain(entries):
    """Do not select by upload time alone. Reject forks, cycles and missing predecessors."""
    heads = set(entries) - {x["supersedes"] for x in entries.values()}
    check(len(heads) == 1)
    head = cursor = next(iter(heads))
    visited = set()
    while cursor is not None:
        check(cursor not in visited and cursor in entries)
        visited.add(cursor)
        current = entries[cursor]
        cursor = current["supersedes"]
        if cursor is not None:
            check(cursor in entries and entries[cursor]["observed"] <= current["observed"]
                  and stamp(entries[cursor]["recorded"]) < stamp(current["recorded"]))
    check(len(visited) == len(entries))
    return head


CHECKPOINT = "TITAN_RESEARCH_CHECKPOINT_"
LINK = ("parent", "parent_sha256", "queue_sha256", "sha256", "file_id", "available")


def _previous(folder, cutoff):
    """An earlier digest can require evidence to remain present, never supply it."""
    if folder is None:
        return []
    current = folder / "sop_v3_latest_session_digest.json"
    if not current.exists():
        return []
    doc = read(current.read_bytes())
    late = doc.get("late_research")
    if not late or late.get("status") != "VERIFIED_HISTORY_ONLY":
        return []
    proof = read((folder / "sop_v3_publication_receipt.json").read_bytes())
    check(proof["revision_sha256"] == binding(doc) and proof["run"] == doc["run_metadata"])
    check(stamp(doc["generated_at_ist"]) <= cutoff and late["scope"] == SCOPE
          and late["forecast_credit"] is late["trade_clearance"] is False)
    check(isinstance(late["records"], list) and late["records"])
    return [(item, stamp(doc["generated_at_ist"])) for item in late["records"]]


def _checkpoint(client, item, cutoff):
    """Optional, separately saved evidence reference. It grants no authority."""
    at = stamp(item["createdTime"])
    check(at == stamp(item["modifiedTime"]) and at <= cutoff)
    raw = client.download_bytes(item["id"])
    check(0 < len(raw) <= 8192 and digest(raw) == item["sha256Checksum"]
          and item["name"] == CHECKPOINT + digest(raw) + ".json")
    pin = read(raw)
    check(set(pin) == set(LINK) | {"version", "scope", "forecast_credit", "trade_clearance"}
          and pin["version"] == "TITAN_RESEARCH_CHECKPOINT_1" and pin["scope"] == SCOPE
          and pin["forecast_credit"] is pin["trade_clearance"] is False)
    return pin, at


def _require_revision(groups, pin, at):
    # chain() has established that every present revision is on the single lineage.
    linked = groups[pin["parent"]][pin["sha256"]]
    check(linked["file_id"] == pin["file_id"] and linked["observed"] == stamp(pin["available"]) <= at
          and all(linked["data"][key] == pin[key] for key in LINK[:3]))


def load(client, cutoff, *, prior_folder=None, current=()):
    if client is None:
        return None
    try:
        required = _previous(prior_folder, cutoff)
        dirs = client.list_folders(client.root_folder_id)
        ids = [v["id"] for v in dirs if v["name"] == "ledger"]
        if not ids:
            check(not required)
            return None
        ledger, = ids
        inventory = client.list_files(ledger)
        files = [x for x in inventory if x["name"].startswith(PREFIX)]
        pins = [x for x in inventory if x["name"].startswith(CHECKPOINT)]
        combined = files + pins
        check(len(combined) == len({x["name"] for x in combined}) == len({x["id"] for x in combined}))
        required.extend(_checkpoint(client, x, cutoff) for x in pins)
        if not files:
            check(not required)
            return None
        frozen, = [v["id"] for v in dirs if v["name"] == "frozen"]
        groups = defaultdict(dict)
        for obj in files:
            when = stamp(obj["modifiedTime"])
            check(when == stamp(obj["createdTime"]) and when <= cutoff)
            body = client.download_bytes(obj["id"])
            h = digest(body)
            check(len(body) <= 32 * 1024 * 1024 and h == obj["sha256Checksum"]
                  and obj["name"] == PREFIX + h + ".json")
            data = read(body)
            name = data["parent"]
            check(re.fullmatch(r"TITAN_V3\.0_\d{4}-\d{2}-\d{2}_[A-Za-z0-9_-]{1,160}", name))
            groups[name][h] = dict(data=data, observed=when, file_id=obj["id"],
                                   supersedes=data["supersedes"], recorded=data["recorded"])
        overlays = []
        index = _index(current)
        for name, versions in sorted(groups.items()):
            head = chain(versions)
            source, seal = [client.find_file(frozen, name + ext, require_unique=True)
                            for ext in (".json", ".freeze_receipt.json")]
            check(source["id"] != seal["id"])
            a, b = [client.download_bytes(x["id"]) for x in (source, seal)]
            for entry in versions.values():
                predecessor = entry["supersedes"]
                if predecessor:
                    check(set(versions[predecessor]["data"].get("review_references", []))
                          <= set(entry["data"].get("review_references", [])))
                    previous = _legacy(versions[predecessor]["data"])
                    current_cases = _legacy(entry["data"])
                    for key, before in previous.items():
                        check(key in current_cases and all(before[k] == current_cases[key][k]
                              for k in ("isin", "kind", "signal_session", "question")))
                        if before["status"] == "Open" and current_cases[key]["status"] == "Resolved":
                            check(before["facts"] != current_cases[key]["facts"])
                verified = verify(entry["data"], a, b, source["id"], entry["observed"], cutoff,
                                  index=index if entry is versions[head] else None)
                if entry is versions[head]:
                    overlays.append(dict(verified, file_id=entry["file_id"], sha256=head,
                                         available=entry["observed"].isoformat()))
        for pin, at in required:
            _require_revision(groups, pin, at)
        return dict(status="VERIFIED_HISTORY_ONLY", records=overlays, forecast_credit=False,
                    trade_clearance=False, scope=SCOPE)
    except Exception as exc:
        return dict(status="HELD", reason=type(exc).__name__, forecast_credit=False,
                    trade_clearance=False, scope=SCOPE)
