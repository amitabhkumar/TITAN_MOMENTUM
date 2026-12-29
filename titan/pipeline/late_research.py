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


def verify(payload, raw, seal, fid, observed, cutoff):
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
    for row in rows:
        original = queue[row["decision_id"]]
        check(set(row) == set(KEYS) | {"bound_item", "status", "facts", "next_check", "evidence"}
              and all(row[k] == original[k] for k in KEYS)
              and row["bound_item"] == binding(original)
              and row["status"] in ("Pending", "Routine", "Assessed")
              and all(isinstance(row[k], str) and row[k].strip() for k in ("facts", "next_check", "evidence")))
        if row["status"] == "Pending":
            tasks.append(dict(decision_id=row["decision_id"], event_id=row["event_id"],
                              next_check=row["next_check"], evidence=row["evidence"]))
    counts = dict(Counter(row["status"] for row in rows))
    check(counts == payload["counts"])
    return dict(parent=stem, parent_sha256=proof["json_sha256"], queue_sha256=binding(source),
                recorded=payload["recorded"], counts=counts, open_items=tasks,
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


def load(client, cutoff, *, prior_folder=None):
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
        for name, versions in sorted(groups.items()):
            head = chain(versions)
            source, seal = [client.find_file(frozen, name + ext, require_unique=True)
                            for ext in (".json", ".freeze_receipt.json")]
            check(source["id"] != seal["id"])
            a, b = [client.download_bytes(x["id"]) for x in (source, seal)]
            for entry in versions.values():
                verified = verify(entry["data"], a, b, source["id"], entry["observed"], cutoff)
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
