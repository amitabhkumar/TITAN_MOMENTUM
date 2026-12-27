"""Publish a verified review set, never a mixture of runs or an old local cache."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

from titan.pipeline.queue_integrity import object_pairs
from titan.pipeline.reviewer_input import validate

NAMES = ("sop_v3_recall_summary.json", "sop_v3_latest_session_digest.json",
         "sop_v3_publication_receipt.json")
MODES = dict(evening="EVENING_DISCOVERY", morning="MORNING_SCAN",
             postmarket="POST_MARKET_REVIEW", weekly="WEEKLY_REVIEW")


def versions(items):
    values = {}
    for item in items:
        name = item.get("name")
        if name not in NAMES:
            continue
        if name in values or not item.get("id"):
            raise ValueError("Ambiguous review publication")
        values[name] = (item["id"], item.get("version"), item.get("sha256Checksum"))
    return values


def snapshot(folder, frozen, *, job, session, as_of=None):
    raw = {name: (folder / name).read_bytes() for name in NAMES}
    proof = json.loads(raw[NAMES[-1]], object_pairs_hook=object_pairs)
    run = proof["run"]
    stem = run["artifact_basename"]
    if not stem or Path(stem).name != stem or stem in (".", ".."):
        raise ValueError("Invalid frozen publication reference")
    validate(folder, report=(frozen / (stem + ".json")).read_bytes(),
             freeze=(frozen / (stem + ".freeze_receipt.json")).read_bytes(),
             session=session, mode=MODES[job.split("-", 1)[1]],
             expected_run=run["run_id"], revision=proof["revision_sha256"],
             as_of=as_of or datetime.now(timezone.utc))
    if any((folder / name).read_bytes() != value for name, value in raw.items()):
        raise ValueError("Local publication changed during verification")
    return raw


def _verify_duplicate(client, parent, raw, baseline, current):
    """Reconcile a listing change only when no write is needed or permitted."""
    def identical(items):
        return (set(items) == set(NAMES)
                and len({items[k][0] for k in NAMES}) == len(NAMES)
                and all(items[k][0] == baseline[k][0]
                        and items[k][2] == sha256(raw[k]).hexdigest() for k in NAMES))

    if not identical(baseline) or not identical(current):
        raise ValueError("Drive publication changed since input selection")
    for name in NAMES:
        if client.download_bytes(current[name][0]) != raw[name]:
            raise ValueError("Duplicate publication readback mismatch")
    if not identical(versions(client.list_files(parent))):
        raise ValueError("Duplicate publication changed during readback")
    return 0


def commit(client, parent, raw, baseline):
    """Only a known, byte-identical remote save can resolve an uncertain response."""
    if set(raw) != set(NAMES) or any(not raw[k] for k in NAMES):
        raise ValueError("Incomplete publication")
    current = versions(client.list_files(parent))
    if current != baseline:
        return _verify_duplicate(client, parent, raw, baseline, current)
    expected = {}
    written = 0
    for name in NAMES:
        data = raw[name]
        if name in baseline and baseline[name][2] == sha256(data).hexdigest():
            expected[name] = baseline[name][0]
            continue
        written += 1
        try:
            file_id, _ = client.upsert_bytes(parent, name, data, mimetype="application/json")
        except (TimeoutError, ConnectionError):
            match = versions(client.list_files(parent)).get(name)
            if not match:
                raise
            file_id = match[0]
        if (not file_id or file_id in expected.values()
                or client.download_bytes(file_id) != data):
            raise ValueError("Research publication readback mismatch")
        expected[name] = file_id
    final = versions(client.list_files(parent))
    for name, file_id in expected.items():
        actual, _, checksum = final[name]
        if actual != file_id or checksum != sha256(raw[name]).hexdigest():
            raise ValueError("Unconfirmed publication revision")
    return written

