"""Minimal daily job identity. Only a separately trusted execution export can verify an image."""
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
import re

from titan.pipeline.review_contract import parse

JOBS = {"run-morning", "run-evening", "run-postmarket"}
DIGEST = r"sha256:[a-f0-9]{64}"


def _check(ok):
    if not ok:
        raise ValueError("Unverified daily execution identity")


def _time(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    _check(stamp.utcoffset() is not None)
    return stamp


def _validate(row):
    _check(set(row) == {"schema", "job", "execution", "recorded_at", "task_index", "attempt",
                        "declared_image_digest", "execution_image_verified"})
    _check(row["schema"] == "TITAN_STARTUP_1" and row["execution_image_verified"] is False
           and row["job"] in {"titan-" + j for j in JOBS}
           and re.fullmatch(row["job"] + r"-[a-z0-9]{1,20}", row["execution"])
           and all(type(row[k]) is int and 0 <= row[k] < 10**9 for k in ("task_index", "attempt"))
           and (row["declared_image_digest"] is None or re.fullmatch(DIGEST, row["declared_image_digest"])))
    return _time(row["recorded_at"])


def startup_record(job, *, environ=None):
    """Capture once on entry. Return (filename, private bytes), or None outside daily jobs.

    Write the original bytes once and verify readback. No caller-supplied time,
    image repository, service account, project, tokens or other environment data.
    """
    env = os.environ if environ is None else environ
    if job not in JOBS or not env.get("CLOUD_RUN_JOB"):
        return None
    _check(env["CLOUD_RUN_JOB"] == "titan-" + job)
    row = dict(schema="TITAN_STARTUP_1", job=env["CLOUD_RUN_JOB"],
               execution=env.get("CLOUD_RUN_EXECUTION", ""),
               recorded_at=datetime.now(timezone.utc).isoformat(),
               declared_image_digest=env.get("TITAN_DECLARED_IMAGE_DIGEST") or None,
               execution_image_verified=False)
    for field, name in (("task_index", "CLOUD_RUN_TASK_INDEX"), ("attempt", "CLOUD_RUN_TASK_ATTEMPT")):
        value = env.get(name, "")
        _check(re.fullmatch(r"0|[1-9][0-9]{0,8}", value))
        row[field] = int(value)
    _validate(row)
    name = f"STARTUP-{row['execution']}-{row['task_index']}-{row['attempt']}.json"
    return name, json.dumps(row, sort_keys=True, separators=(",", ":")).encode()


def reconcile(body, export, *, record_sha256, export_sha256):
    """Require externally pinned startup and Cloud Run v1 execution bytes.

    The caller must independently verify the export's authority and project.
    This checks the execution-level image only. It cannot certify task success,
    the request time, a historical startup, publication, or forecast eligibility.
    """
    try:
        _check(sha256(body).hexdigest() == record_sha256 and sha256(export).hexdigest() == export_sha256)
        row, doc = parse(body), parse(export)
        observed = _validate(row)
        run = doc["cloud"]["run"] if "cloud" in doc else doc
        meta, status = run["metadata"], run["status"]
        _check(run.get("kind", "Execution") == "Execution" and meta["name"] == row["execution"]
               and meta.get("labels", {}).get("run.googleapis.com/job", row["job"]) == row["job"]
               and _time(status["startTime"]) <= observed <= _time(status["completionTime"]))
        container, = run["spec"]["template"]["spec"]["containers"]
        repo, separator, image = container["image"].rpartition("@")
        _check(repo and separator and re.fullmatch(DIGEST, image)
               and row["declared_image_digest"] in (None, image))
        return dict(execution=row["execution"], image_digest=image, execution_image_verified=True,
                    basis="EXECUTION_EXPORT", record_sha256=record_sha256, export_sha256=export_sha256)
    except (KeyError, AttributeError, ValueError, TypeError, OverflowError) as exc:
        raise ValueError("Unverified daily execution identity") from exc
