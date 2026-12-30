"""Minimal daily job identity. Only a separately trusted execution export can verify an image."""
from datetime import datetime, timezone
from functools import lru_cache
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
import json
import os
import re

from titan.pipeline.review_contract import digest, parse

JOBS = {"run-morning", "run-evening", "run-postmarket"}
ISOLATED_JOB = "titan-run-evening-isolated"
DIGEST = r"sha256:[a-f0-9]{64}"


def _check(ok):
    if not ok:
        raise ValueError("Unverified daily execution identity")


@lru_cache(maxsize=1)
def _runtime_identity():
    """Read only the project and service identity once per isolated job process."""
    def metadata(key):
        conn = HTTPConnection("metadata.google.internal", timeout=3)
        try:
            conn.request("GET", "/computeMetadata/v1/" + key, headers={"Metadata-Flavor": "Google"})
            reply = conn.getresponse()
            _check(reply.status == 200 and reply.getheader("Metadata-Flavor") == "Google")
            raw = reply.read(257)
            _check(0 < len(raw) <= 256)
            return raw.decode("ascii").strip()
        except (OSError, HTTPException, UnicodeError):
            raise ValueError("Unverified daily execution identity") from None
        finally:
            conn.close()

    return metadata("project/project-id"), metadata("instance/service-accounts/default/email")


def isolated_scope_sha256(project, service_account, root, control, ledger):
    """Compute offline from an independently approved, nonproduction deployment plan.

    Provision this pin separately. A pin checks the intended resource bindings.
    Preflight must still verify resource ownership, grants and production isolation.
    """
    from titan.pipeline.cloud_ledger import location
    location(ledger)
    _check(re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project)
           and re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]@" + re.escape(project)
                            + r"\.iam\.gserviceaccount\.com", service_account)
           and all(re.fullmatch(r"[A-Za-z0-9_-]{1,200}", item) for item in (root, control))
           and root != control)
    return digest(dict(schema="TITAN_ISOLATED_SCOPE_1", job=ISOLATED_JOB, project=project,
                       service_account=service_account, root=root, control=control, ledger=ledger))


def require_daily_identity(job, env):
    """The one isolated evening job must never inherit the production name or scope."""
    name = env.get("CLOUD_RUN_JOB")
    pin = env.get("TITAN_P0_ISOLATED_SCOPE_SHA256")
    _check(job in JOBS)
    if name != ISOLATED_JOB:
        _check(name == "titan-" + job and env.get("TITAN_P0_ISOLATED", "0") == "0" and pin is None)
        return
    _check(job == "run-evening" and env.get("TITAN_P0_ISOLATED") == env.get("TITAN_P0_PRIVATE_REVIEW") == "1"
           and pin and re.fullmatch("[a-f0-9]{64}", pin)
           and re.fullmatch(ISOLATED_JOB + r"-[a-z0-9]{1,20}", env.get("CLOUD_RUN_EXECUTION", ""))
           and env.get("CLOUD_RUN_TASK_INDEX") == env.get("CLOUD_RUN_TASK_ATTEMPT") == "0"
           and env.get("CLOUD_RUN_TASK_COUNT") == "1" and not env.get("GOOGLE_APPLICATION_CREDENTIALS")
           and all(env.get(k, "").strip() for k in ("GDRIVE_CLIENT_ID", "GDRIVE_CLIENT_SECRET",
                                                    "GDRIVE_REFRESH_TOKEN", "GDRIVE_ROOT_FOLDER_ID",
                                                    "TITAN_P0_CONTROL_FOLDER_ID", "TITAN_P0_DURABLE_STAGE_LEDGER")))
    project, account = _runtime_identity()
    _check(env.get("GOOGLE_CLOUD_PROJECT", project) == project
           and pin == isolated_scope_sha256(project, account, env["GDRIVE_ROOT_FOLDER_ID"],
                                             env["TITAN_P0_CONTROL_FOLDER_ID"],
                                             env["TITAN_P0_DURABLE_STAGE_LEDGER"]))


def _time(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    _check(stamp.utcoffset() is not None)
    return stamp


def _validate(row):
    _check(set(row) == {"schema", "job", "execution", "recorded_at", "task_index", "attempt",
                        "declared_image_digest", "execution_image_verified"})
    _check(row["schema"] == "TITAN_STARTUP_1" and row["execution_image_verified"] is False
           and row["job"] in ({"titan-" + j for j in JOBS} | {ISOLATED_JOB})
           and (row["job"] != ISOLATED_JOB or row["task_index"] == row["attempt"] == 0)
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
    require_daily_identity(job, env)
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
