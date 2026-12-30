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


# Independent of deployment env and its approval hash. Refresh with ADR 0000
# if the production root moves. Never embed raw Drive identifiers in this module.
_PROTECTED_ROOTS = frozenset({"4694dc8c7929eb9ad126f1128a507950d2c42e54d3742ad49726a381badab510"})


def isolated_context(env):
    return (env.get("CLOUD_RUN_JOB") == ISOLATED_JOB or env.get("TITAN_P0_ISOLATED", "0") != "0"
            or any(k in env for k in ("TITAN_P0_ISOLATED_SCOPE_SHA256",
                                       "TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID",
                                       "TITAN_P0_ISOLATED_PARENT_ID")))


def require_test_resource(ident):
    _check(isinstance(ident, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,200}", ident)
           and ident != "root" and sha256(ident.encode()).hexdigest() not in _PROTECTED_ROOTS)


def isolated_scope_sha256(project, service_account, root, control, ledger, permission_id, withdrawals_id,
                          *, client_id, parent_id):
    """Compute offline from an independently approved, nonproduction deployment plan.

    Provision this pin separately. A pin checks the intended resource bindings.
    Preflight must still verify resource ownership, grants and production isolation.
    """
    from titan.pipeline.cloud_ledger import location
    location(ledger)
    resources = (parent_id, root, control, withdrawals_id)
    for ident in resources:
        require_test_resource(ident)
    _check(re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project)
           and re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]@" + re.escape(project)
                            + r"\.iam\.gserviceaccount\.com", service_account)
           and re.fullmatch(r"[A-Za-z0-9_-]{1,200}", permission_id)
           and isinstance(client_id, str) and re.fullmatch(r"[A-Za-z0-9._-]{1,256}", client_id)
           and len(set(resources)) == len(resources))
    return digest(dict(schema="TITAN_ISOLATED_SCOPE_3", job=ISOLATED_JOB, project=project,
                       client_id=client_id, parent_id=parent_id, scope="https://www.googleapis.com/auth/drive.file",
                       service_account=service_account, root=root, control=control, ledger=ledger,
                       permission_id=permission_id, withdrawals_id=withdrawals_id))


def require_daily_identity(job, env):
    """The one isolated evening job must never inherit the production name or scope."""
    name = env.get("CLOUD_RUN_JOB")
    pin = env.get("TITAN_P0_ISOLATED_SCOPE_SHA256")
    _check(job in JOBS)
    if name != ISOLATED_JOB:
        _check(name == "titan-" + job and not isolated_context(env))
        return
    _check(job == "run-evening" and env.get("TITAN_P0_ISOLATED") == env.get("TITAN_P0_PRIVATE_REVIEW") == "1"
           and pin and re.fullmatch("[a-f0-9]{64}", pin)
           and re.fullmatch(ISOLATED_JOB + r"-[a-z0-9]{1,20}", env.get("CLOUD_RUN_EXECUTION", ""))
           and env.get("CLOUD_RUN_TASK_INDEX") == env.get("CLOUD_RUN_TASK_ATTEMPT") == "0"
           and env.get("CLOUD_RUN_TASK_COUNT") == "1" and not env.get("GOOGLE_APPLICATION_CREDENTIALS")
           and "TITAN_P0_PARENT_INDEX" not in env and "TITAN_P0_PARENT_INDEX_SHA256" not in env
           and all(env.get(k, "").strip() for k in ("GDRIVE_CLIENT_ID", "GDRIVE_CLIENT_SECRET",
                                                    "GDRIVE_REFRESH_TOKEN", "GDRIVE_ROOT_FOLDER_ID",
                                                    "TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID",
                                                    "TITAN_P0_ISOLATED_PARENT_ID",
                                                    "TITAN_P0_WITHDRAWALS_ID",
                                                    "TITAN_P0_CONTROL_FOLDER_ID", "TITAN_P0_DURABLE_STAGE_LEDGER")))
    project, account = _runtime_identity()
    _check(env.get("GOOGLE_CLOUD_PROJECT", project) == project
           and pin == isolated_scope_sha256(project, account, env["GDRIVE_ROOT_FOLDER_ID"],
                                             env["TITAN_P0_CONTROL_FOLDER_ID"],
                                             env["TITAN_P0_DURABLE_STAGE_LEDGER"],
                                             env["TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID"],
                                             env["TITAN_P0_WITHDRAWALS_ID"],
                                             client_id=env["GDRIVE_CLIENT_ID"],
                                             parent_id=env["TITAN_P0_ISOLATED_PARENT_ID"]))


def require_isolated_drive(service, env):
    """Check the actual Drive user and withdrawal file before reserving or writing.

    These two metadata reads bind the OAuth session to the approved plan. They
    cannot establish that this account lacks access to production resources.
    """
    from titan.pipeline.review_delivery import WITHDRAWALS
    _check(env.get("CLOUD_RUN_JOB") == ISOLATED_JOB)
    require_daily_identity("run-evening", env)
    about = service.about().get(fields="user(permissionId)").execute(num_retries=0)
    _check(isinstance(about, dict) and isinstance(about.get("user"), dict)
           and about["user"].get("permissionId") == env["TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID"])
    ident = env["TITAN_P0_WITHDRAWALS_ID"]
    row = service.files().get(fileId=ident, fields="id,name,mimeType,parents,trashed,shortcutDetails",
                              supportsAllDrives=True).execute(num_retries=0)
    _check(isinstance(row, dict) and row.get("id") == ident and row.get("name") == WITHDRAWALS
           and row.get("trashed") is False and row.get("parents") == [env["TITAN_P0_CONTROL_FOLDER_ID"]]
           and row.get("mimeType") == "application/json" and "shortcutDetails" not in row)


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
