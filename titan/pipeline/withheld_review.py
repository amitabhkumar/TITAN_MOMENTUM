"""Archive validated local inputs outside all publication and restore paths."""
from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO
import json
import logging
import re
from zoneinfo import ZoneInfo
from zipfile import ZipFile, ZIP_DEFLATED, ZipInfo


def pack(raw, names, mode, day, started, reason):
    if set(raw) != set(names) or not all(raw.values()):
        raise ValueError("Incomplete local snapshot")
    doc, proof = (json.loads(raw[n]) for n in names[1:])
    run = doc["run_metadata"]
    rid = run["run_id"]
    if not (run == proof["run"] and run["mode"] == mode
            and re.fullmatch(r"[A-Za-z0-9_-]{1,120}", rid)
            and run["session_date"] == day == started.astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
            and started <= datetime.fromisoformat(run["completion_time_ist"])
            <= datetime.fromisoformat(doc["generated_at_ist"]) <= datetime.now(timezone.utc)):
        raise ValueError("Foreign, stale or future diagnostic snapshot")
    manifest = dict(state="WITHHELD", source_run=rid, session=day, mode=mode, failure_stage=reason,
                    publishable=False, trade_clearance=False, forecast_credit=False,
                    sha256={k: sha256(raw[k]).hexdigest() for k in names})
    buf = BytesIO()
    with ZipFile(buf, "w") as z:
        z.writestr(ZipInfo("withheld.json"), json.dumps(manifest, sort_keys=True))
        for name in names:
            z.writestr(ZipInfo("evidence/" + name), raw[name], compress_type=ZIP_DEFLATED)
    return f"WITHHELD-{day}-{mode}-{rid}.zip", buf.getvalue()


def retain(client, name, body):
    parent = client.ensure_folder("withheld_reviews")
    def lookup():
        return client.find_file(parent, name, require_unique=True)
    previous = lookup()
    if previous is None:
        ident, _ = client.create_bytes(parent, name, body, mimetype="application/zip")
    else:
        ident = previous["id"]
    if not ident or client.download_bytes(ident) != body or (lookup() or {}).get("id") != ident:
        raise ValueError("Unverified diagnostic archive")
    return sha256(body).hexdigest()


def preserve(sync, staged, job, day, started, scheduled, reason):
    if not scheduled or staged is None:
        return
    from titan.pipeline.publication_sync import NAMES, MODES
    logger = logging.getLogger(__name__)
    try:
        mode = MODES[job.split("-", 1)[1]]
        name, body = pack(staged[1], NAMES, mode, day, started, reason)
        checksum = retain(sync.client, name, body)
        logger.warning("TITAN_WITHHELD_VERIFIED name=%s stage=%s sha256=%s", name, reason, checksum)
        return checksum
    except Exception as exc:
        # The original stage failure is authoritative. Never retry or release.
        logger.error("TITAN_WITHHELD_UNVERIFIED job=%s stage=%s error=%s", job, reason, type(exc).__name__)
