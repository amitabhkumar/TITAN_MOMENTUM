"""Durable daily supplements share the immutable EOD archive with exchange bundles."""
import csv
from datetime import date, datetime
from hashlib import sha256
import logging
import re
from zipfile import BadZipFile

from googleapiclient.errors import HttpError

from titan.ingest.market_recovery import verify_extra

EXTRA = re.compile(r"extra-v1_(\d{4}-\d\d-\d\d)_(indices|delivery)_([a-f0-9]{64})\.json")


def restore_extras(client, files, shadow, days, cutoff):
    candidates = {}
    for item in files:
        match = EXTRA.fullmatch(item['name'])
        if not match:
            continue
        try:
            day = date.fromisoformat(match[1])
            if day not in days or datetime.fromisoformat(item["modifiedTime"]) > cutoff:
                continue
        except (ValueError, KeyError, TypeError):
            continue
        candidates.setdefault((day, match[2]), []).append((match[3], item["id"]))
    for kind in ("indices", "delivery"):
        for day in days:
            path = shadow / kind / str(day)
            path.unlink(missing_ok=True)
            records = candidates.get((day, kind), [])
            if len(records) != 1:
                continue
            digest, fid = records[0]
            try:
                payload = client.download_bytes(fid)
                if sha256(payload).hexdigest() != digest:
                    raise ValueError("Invalid recovery hash")
                verify_extra(payload, day, kind, cutoff)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(payload)
            except (HttpError, OSError, KeyError, TypeError, ValueError, csv.Error, BadZipFile) as exc:
                logging.warning("Unavailable %s %s recovery: %s", day, kind, exc)


def publish_packages(client, packages):
    folder = client.ensure_folder("eod_history")
    for name, data in packages.items():
        if not name.endswith(sha256(data).hexdigest() + (".json" if name.startswith("extra-") else ".zip")):
            raise ValueError("Invalid recovery package")
        fid, _ = client.upsert_bytes(folder, name, data, mimetype=(
            "application/json" if name.endswith(".json") else "application/zip"))
        if client.download_bytes(fid) != data:
            raise ValueError("Recovery readback mismatch")
