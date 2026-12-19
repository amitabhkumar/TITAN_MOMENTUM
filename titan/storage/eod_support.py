"""Dated, immutable market supplements. Special-session bars never extend the normal window."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import shutil
import tempfile
import zipfile
from datetime import date, datetime, timezone
from pathlib import Path

from titan.common.calendar_gate import load_exchange_calendar
from titan.ingest.bse_data import validate_delivery
from titan.ingest.nse_market_data import validate
from titan.storage.eod_history import bundle_paths, session_window
from titan.storage.nse_historical_identity import udiff_name

NAME = re.compile(r"core-v1_(\d{4}-\d{2}-\d{2})_(\d{8}T\d{12}Z)_([a-f0-9]{64})\.zip")


def delivery_rows(raw: bytes, day: date) -> dict[str, tuple[int, int]]:
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        name = day.strftime("SCBSEALL%d%m.TXT")
        if z.namelist() != [name] or z.getinfo(name).file_size > 8_000_000:
            raise ValueError("Unexpected BSE delivery archive")
        text = z.read(name).decode("utf-8-sig")
    rows = list(csv.DictReader(io.StringIO(text), delimiter="|"))
    validate_delivery(rows, str(day))
    return {r["SCRIP CODE"].strip(): (int(r["DAY'S VOLUME"]), int(r["DELIVERY QTY"])) for r in rows}


def restore_support(raw: bytes, name: str, shadow: Path, cutoff: datetime) -> None:
    m = NAME.fullmatch(name)
    if not m or len(raw) > 24_000_000 or hashlib.sha256(raw).hexdigest() != m[3]:
        raise ValueError("Invalid supplement name, size or SHA-256")
    at = datetime.strptime(m[2], "%Y%m%dT%H%M%S%fZ").replace(tzinfo=timezone.utc)
    if at > cutoff:
        raise ValueError("Supplement after cutoff")
    days = session_window(date.fromisoformat(m[1]))
    if not days or len(days)!=60:
        raise ValueError("Unconfirmed support calendar")
    allowed = {"sources.json"}
    for day in days:
        allowed.update([day.strftime("%Y-%m-%d/SCBSEALL%d%m.zip"), day.strftime("%Y-%m-%d/ind_close_all_%d%m%Y.csv")])
    for text in load_exchange_calendar()[1]:
        if str(days[-1]) < text < str(days[0]):
            special = date.fromisoformat(text)
            for exchange in ("NSE", "BSE"):
                allowed.update(f"{text}/{p}" for p in bundle_paths(special, exchange)[:2])
            allowed.add(f"{text}/nse_market_data/{udiff_name(special)}")
    with zipfile.ZipFile(io.BytesIO(raw)) as z, tempfile.TemporaryDirectory(dir=shadow) as tmp:
        names = set(z.namelist())
        if (names != allowed or len(names) != len(z.infolist())
                or any(i.file_size > 8_000_000 for i in z.infolist())
                or sum(i.file_size for i in z.infolist()) > 40_000_000):
            raise ValueError("Unexpected supplement members or sizes")
        receipts = json.loads(z.read("sources.json"))
        base = Path(tmp) / "support"
        for path in sorted(names - {"sources.json"}):
            data = z.read(path)
            if hashlib.sha256(data).hexdigest() != receipts[path]["sha256"]:
                raise ValueError(f"Supplement receipt mismatch for {path}")
            day = date.fromisoformat(path.split("/")[0])
            if path.endswith(".zip") and "SCBSEALL" in path:
                if receipts[path]["url"] != day.strftime("https://www.bseindia.com/BSEDATA/gross/%Y/SCBSEALL%d%m.zip"):
                    raise ValueError("Unknown BSE delivery source")
            elif "/ind_close_all_" in path:
                validate(data, "indices", day)
            target = base / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        (base / "sources.json").write_bytes(z.read("sources.json"))
        (base / "available_at").write_text(at.isoformat())
        base.rename(shadow / "support")


def hydrate_support(client, files, days, shadow, cutoff):
    """Use at most one supplemental package, never a future or ambiguous copy."""

    if (shadow / "support").exists():
        shutil.rmtree(shadow / "support")
    options = {}
    for item in files:
        m = NAME.fullmatch(item["name"])
        if m and date.fromisoformat(m[1]) in days:
            try:
                at = datetime.strptime(m[2], "%Y%m%dT%H%M%S%fZ").replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            if at <= cutoff:
                options.setdefault((m[1], at), {})[item["name"]] = item["id"]
    if not options:
        return "Unavailable"
    choices = options[max(options)]
    if len(choices) != 1:
        return "Conflicting supplements"
    from googleapiclient.errors import HttpError
    name, fid = next(iter(choices.items()))
    try:
        shadow.mkdir(parents=True, exist_ok=True)
        restore_support(client.download_bytes(fid), name, shadow, cutoff)
    except (HttpError, OSError, ValueError, KeyError, TypeError, IndexError, csv.Error, zipfile.BadZipFile) as exc:
        return f"Unavailable: {exc}"
    return name


def staged_supplement(directory: Path, cutoff: datetime) -> dict[str, bytes]:
    day = date.fromisoformat(directory.name)
    run = json.loads((directory / "ingest_summary.json").read_bytes())
    if run["job"] != "ingest-eod" or run["date_tag"] != str(day):
        raise ValueError("Mismatched EOD snapshot")
    ds, = [x for x in run["steps"]["bse_data"]["manifest"]["datasets"] if x["dataset"] == "delivery"]
    rec, = ds["downloads"]
    name = day.strftime("SCBSEALL%d%m.zip")
    stamp = datetime.fromisoformat(ds["finished_at"])
    receipt_time = datetime.fromisoformat(rec["retrieved_at"])
    browser = rec.get("method") == "browser_download" and "http_status" not in rec
    if (ds["status"] != "VALIDATED_DATED_RECORDS" or ds["requested_report_date"] != str(day)
            or rec["file"] != "00_" + name or not (browser or rec.get("http_status") == 200)
            or receipt_time.utcoffset() is None or receipt_time > stamp or receipt_time.date() != day
            or rec["source_url"] != day.strftime("https://www.bseindia.com/BSEDATA/gross/%Y/SCBSEALL%d%m.zip")
            or stamp.utcoffset() is None or stamp > cutoff):
        raise ValueError("Unverified dated BSE delivery")
    body = (directory / "bse_data/delivery" / rec["file"]).read_bytes()
    if browser:
        meta = rec["validation"]
        member, = meta["members"]
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            info, = z.infolist()
            if (meta["format"] != "zip" or rec["bytes"] != len(body)
                    or member["name"] != info.filename or info.filename != day.strftime("SCBSEALL%d%m.TXT")
                    or member["bytes"] != info.file_size or info.file_size > 8_000_000):
                raise ValueError("BSE browser download receipt mismatch")
    if hashlib.sha256(body).hexdigest() != rec["sha256"]:
        raise ValueError("Wrong BSE delivery checksum")
    return {name: body}

# Research-only historical exceptions. Pin the complete dated receipt, including the original ZIP.
REVIEWED_DELIVERY = {"2026-12-16": "72d51509fe8d8d64102fc1bf238c43b407bb0e1c35eebe195d4edebd36276dea"}


def reviewed_delivery(folder: Path, day: date, cutoff: datetime) -> bytes | None:
    import base64

    name = str(day)
    if name not in REVIEWED_DELIVERY:
        return None
    src = folder / f"sop_v3_route8_delivery_{name}.json"
    if not src.is_file():
        return None
    raw = src.read_bytes()
    if hashlib.sha256(raw).hexdigest() != REVIEWED_DELIVERY[name]:
        raise ValueError("Unreviewed delivery receipt")
    doc = json.loads(raw)
    stamp = datetime.fromisoformat(doc["received_at"])
    if (doc["session"] != name or stamp.utcoffset() is None or stamp > cutoff
            or doc["url"] != day.strftime("https://www.bseindia.com/BSEDATA/gross/%Y/SCBSEALL%d%m.zip")):
        raise ValueError("Wrong or late delivery receipt")
    body = base64.b64decode(doc["content"], validate=True)
    if hashlib.sha256(body).hexdigest() != doc["sha256"]:
        raise ValueError("Wrong recovered ZIP checksum")
    return body

def roll_support(directory: Path, cutoff: datetime) -> tuple[str, bytes] | None:
    """Advance a previously verified window only when both daily inputs and every prior day exist."""
    base = directory.parent.parent.parent / "eod_history" / "support"
    day = date.fromisoformat(directory.name)
    days = session_window(day)
    if (len(days) != 60 or days[0] != day or not (base / "sources.json").is_file()
            or (base / str(day)).exists()):
        return None
    prior = json.loads((base / "sources.json").read_bytes())
    bodies, receipts = {}, {}
    for rel, rec in prior.items():
        if not str(days[-1]) <= rel.split("/")[0] < str(day):
            continue
        path = base / rel
        if not path.resolve().is_relative_to(base.resolve()):
            raise ValueError("Unexpected source path")
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != rec["sha256"]:
            raise ValueError("Changed prior supplement")
        receipts[rel], bodies[rel] = rec, raw
    indices = day.strftime("ind_close_all_%d%m%Y.csv")
    market = directory / "nse_market_data"
    meta = json.loads((market / "manifest.json").read_bytes())
    match, = [m for m in meta["datasets"] if m.get("file") == indices]
    url = "https://nsearchives.nseindia.com/content/indices/" + indices
    body = (market / indices).read_bytes()
    if (match["status"] != "VALIDATED_DATED_CSV" or match["source"] != url
            or datetime.fromisoformat(meta["finished_at"]) > cutoff
            or hashlib.sha256(body).hexdigest() != match["sha256"]):
        raise ValueError("Invalid index acquisition")
    validate(body, "indices", day)
    files = staged_supplement(directory, cutoff)
    delivery_rows(next(iter(files.values())), day)
    files[indices] = body
    for filename, raw in files.items():
        rel = f"{day}/{filename}"
        src = url if filename == indices else day.strftime("https://www.bseindia.com/BSEDATA/gross/%Y/SCBSEALL%d%m.zip")
        receipts[rel] = {"url": src, "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
        bodies[rel] = raw
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for rel in sorted(bodies):
            z.writestr(rel, bodies[rel])
        z.writestr("sources.json", json.dumps(receipts, sort_keys=True))
    payload = buf.getvalue()
    timestamp = cutoff.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    name = f"core-v1_{day}_{timestamp}_{hashlib.sha256(payload).hexdigest()}.zip"
    with tempfile.TemporaryDirectory() as tmp:
        restore_support(payload, name, Path(tmp), cutoff)
    return name, payload
