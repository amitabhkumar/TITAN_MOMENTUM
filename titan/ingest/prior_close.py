"""Supply the morning scan with the previous trading session's verified price files."""
from __future__ import annotations

import csv
import hashlib
import json
from datetime import date, datetime, time
from pathlib import Path
from zipfile import BadZipFile

from titan.common.calendar_gate import IST, previous_trading_day
from titan.ingest import bse_bhavcopy, nse_market_data
from titan.storage.eod_history import bundle_paths


def _receipt(folder: Path, kind: str, *, fresh=False):
    # A morning run may reuse equities and collect only indices, or vice versa.
    # Preserve each original source manifest even when another feed overwrites manifest.json.
    if not fresh and folder.parent.parent.name == "ingest-morning":
        path = folder / "price_sources.json"
        if path.is_file():
            return json.loads(path.read_bytes())[kind]
    return json.loads((folder / "manifest.json").read_bytes())


def checked_price_file(folder: Path, name: str, kind: str, day: date, cutoff: datetime,
                       *, source=None) -> tuple[bytes, str]:
    manifest = source if source is not None else _receipt(folder, kind)
    acquired = datetime.fromisoformat(manifest["finished_at"])
    if not datetime.combine(day, time(15, 30), IST) <= acquired <= cutoff or manifest["report_date"] != str(day):
        raise ValueError("Wrong receipt date or acquisition outside cutoff")
    if kind == "bse":
        row = manifest
        required = "VALIDATED_DOWNLOAD"
    else:
        [row] = [r for r in manifest["datasets"] if r.get("dataset") == kind]
        required = "VALIDATED_DATED_CSV"
    body = (folder / name).read_bytes()
    if (row["status"] != required or (row.get("filename") or row.get("file")) != name
            or hashlib.sha256(body).hexdigest() != row["sha256"]):
        raise ValueError("Receipt status, filename or checksum mismatch")
    if kind == "bse":
        bse_bhavcopy.validate(body, day)
    else:
        nse_market_data.validate(body, kind, day)
    return body, acquired.isoformat()


def morning_close(out: Path, exchange: str, clock: datetime) -> dict:
    """Reuse a checked receipt or make one collection for the missing files of this exchange."""
    day = date.fromisoformat(previous_trading_day(clock.date().isoformat()))
    cutoff = datetime.combine(clock.date(), time(8, 30), IST)
    staging = out.parents[2]
    prior = staging / "ingest-eod" / str(day) / out.name
    archive = staging.parent / "eod_history" / exchange / str(day) / out.name
    equity = Path(bundle_paths(day, exchange)[0]).name
    files = ({"bse": equity} if exchange == "BSE" else
             {"equity_delivery": equity, "indices": f"ind_close_all_{day:%d%m%Y}.csv"})
    rows, sources = {}, {}
    missing = []
    errors = (OSError, ValueError, TypeError, AttributeError, KeyError, csv.Error, BadZipFile)
    for kind, name in files.items():
        for source in (out, prior, archive):
            try:
                manifest = _receipt(source, kind)
                body, acquired = checked_price_file(source, name, kind, day, min(clock, cutoff), source=manifest)
            except errors:
                continue
            if out != source:
                (out / name).write_bytes(body)
            sources[kind] = manifest
            rows[kind] = {"file": name, "status": "REUSED", "acquired_at": acquired,
                          "sha256": hashlib.sha256(body).hexdigest()}
            break
        else:
            missing.append(kind)
    if missing:
        if exchange == "BSE":
            fetched = bse_bhavcopy.run_bse_bhavcopy_ingest(explicit_date=str(day), now_ist=clock, output_dir=out)
        else:
            fetched = nse_market_data.collect(clock, out, explicit=str(day), selected_kinds=missing)
        for kind in missing:
            name = files[kind]
            try:
                manifest = _receipt(out, kind, fresh=True)
                body, acquired = checked_price_file(out, name, kind, day, cutoff, source=manifest)
                sources[kind] = manifest
            except errors as exc:
                item = next((r for r in fetched.get("datasets", []) if r.get("dataset") == kind), fetched)
                rows[kind] = {"file": name, "status": "UNAVAILABLE",
                              "reason": str(item.get("error") or fetched.get("error") or exc)}
            else:
                rows[kind] = {"file": name, "status": "DOWNLOADED", "acquired_at": acquired,
                              "sha256": hashlib.sha256(body).hexdigest()}
    temporary = out / ".price_sources.tmp"
    temporary.write_text(json.dumps(sources, sort_keys=True), encoding="utf-8")
    temporary.replace(out / "price_sources.json")
    return {"status": "COMPLETE" if all(r["status"] != "UNAVAILABLE" for r in rows.values()) else "PARTIAL_OR_BLOCKED",
            "report_date": str(day), "files": rows}
