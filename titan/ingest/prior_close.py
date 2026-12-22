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
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.schemas.sop_v3_models import RouteStatus


def checked_price_file(folder: Path, name: str, kind: str, day: date, cutoff: datetime) -> tuple[bytes, str]:
    manifest = json.loads((folder / "manifest.json").read_bytes())
    acquired = datetime.fromisoformat(manifest["finished_at"])
    if not datetime.combine(day, time.min, IST) <= acquired <= cutoff or manifest["report_date"] != str(day):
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


def record_close_sources(builder: NineRouteCoverageBuilder, day: date, rows: dict) -> None:
    """Report successful morning inputs without claiming complete route coverage."""
    feeds = {
        "equity_delivery": ("NSE", (1, 2, 3, 4)),
        "bse": ("BSE", (1, 2, 4)),
        "indices": ("NSE", (8,)),
    }
    for kind, (exchange, routes) in feeds.items():
        row = rows.get(kind) or {}
        if row.get("status") not in {"REUSED", "DOWNLOADED"} or not row.get("acquired_at"):
            continue
        if len(str(row.get("sha256") or "")) != 64 or not row.get("file"):
            continue
        for route in routes:
            builder.record_route(
                route, status=RouteStatus.PARTIAL,
                source=f"{exchange} {row['file']} ({row['status']}, {day})",
                window=f"Prior trading session {day}",
            )


def morning_close(out: Path, exchange: str, clock: datetime,
                  coverage_builder: NineRouteCoverageBuilder | None = None) -> dict:
    """Reuse a checked receipt or make one collection for the missing files of this exchange."""
    day = date.fromisoformat(previous_trading_day(clock.date().isoformat()))
    cutoff = datetime.combine(clock.date(), time(8, 30), IST)
    staging = out.parents[2]
    prior = staging / "ingest-eod" / str(day) / out.name
    archive = staging.parent / "eod_history" / exchange / str(day) / out.name
    equity = Path(bundle_paths(day, exchange)[0]).name
    files = ({"bse": equity} if exchange == "BSE" else
             {"equity_delivery": equity, "indices": f"ind_close_all_{day:%d%m%Y}.csv"})
    rows = {}
    missing = []
    errors = (OSError, ValueError, TypeError, AttributeError, KeyError, csv.Error, BadZipFile)
    for kind, name in files.items():
        for source in (out, prior, archive):
            try:
                body, acquired = checked_price_file(source, name, kind, day, min(clock, cutoff))
            except errors:
                continue
            if out != source:
                (out / name).write_bytes(body)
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
                body, acquired = checked_price_file(out, name, kind, day, cutoff)
            except errors as exc:
                item = next((r for r in fetched.get("datasets", []) if r.get("dataset") == kind), fetched)
                rows[kind] = {"file": name, "status": "UNAVAILABLE",
                              "reason": str(item.get("error") or fetched.get("error") or exc)}
            else:
                rows[kind] = {"file": name, "status": "DOWNLOADED", "acquired_at": acquired,
                              "sha256": hashlib.sha256(body).hexdigest()}
    if coverage_builder is not None:
        record_close_sources(coverage_builder, day, rows)
    return {"status": "COMPLETE" if all(r["status"] != "UNAVAILABLE" for r in rows.values()) else "PARTIAL_OR_BLOCKED",
            "report_date": str(day), "files": rows}
