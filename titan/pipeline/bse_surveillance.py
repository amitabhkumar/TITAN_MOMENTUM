"""Dated BSE watchlists. Observations on a completed session never set target permissions."""
import csv
import io
import json
import re
from collections import defaultdict
from datetime import date
from pathlib import Path

from titan.pipeline.route8_state import digest, stamp

_LISTS = (
    ("asm", "Short_Term_ASM", "STASM", "Short Term 5/15 Days ASM Stage"),
    ("asm", "Long_Term_ASM", "LTASM", "ASM Stage"),
    ("gsm", "GSM", "GSM", "GSM Stage"),
)


def _read(folder, rec, name, field):
    if rec["file"] != name:
        raise ValueError("Unexpected BSE filename")
    raw = (folder / name).read_bytes()
    if len(raw) != rec["bytes"] or digest(raw) != rec["sha256"]:
        raise ValueError("BSE receipt mismatch")
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), strict=True)
    if len(reader.fieldnames) != len(set(reader.fieldnames)):
        raise ValueError("Ambiguous BSE columns")
    records = {}
    for row in reader:
        code, isin, stage = (row[k].strip() for k in ("Scrip Code", "ISIN", field))
        if (None in row or code in records or not re.fullmatch(r"[0-9]{6}", code)
                or not re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", isin)
                or stage not in {"0", "I", "II", "III", "IV", "V", "VI"}):
            raise ValueError("Invalid or ambiguous BSE surveillance record")
        records[code] = (isin, stage)
    return records


def _verified(folder, day, cutoff, term, field):
    meta = json.loads((folder / "manifest.json").read_bytes())
    name = f"List_of_{term}_Securities_{date.fromisoformat(day):%d%m%Y}"
    url = "https://www.bseindia.com/downloads1/" + name + ".CSV"
    original, = [r for r in meta["downloads"] if r["source_url"] == url]
    export, = [r for r in meta["exports"] if r["source_url"] == url]
    derived, = [r for r in export["files"] if r["file"].endswith("_records.csv")]
    if (meta["dataset"] != folder.name or meta["requested_report_date"] != day
            or meta["status"] != "VALIDATED_DATED_RECORDS" or meta["record_dates_match"] is not True
            or not stamp(day+"T00:00:00+05:30") <= stamp(original["retrieved_at"]) <= stamp(meta["finished_at"]) <= cutoff):
        raise ValueError("Wrong BSE report date or cutoff")
    base = ("00_" if term == "GSM" else "") + name
    rows = _read(folder, original, base + ".CSV", field)
    if len(rows) != export["rows"] or rows != _read(folder, derived, base + "_records.csv", field):
        raise ValueError("BSE source and export disagree")
    return rows, original["sha256"]


def dated_flags(staging_dir, day, cutoff):
    """Index original watchlists directly, independent of coverage in a filtered issuer roster."""
    flags = defaultdict(list)
    if not staging_dir or not cutoff:
        return {}
    root = Path(staging_dir)
    if root.name != day:
        root = root.parent.parent / "ingest-eod" / day
    for feed, term, kind, field in _LISTS:
        try:
            records, receipt = _verified(root / "bse_data" / feed, day, cutoff, term, field)
        except (OSError, ValueError, AttributeError, TypeError, LookupError, csv.Error, OverflowError):
            # The general recheck remains open. A failed feed cannot suppress a separate valid list.
            continue
        for code, (isin, stage) in records.items():
            flags[code, isin].append(f"BSE {day} {kind} stage {stage}. Confirm target applicability "
                                     f"for the exact group and session. Source SHA-256 {receipt}")
    return dict(flags)
