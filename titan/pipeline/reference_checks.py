"""Strictly supplemental identity evidence. Never grants trading permission."""
import csv
from collections import defaultdict
from datetime import date, datetime
import gzip
from hashlib import sha256
import io
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def _require(test):
    if not test:
        raise ValueError("Unverified NSE master")


def dated_master(folder, day, cutoff, *, active_only=False):
    source = Path(folder)
    report = source / "nse_reports"
    filename = f"NSE_CM_security_{date.fromisoformat(day):%d%m%Y}.csv.gz"
    meta = json.loads((source / "ingest_summary.json").read_bytes())
    _require(cutoff.utcoffset() is not None and meta["date_tag"] == source.name and
             meta["job"] == source.parent.name and meta["job"] in ("ingest-eod", "ingest-morning"))
    manifest = meta["steps"]["nse_reports"]["manifest"]
    [rec] = [r for r in manifest["datasets"] if r.get("filename") == filename]
    seen = datetime.fromisoformat(rec["retrieved_at"])
    finished = datetime.fromisoformat(meta["finished_at_ist"])
    _require(seen.utcoffset() is not None and finished.utcoffset() is not None and
             seen <= finished <= cutoff and seen.astimezone(IST).date().isoformat() == source.name)
    _require(rec["file_date"] == day == manifest["report_date"] and rec["status"] == "VALIDATED_DOWNLOAD")
    _require(rec["source_url"] in {"https://" + host + "/content/cm/" + filename
                                  for host in ("nsearchives.nseindia.com", "nsearchives.nseindia.in")})
    raw = (report / filename).read_bytes()
    _require(len(raw) == rec["bytes"] and sha256(raw).hexdigest() == rec["sha256"])
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
        data = stream.read(64_000_001)
    _require(len(data) <= 64_000_000 and len(data) == rec["csv_bytes"]
             and sha256(data).hexdigest() == rec["csv_sha256"])
    rows = defaultdict(list)
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig")), strict=True)
    count = 0
    for x in reader:
        count += 1
        # A deleted row is never positive listing evidence. Preserve ambiguity.
        isin = x["ISIN"].strip() if not active_only or x.get("DelFlg", "N") == "N" else ""
        rows[x["TckrSymb"].strip(), x["SctySrs"].strip()].append(isin)
    _require(count and count == rec["rows"])
    return {k:v[0] for k, v in rows.items() if len(v) == 1 and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", v[0])}


def reconcile(staged, expected, cutoff, exceptions):
    """Keep quarantines separate. Report comparable instrument identifiers only."""
    try:
        master = dated_master(staged.staging_dir, expected, cutoff)
    except (OSError, TypeError, AttributeError, ValueError, KeyError, IndexError, EOFError, csv.Error):
        return {"status": "NO_VERIFIED_MASTER", "access_clearance": False}
    matched = []
    conflicts = []
    for group in ("unresolved_identity", "quarantine"):
        for symbol, series in exceptions.get(group, []):
            isin = master.get((symbol, series))
            prior = staged.deal_listing_isins.get((expected, symbol, series), set())
            if isin and prior and prior != {isin}:
                conflicts.append([symbol, series])
            elif isin:
                matched.append([symbol, series, isin, group])
    return {"status": "CHECKED", "matches": matched, "conflicts": conflicts,
            "access_clearance": False, "market_holds_removed": 0}
