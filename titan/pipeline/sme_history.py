"""Restore dated supplementary SME identities from the same private EOD acquisition.

Read only the two files named in a restored manifest. Do not extend the calendar,
mutate staging, or use a later session's master for a missing date.
"""
from collections import Counter
import csv
import zlib
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from titan.pipeline.primary_evidence import _object, check, instant
from titan.pipeline.sme_identity import read


def unique(items):
    counts = Counter(r["name"] for r in items)
    return {r["name"]: r["id"] for r in items if counts[r["name"]] == 1 and r["id"]}


class History:
    """One bounded reader per discovery run. No background collection or Drive writes."""

    def __init__(self, client):
        self.client = client
        self.folders = {}
        self.sessions = {}
        self.failures = 0

    def _drive(self, method, key):
        check(self.failures < 2)
        try:
            return method(key)
        except Exception as exc:
            # Isolate provider and transport errors. Never publish a URL or a credential.
            self.failures += 1
            raise OSError(type(exc).__name__) from None

    def _child(self, parent, name):
        if parent not in self.folders:
            self.folders[parent] = unique(self._drive(self.client.list_folders, parent))
        return self.folders[parent][name]

    def _load(self, archive, day, cutoff):
        check(type(day) is date)
        source = Path(archive) / "NSE" / str(day)
        summary = source / "ingest_summary.json"
        if not summary.is_file():
            return None
        raw = summary.read_bytes()
        meta = json.loads(raw, object_pairs_hook=_object)
        check(meta["date_tag"] == str(day) and meta["job"] == "ingest-eod")
        manifest = meta.get("steps", {}).get("nse_reports", {}).get("manifest")
        if not manifest:
            return None  # Historical UDiFF identity has its own independent verification.
        check(manifest["report_date"] == str(day) and instant(meta["finished_at_ist"]) <= cutoff)
        names = (f"sme_bands_complete_{day:%d%m%Y}.csv", f"NSE_CM_security_{day:%d%m%Y}.csv.gz")
        entries = {}
        for name, limit in zip(names, (2_000_000, 8_000_000)):
            [row] = [r for r in manifest["datasets"] if r.get("filename") == name]
            check(row["file_date"] == str(day) and row["status"] == "VALIDATED_DOWNLOAD"
                  and instant(row["retrieved_at"]) <= instant(meta["finished_at_ist"])
                  and 0 < row["bytes"] <= limit)
            entries[name] = row
        check(self.failures < 2)
        folder = self.client.root_folder_id
        for part in ("staging", "ingest-eod", str(day), "nse_reports"):
            folder = self._child(folder, part)
        files = unique(self._drive(self.client.list_files, folder))
        check(all(n in files for n in names) and files[names[0]] != files[names[1]])
        with TemporaryDirectory(prefix="titan-sme-") as tmp:
            path = Path(tmp) / "ingest-eod" / str(day)
            reports = path / "nse_reports"
            reports.mkdir(parents=True)
            (path / summary.name).write_bytes(raw)
            for name in names:
                data = self._drive(self.client.download_bytes, files[name])
                check(len(data) == entries[name]["bytes"] and sha256(data).hexdigest() == entries[name]["sha256"])
                (reports / name).write_bytes(data)
            return read(path, day, cutoff)

    def get(self, archive, day: date, cutoff, gaps):
        key = (Path(archive), day, cutoff)
        if key not in self.sessions:
            value = issue = None
            try:
                check(cutoff.utcoffset() is not None)
                value = self._load(archive, day, cutoff)
            except (ValueError, TypeError, LookupError, AttributeError, OSError,
                    EOFError, csv.Error, OverflowError, zlib.error) as exc:
                issue = type(exc).__name__
            self.sessions[key] = (value, issue)
        value, issue = self.sessions[key]
        if issue:
            gaps.append(f"{day} archived SME evidence held ({issue})")
        return value
