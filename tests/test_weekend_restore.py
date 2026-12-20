"""Fresh instances restore only the dated, read-only acquisitions needed by a closed Saturday."""
from datetime import date, datetime
from hashlib import md5, sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from titan.pipeline.weekend_update import BSE
from titan.storage.scan_inputs import ScanInputs, require_weekend_inputs

DAY = date(2026, 12, 19)
CLOCK = datetime.fromisoformat("2026-12-19T08:00:00+05:30")
FRI = "ingest-eod/2026-12-18"
SAT = "ingest-weekly/2026-12-19"


def dump(obj):
    return json.dumps(obj).encode()


class ReadOnly:
    root_folder_id = "drive"

    def __init__(self):
        self.data, self.times, self.calls = {}, {}, []
        self.duplicate = self.changed = self.omit_checksum = ""
        self.day(FRI)
        self.day(SAT)

    def day(self, prefix):
        job, day = prefix.split("/")
        weekly = prefix == SAT
        key = f"drive/staging/{prefix}/"
        eq = b"ticker\nA\n"
        manifest = dict(fetches={"equity_l": dict(file="EQUITY_L.csv", status="ok", sha256=sha256(eq).hexdigest())})
        self.data[key+"reference_data/EQUITY_L.csv"] = eq
        self.data[key+"reference_data/fetch_reference_data_summary.json"] = dump(manifest)
        steps = dict(reference_data=dict(manifest=manifest),
                     nse_reports=dict(ok=False, manifest=dict(report_date="2026-12-18")))
        self.data[key+"nse_reports/manifest.json"] = dump(steps["nse_reports"]["manifest"])
        if weekly:
            feeds = [dict(dataset=k, status="FAILED") for k in BSE]
            steps["bse_weekly"] = dict(manifest=dict(datasets=feeds))
            self.data[key+"bse_weekly/manifest.json"] = dump(dict(datasets=feeds))
            for rec in feeds:
                self.data[key+"bse_weekly/"+rec["dataset"]+"/manifest.json"] = dump(rec)
            self.data[key+"routes_coverage.json"] = dump([dict(route_id=i) for i in range(1,10)])
        self.data[key+"ingest_summary.json"] = dump(dict(
            job=job, date_tag=day, is_trading_day=not weekly, steps=steps, status="PARTIAL",
            started_at_ist=day+"T06:00:00+05:30" if weekly else day+"T20:00:00+05:30",
            finished_at_ist=day+"T06:50:00+05:30" if weekly else day+"T21:00:00+05:30"))
        self.data[key+"unrelated.csv"] = b"Do not download"

    def list_folders(self, parent):
        depth = len(parent.split("/"))
        children = {f.split("/")[depth] for f in self.data
                    if f.startswith(parent+"/") and len(f.split("/")) > depth+1}
        return [dict(name=k, id=parent+"/"+k) for k in children]

    def list_files(self, parent):
        items = []
        for path, raw in self.data.items():
            if str(Path(path).parent) != parent:
                continue
            when = "2026-12-19T06:51:00+05:30" if SAT in path else "2026-12-18T21:15:00+05:30"
            entry = dict(name=Path(path).name, id=path, modifiedTime=self.times.get(path, when))
            if path != self.omit_checksum:
                entry["md5Checksum"] = md5(raw, usedforsecurity=False).hexdigest()
            items.append(entry)
            if self.duplicate == path:
                items.append(dict(entry))
        return items

    def download_bytes(self, key):
        self.calls.append(key)
        return self.data[key] + (b"changed" if self.changed == key else b"")


class WeekendRestore(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)/"staging"
        self.cloud = ReadOnly()
        self.downloaded = {}
        self.file = "drive/staging/"+FRI+"/reference_data/EQUITY_L.csv"

    def run_job(self, name="run-weekly", day=DAY, trading=False):
        return ScanInputs(self.cloud, self.base, CLOCK, self.downloaded).restore(name, day, trading)

    def test_sequential_never_restores_saturday(self):
        log = self.run_job()
        self.assertTrue(log["weekend_sources"]["complete"])
        self.assertEqual(len(self.cloud.calls), 4)
        self.assertFalse((self.base/SAT).exists())
        self.assertFalse(any("unrelated" in key or SAT in key for key in self.cloud.calls))
        require_weekend_inputs(self.base, DAY, CLOCK)
        self.run_job()
        self.assertEqual(len(self.cloud.calls), 4)  # verified, reused, no duplicate transfer
        files = {p: sha256(p.read_bytes()).digest() for p in self.base.rglob("*") if p.is_file()}
        self.assertEqual(self.downloaded, files)  # exact skip hashes for sync_up

    def test_standalone_restores_both_inputs_without_arbitrary_files(self):
        log = self.run_job("pipeline-weekly")
        self.assertTrue(log["weekend_sources"]["complete"])
        self.assertEqual(len(self.cloud.calls), 16)
        self.assertTrue((self.base/SAT/"routes_coverage.json").exists())
        self.assertFalse(any("unrelated" in key for key in self.cloud.calls))
        require_weekend_inputs(self.base, DAY, CLOCK)
        (self.base/SAT/"ingest_summary.json").write_bytes(b"{}")
        with self.assertRaises(ValueError):
            require_weekend_inputs(self.base, DAY, CLOCK)

    def test_unverified_remote_inputs_fail_closed(self):
        for prop in ("changed", "duplicate", "omit_checksum"):
            with self.subTest(prop=prop):
                self.cloud = ReadOnly()
                setattr(self.cloud, prop, self.file)
                result = self.run_job()
                self.assertFalse(result["weekend_sources"]["complete"])
                self.assertFalse((self.base/FRI).exists())
                with self.assertRaises(ValueError):
                    require_weekend_inputs(self.base, DAY, CLOCK)

    def test_missing_receipt_or_mismatched_content(self):
        self.cloud.data[self.file] = b"Different acquisition"
        self.assertFalse(self.run_job()["weekend_sources"]["complete"])
        del self.cloud.data[self.file]
        self.assertFalse(self.run_job()["weekend_sources"]["complete"])
        self.assertFalse(self.downloaded)

    def test_no_backdating_no_conflicting_overwrite(self):
        self.cloud.times[self.file] = "2026-12-19T08:00:01+05:30"
        self.assertFalse(self.run_job()["weekend_sources"]["complete"])
        self.cloud.times.clear()
        path = self.base/FRI/"reference_data/EQUITY_L.csv"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"preserved")
        self.assertFalse(self.run_job()["weekend_sources"]["complete"])
        self.assertEqual(path.read_bytes(), b"preserved")
        self.assertEqual(self.downloaded[path], sha256(b"preserved").digest())
        with self.assertRaises(ValueError):
            require_weekend_inputs(self.base, DAY, CLOCK)

    def test_no_transport_for_wrong_job_or_date(self):
        self.run_job(day=date(2026,12,20))
        self.run_job(day=date(2026,12,18),trading=True)
        self.run_job(name="ingest-weekly")
        self.assertEqual(self.cloud.calls, [])

