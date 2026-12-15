"""Read only dated, pre-cutoff Drive inputs missing on a fresh job instance."""
from datetime import date, datetime, time
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from googleapiclient.errors import HttpError

from titan.common.calendar_gate import IST, next_trading_day, previous_trading_day
from titan.ingest.prior_close import checked_price_file
from titan.outcomes.recall import MissedMoverRecallReport
from titan.pipeline.weekly import SameCutoffRvol20Baseline
from titan.storage.eod_history import session_window
from titan.storage.eod_support import delivery_rows, staged_supplement

BASELINE = "same_cutoff_baseline.json"
RECALL = "recall_report.json"
ERRORS = (OSError, HttpError, ValueError, KeyError, TypeError, AttributeError)


def validated_snapshot(name, raw, day, cutoff):
    if name == RECALL:
        report = MissedMoverRecallReport.model_validate_json(raw)
        if report.session_date != str(day) or datetime.combine(day, time(15, 30), IST) > cutoff:
            raise ValueError("Recall date outside completed window")
        return report
    if name == "baseline_closes.json":
        value = json.loads(raw)
        if value["session"] != str(day) or not datetime.combine(day, time(15, 30), IST) <= datetime.fromisoformat(value["cutoff"]) <= cutoff:
            raise ValueError("Wrong result window")
        return value
    if name != BASELINE:
        raise ValueError("Unexpected learning file")
    snapshot = SameCutoffRvol20Baseline.model_validate_json(raw)
    created = datetime.fromisoformat(snapshot.created_at_ist)
    target = date.fromisoformat(next_trading_day(str(day)))
    if (snapshot.baseline_id != f"BASE-RVOL20-{target}" or str(target) != snapshot.session_date or created > cutoff
            or created < datetime.combine(day, time(15, 30), IST)
            or datetime.fromisoformat(snapshot.cutoff_time_ist) != datetime.combine(target, time(8, 30), IST)):
        raise ValueError("Baseline outside its signal and target sessions")
    picks = snapshot.top5_negative + snapshot.top5_positive
    if not picks or len({p.isin for p in picks}) != len(picks):
        raise ValueError("Empty or duplicate baseline")
    if any(p.realized_daily_return_pct is not None or p.realized_signed_return_pct is not None for p in picks):
        raise ValueError("A frozen baseline cannot include outcomes")
    for side, lst in [("Positive", snapshot.top5_positive), ("Negative", snapshot.top5_negative)]:
        for rank, pick in enumerate(lst, 1):
            if (pick.side != side or pick.rank != rank or not pick.rvol20 > 0
                    or (pick.prior_return_pct if side == "Positive" else -pick.prior_return_pct) <= 0):
                raise ValueError("Invalid frozen pick")
    return snapshot


def unique(items):
    result = {}
    for item in items:
        name = item["name"]
        result[name] = None if name in result else item
    return result


class ScanInputs:
    def __init__(self, client, staging, cutoff, downloaded):
        self.client, self.staging = client, staging
        self.cutoff, self.downloaded = cutoff, downloaded
        self.folders, self.files = {}, {}
        self.log = {"cutoff": cutoff.isoformat(), "verified": {}, "gaps": []}

    def folder(self, parts):
        parent = self.client.root_folder_id
        for part in ("staging", *parts):
            if parent not in self.folders:
                self.folders[parent] = unique(self.client.list_folders(parent))
            item = self.folders[parent].get(part)
            if not item:
                return None
            parent = item["id"]
        return parent

    def read(self, rel):
        parent = self.folder(rel.parts[:-1])
        if not parent:
            raise ValueError("Missing or ambiguous folder")
        if parent not in self.files:
            self.files[parent] = unique(self.client.list_files(parent))
        item = self.files[parent].get(rel.name)
        if not item:
            raise ValueError("Missing or ambiguous file")
        modified = datetime.fromisoformat(item["modifiedTime"])
        if modified > self.cutoff:
            raise ValueError("Drive version after cutoff")
        local = self.staging / rel
        raw = local.read_bytes() if local in self.downloaded else self.client.download_bytes(item["id"])
        if item.get("md5Checksum") and hashlib.md5(raw, usedforsecurity=False).hexdigest() != item["md5Checksum"]:
            raise ValueError("Drive version changed during retrieval")
        return raw, dict(file_id=item["id"], modified_at=modified.isoformat(), sha256=hashlib.sha256(raw).hexdigest())

    def keep(self, rel, raw, proof):
        path = self.staging / rel
        if path.exists() and path.read_bytes() != raw:
            raise ValueError("Conflicting local acquisition")
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(raw)
        self.downloaded[path] = hashlib.sha256(raw).digest()
        self.log["verified"][str(rel)] = proof

    def learning(self, job, name, days):
        parent = self.folder([job])
        if not parent:
            self.log["gaps"].append(f"No {job} folder")
            return
        if parent not in self.folders:
            self.folders[parent] = unique(self.client.list_folders(parent))
        folders = self.folders[parent]
        for day in days:
            rel = Path(job, str(day), name)
            try:
                if str(day) not in folders:
                    if len(days) == 1:
                        raise ValueError("No dated folder")
                    continue
                raw, proof = self.read(rel)
                snapshot = validated_snapshot(name, raw, day, self.cutoff)
                if name == BASELINE and not (datetime.fromisoformat(snapshot.created_at_ist)
                        <= datetime.fromisoformat(proof["modified_at"]) <= datetime.fromisoformat(snapshot.cutoff_time_ist)):
                    raise ValueError("Baseline persisted before creation or after forecast cutoff")
                self.keep(rel, raw, proof)
            except ERRORS as exc:
                self.log["gaps"].append(f"{rel}: {exc}")

    def supplements(self, days):
        from zipfile import BadZipFile
        import csv
        base = self.staging.parent / "eod_history/support"
        parent = self.folder(["ingest-eod"])
        if not parent:
            return
        folders = unique(self.client.list_folders(parent))
        self.folders[parent] = folders
        for day in days:
            if str(day) not in folders:
                continue
            index = day.strftime("ind_close_all_%d%m%Y.csv")
            delivery = day.strftime("SCBSEALL%d%m.zip")
            for name, paths in ((index, ("nse_market_data/manifest.json", "nse_market_data/"+index)),
                                (delivery, ("ingest_summary.json", "bse_data/delivery/00_"+delivery))):
                if (base / str(day) / name).is_file():
                    continue
                prefix = Path("ingest-eod", str(day))
                try:
                    with TemporaryDirectory() as tmp:
                        values = {rel: self.read(prefix/rel) for rel in paths}
                        folder = Path(tmp) / str(day)
                        for rel, (raw, _) in values.items():
                            (folder/rel).parent.mkdir(exist_ok=True, parents=True)
                            (folder/rel).write_bytes(raw)
                        if name == index:
                            checked_price_file(folder/"nse_market_data", index, "indices", day, self.cutoff)
                        else:
                            delivery_rows(staged_supplement(folder, self.cutoff)[delivery], day)
                        for rel, (raw, proof) in values.items():
                            self.keep(prefix/rel, raw, proof)
                except (*ERRORS, BadZipFile, csv.Error) as exc:
                    self.log["gaps"].append(f"{day} {name}: {exc}")

    def industry(self, prior):
        """Restore one cumulative, validated EOD reference without editing an earlier snapshot."""
        from titan.common.industry import MASTER, validate_cache
        for day in session_window(prior, 5):
            prefix = Path("ingest-eod", str(day))
            rel = prefix / "reference_data" / MASTER
            try:
                parent = self.folder(rel.parts[:-1])
                if not parent:
                    continue
                if parent not in self.files:
                    self.files[parent] = unique(self.client.list_files(parent))
                if MASTER not in self.files[parent]:
                    continue
                raw, proof = self.read(rel)
                path = prefix / "ingest_summary.json"
                manifest, receipt = self.read(path)
                summary = json.loads(manifest)
                if summary["date_tag"] != str(day):
                    raise ValueError("Mismatched issuer master date")
                validate_cache(raw, summary["industry_master"], day, self.cutoff)
                self.keep(path, manifest, receipt)
                self.keep(rel, raw, proof)
                return
            except ERRORS as exc:
                self.log["gaps"].append(f"{rel}: {exc}")

    def restore(self, job, target, trading):
        mode = job.split("-", 1)[-1]
        try:
            prior = date.fromisoformat(previous_trading_day(str(target)))
        except ValueError as exc:
            self.log["gaps"].append(str(exc))
            return self.log
        days = session_window(prior) if mode == "weekly" else [prior]
        jobs = [("pipeline-postmarket", RECALL, days)]
        if mode == "weekly":
            jobs.append(("pipeline-postmarket", "baseline_closes.json", days))
        if mode in ("morning", "weekly", "evening"):
            signals = ([target, prior] if mode == "evening" and trading else
                       session_window(prior, 61)[1:] if mode == "weekly" else days)
            jobs.append(("pipeline-evening", BASELINE, signals))
        for args in jobs:
            try:
                self.learning(*args)
            except ERRORS as exc:
                self.log["gaps"].append(f"{args[0]}: {exc}")
        if mode in ("morning", "evening") and trading:
            try:
                self.industry(prior)
            except ERRORS as exc:
                self.log["gaps"].append(f"Industry cache: {exc}")
            try:
                self.supplements(session_window(target if mode == "evening" else prior))
            except ERRORS as exc:
                self.log["gaps"].append(f"Market supplements: {exc}")
        path = self.staging.parent / ".scan_inputs.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.log, sort_keys=True), encoding="utf-8")
        return self.log
