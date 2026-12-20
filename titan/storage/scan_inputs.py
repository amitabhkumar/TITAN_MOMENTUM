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


def _weekend_sessions(target):
    from titan.common.calendar_gate import _load_calendar_year_metadata
    from titan.ingest.nse_reports import is_session
    prior = date.fromisoformat(previous_trading_day(str(target)))
    after = date.fromisoformat(next_trading_day(str(target)))
    covered, provisional = _load_calendar_year_metadata()
    if (target.weekday() != 5 or is_session(target) or not is_session(prior)
            or not {target.year, prior.year, after.year} <= covered - provisional):
        raise ValueError("Expected a confirmed closed Saturday and a completed prior session")
    return prior, after


def _weekend_plan(summary, job, day, prior, after, cutoff):
    """Bound Drive reads to exact dated inputs consumed by weekend_update."""
    import re
    from titan.pipeline.weekend_update import BSE
    from titan.pipeline.route8_state import stamp
    start, finish = (stamp(summary[k]).astimezone(IST) for k in ("started_at_ist", "finished_at_ist"))
    if (summary["job"] != job or summary["date_tag"] != str(day) or start.date() != day
            or finish.date() != day or not start <= finish <= cutoff
            or summary["is_trading_day"] is not (job == "ingest-eod")):
        raise ValueError("Wrong job, date or cutoff for acquisition")
    steps = summary["steps"]
    plan = {"reference_data/fetch_reference_data_summary.json": None, "nse_reports/manifest.json": None}
    refs = steps["reference_data"]["manifest"]["fetches"]
    for key, name in (("equity_l", "EQUITY_L.csv"), ("symbol_sector_map", "symbol_sector_map.csv"),
                      ("ca_feed", f"ca_feed_{day:%d%m%Y}.csv"), ("etf_list", f"etf_list_{day:%d%m%Y}.csv")):
        item = refs.get(key, {})
        if item.get("status") == "ok":
            if item["file"] != name:
                raise ValueError("Unexpected reference filename")
            plan["reference_data/" + name] = item["sha256"]
    nse = steps["nse_reports"]["manifest"]
    if nse["report_date"] != str(prior):
        raise ValueError("Wrong NSE session")
    if steps["nse_reports"]["ok"] is True:
        allowed = {f"REG1_IND{prior:%d%m%y}.csv", f"NSE_CM_security_{prior:%d%m%Y}.csv.gz",
                   f"sec_list_{prior:%d%m%Y}.csv"}
        for asof in (prior, after):
            allowed.update((f"eq_band_changes_{asof:%d%m%Y}.csv", f"sme_bands_complete_{asof:%d%m%Y}.csv"))
        for entry in nse["datasets"]:
            name = entry["filename"]
            if name not in allowed:
                raise ValueError("Unexpected or repeated NSE file")
            allowed.remove(name)
            plan["nse_reports/" + name] = entry["sha256"]
        plan["nse_reports/price_band_effective_history.json"] = nse["band_history"]["sha256"]
        plan["nse_reports/security_access_evidence.json"] = None
    if job == "ingest-weekly":
        plan["routes_coverage.json"] = None  # The paired pipeline reads this before the weekly review.
        plan["bse_weekly/manifest.json"] = None
        datasets = steps["bse_weekly"]["manifest"]["datasets"]
        for key in BSE:
            entry, = [r for r in datasets if r["dataset"] == key]
            prefix = "bse_weekly/" + key + "/"
            plan[prefix + "manifest.json"] = None
            if entry["status"] not in ("VALIDATED_SNAPSHOT", "VALIDATED_DATED_RECORDS"):
                continue
            if len(entry["exports"]) > 8:
                raise ValueError("Unbounded weekly export list")
            for export in entry["exports"]:
                rec, = [r for r in export["files"] if r["file"].endswith(".csv")]
                name = rec["file"]
                if not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}[.]csv", name) or prefix + name in plan:
                    raise ValueError("Unexpected or repeated BSE file")
                plan[prefix + name] = rec["sha256"]
    for expected in plan.values():
        if expected is not None and not re.fullmatch("[0-9a-f]{64}", expected):
            raise ValueError("Invalid file digest")
    return plan


def require_weekend_inputs(staging, target, cutoff):
    """Reject stale local fallbacks when a Drive-backed weekly restore was incomplete."""
    receipt = staging.parent / ".scan_inputs.json"
    if not receipt.is_file():
        return  # Local research inputs are independently checked by weekend_update.
    target = date.fromisoformat(str(target))
    prior, after = _weekend_sessions(target)
    doc = json.loads(receipt.read_bytes())
    state = doc["weekend_sources"]
    clock = datetime.fromisoformat(doc["cutoff"])
    if (state["target"] != str(target) or state["job"] not in ("run-weekly", "pipeline-weekly")
            or clock > cutoff or state["complete"] is not True):
        raise ValueError("Missing, stale or incomplete weekly restore")
    def verified(rel):
        proof = doc["verified"][str(rel)]
        raw = (staging / rel).read_bytes()
        if (datetime.fromisoformat(proof["modified_at"]) > clock
                or hashlib.sha256(raw).hexdigest() != proof["sha256"]):
            raise ValueError("Weekly staging input changed after restore")
        return raw
    expected = [("ingest-eod", prior)]
    if state["job"] == "pipeline-weekly":
        expected.append(("ingest-weekly", target))
    for job, day in expected:
        prefix = Path(job, str(day))
        summary = json.loads(verified(prefix / "ingest_summary.json"))
        for rel in _weekend_plan(summary, job, day, prior, after, clock):
            verified(prefix / rel)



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

    def _weekend_read(self, rel):
        # The weekly job never owns these paths. A pre-existing local file must
        # match the remote edition and must not be uploaded as a revision.
        path = self.staging / rel
        if path.is_file() and path not in self.downloaded:
            self.downloaded[path] = hashlib.sha256(path.read_bytes()).digest()
        data, proof = self.read(rel)
        if path in self.downloaded and self.downloaded[path] != hashlib.sha256(data).digest():
            raise ValueError(f"Previously restored file changed for {rel}")
        metadata = self.files[self.folder(rel.parts[:-1])][rel.name]
        if not metadata.get("md5Checksum"):
            raise ValueError(f"Missing Drive checksum for {rel}")
        if rel.name == "routes_coverage.json":
            items = json.loads(data)
            if not isinstance(items, list) or sorted(x["route_id"] for x in items) != list(range(1, 10)):
                raise ValueError("Incomplete weekly route receipt")
        return data, proof

    def weekend(self, job, target):
        """Read Friday or the last trading day. A sequential run produces its own Saturday."""
        state = self.log["weekend_sources"] = dict(target=str(target), job=job, complete=False)
        prior, after = _weekend_sessions(target)
        sources = [("ingest-eod", prior)]
        if job == "pipeline-weekly":
            sources.append(("ingest-weekly", target))
        for origin, day in sources:
            prefix = Path(origin, str(day))
            summary_path = prefix / "ingest_summary.json"
            raw, proof = self._weekend_read(summary_path)
            summary = json.loads(raw)
            plan = _weekend_plan(summary, origin, day, prior, after, self.cutoff)
            if datetime.fromisoformat(summary["finished_at_ist"]) > datetime.fromisoformat(proof["modified_at"]):
                raise ValueError("Ingest receipt persisted before acquisition")
            batch = {summary_path: (raw, proof)}
            for name, expected in plan.items():
                rel = prefix / name
                data, record = self._weekend_read(rel)
                if expected is not None and record["sha256"] != expected:
                    raise ValueError(f"Different acquisition for {rel}")
                batch[rel] = (data, record)
            # Refuse conflicts before adding any file from this acquisition.
            for rel, (raw, _) in batch.items():
                local = self.staging / rel
                if local.exists() and local.read_bytes() != raw:
                    raise ValueError(f"Conflicting local input {rel}")
            for rel, (raw, proof) in batch.items():
                self.keep(rel, raw, proof)
        state["complete"] = True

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
        if job in ("run-weekly", "pipeline-weekly") and not trading and target.weekday() == 5:
            try:
                self.weekend(job, target)
            except ERRORS as exc:
                self.log["gaps"].append(f"Weekend staging withheld. {exc}")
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
