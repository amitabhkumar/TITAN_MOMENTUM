"""Use exact read-back originals as input to the normal PDF validator.

A recovery never supplies a decision, text review, trading permission, or
publication receipt. Only the normal archive writer can commit the new object.
"""
from collections import OrderedDict
from datetime import datetime, timedelta
from hashlib import md5
from io import BytesIO
import json
import re
from zipfile import ZipFile, ZIP_STORED, ZIP_DEFLATED, BadZipFile

from titan.ingest import filing_archive as fa


def _require(ok):
    if not ok:
        raise ValueError("Unverified recovered original")


def _read(client, item, limit, expected=None):
    body = client.download_bytes(item["id"])
    _require(0 < len(body) <= limit and item.get("createdTime")
             and item["createdTime"] == item.get("modifiedTime")
             and fa.checksum(body) == item.get("sha256Checksum")
             and md5(body, usedforsecurity=False).hexdigest() == item.get("md5Checksum"))
    if expected is not None:
        _require(expected["id"] == item["id"] and expected["bytes"] == len(body)
                 and expected["sha256"] == fa.checksum(body))
    return body


def _stamp(value):
    stamp = datetime.fromisoformat(value)
    _require(stamp.utcoffset() is not None)
    return stamp


class Originals:
    """Index verified receipts once. Bound the memory used by ZIP readback."""
    def __init__(self, drive, *, folders=None):
        self.drive = drive
        self.by_key = {}
        self.cache = OrderedDict()
        if folders is None:
            folders = drive.list_folders(drive.root_folder_id)
        folders = list(folders)
        for directory in folders:
            match = re.fullmatch(r"TITAN_R122_([0-9]{8})_ISOLATED_EVIDENCE", directory["name"])
            if match:
                self._load(directory["id"], match[1])
        self.supplement = _Supplement(self, folders)

    def _load(self, fid, date):
        listing = self.drive.list_files(fid)
        files = {f["name"]: f for f in listing}
        _require(len(files) == len(listing))
        if not files:
            return
        _require("Receipt.json" in files)
        receipt = json.loads(_read(self.drive, files["Receipt.json"], 8000000))
        saved = receipt["verified"]
        plan = json.loads(_read(self.drive, files["Plan.json"], 8000000, saved["Plan.json"]))
        started, finished = _stamp(receipt["start"]), _stamp(receipt["finished"])
        _require(receipt["production"] is plan["production"] is False
                 and receipt["start"] == plan["start"] and started <= finished <= datetime.now(fa.IST)
                 and started.astimezone(fa.IST).strftime("%Y%m%d") == date
                 and re.fullmatch(r"titan-r122-recover-[a-f0-9]{7}-[a-z0-9]+", receipt["execution"])
                 and set(files) == set(saved) | {"Receipt.json"}
                 and len(set(plan["plan"])) == len(plan["plan"])
                 and set(plan["plan"]) <= set(plan["missing"])
                 and set(receipt["attempted"]) == set(plan["plan"][:len(receipt["attempted"])]))
        for key, entry in receipt["attempted"].items():
            row = entry["row"]
            _require(key == fa.request_key(row) and row == plan["linked"][key]
                     and row["state"] == "Listed" and row["attachment"]
                     and row["attachment"] == fa.attachment(row["url"]) and key not in self.by_key)
            if "error" in entry:
                # A failed attempt is never a source for this worker.
                self.by_key[key] = None
                continue
            name = "Originals%03d.zip" % entry["batch"]
            [http] = entry["observed_http"]
            _require(http[0] == 200 and http[1] is True and entry["assessed"] is False
                     and _stamp(row["public"]) <= _stamp(row["collected"]) <= started
                     <= _stamp(entry["started"]) <= _stamp(http[2]) <= _stamp(entry["retrieved"])
                     <= _stamp(saved[name]["verified_at"]) <= finished
                     and saved[name]["id"] == files[name]["id"]
                     and saved[name]["sha256"] == files[name]["sha256Checksum"])
            self.by_key[key] = (entry, files[name], saved[name], receipt["execution"])

    def read(self, item):
        key = fa.request_key(item)
        if key not in self.supplement.legacy:
            return self.supplement.read(key, item)
        link = self.by_key[key]
        if link is None:
            raise fa.RelistingConflict("Unsuccessful previous recovery")
        entry, file, proof, execution = link
        row = entry["row"]
        if (row["url"] != item["url"] or row["public"] != item["public"]
                or row["subject"] != item["subject"] or not fa._same_capture_or_relisted(row, item)):
            raise fa.RelistingConflict("Recovered disclosure changed")
        fid = file["id"]
        if fid not in self.cache:
            if len(self.cache) >= 2:
                self.cache.popitem(last=False)
            self.cache[fid] = _read(self.drive, file, 64000000, proof)
        self.cache.move_to_end(fid)
        with ZipFile(BytesIO(self.cache[fid])) as bundle:
            _require(len(bundle.namelist()) == len(set(bundle.namelist()))
                     and all(m.compress_type == ZIP_STORED for m in bundle.infolist()))
            _require(json.loads(bundle.read("items.json"))[key] == entry)
            body = bundle.read(key + ".pdf")
        _require(len(body) == entry["bytes"] <= fa.MAX_BYTES and entry["sha256"] == fa.checksum(body)
                 and body.startswith(b"%PDF-") and b"%%EOF" in body[-4096:])
        return body, dict(execution=execution, batch_sha256=proof["sha256"],
                          retrieved_at=entry["retrieved"], sha256=entry["sha256"])


# These inputs are only byte sources for the ordinary archive validator.
# Never adopt text, coverage, decisions or authority from a recovery package.
_FOLDER = re.compile(r"TITAN_R(131|132)_([0-9]{8})_PRIVATE_(CASE_CHECK|PRIOR_ORIGINALS)")
_HASH = re.compile(r"[a-f0-9]{64}")
_LIMIT = 64_000_000
_FALSE = ("production", "publishable", "forecast_credit", "assessment_complete",
          "historical_substitution", "trade_clearance")


def _unique(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs))
    return obj


def _object(raw):
    obj = json.loads(raw, object_pairs_hook=_unique)
    _require(isinstance(obj, dict))
    return obj


def _files(rows):
    files = {r["name"]: r for r in rows}
    _require(len(files) == len(rows) == len({r["id"] for r in rows}))
    return files


def _safe(bundle, prior):
    entries = bundle.infolist()
    _require(1 <= len(entries) <= 256 and len({x.filename for x in entries}) == len(entries)
             and sum(x.file_size for x in entries) <= 128_000_000)
    for x in entries:
        _require(x.compress_type == (ZIP_STORED if prior else ZIP_DEFLATED)
                 and not x.flag_bits & 1 and (x.external_attr >> 28) in (0, 8)
                 and x.filename == x.orig_filename
                 and re.fullmatch(r"(?:[A-Za-z0-9_-]+/)?[A-Za-z0-9_-]+(?:[.][A-Za-z0-9]+){1,2}", x.filename)
                 and 0 <= x.file_size <= fa.MAX_BYTES and x.file_size <= 256 * max(1, x.compress_size))


def _doc(bundle, name):
    _require(0 < bundle.getinfo(name).file_size <= 2_000_000)
    return _object(bundle.read(name))


def _unchanged(item):
    return (item.get("createdTime") == item.get("modifiedTime") and item.get("createdTime")
            and _stamp(item["createdTime"]) <= datetime.now(fa.IST))


def _entry(row, day):
    url = row["attachment_url"]
    original = dict(news=row["news_id"], code=row["scrip_code"], attachment=row["attachment"],
                    url=url, page_hash=row["page_sha256"], state="Listed")
    published = _stamp(row["publication_IST"]).astimezone(fa.IST)
    observed = _stamp(row["receipt_date"]).astimezone(fa.IST)
    _require(fa.request_key(original) == row["key"]
             and re.fullmatch("[a-z0-9_-]{1,100}", original["news"])
             and re.fullmatch("[0-9]{6}", original["code"])
             and original["attachment"] and fa.attachment(url) == original["attachment"]
             and _HASH.fullmatch(original["page_hash"]) and published <= observed
             and observed.date().isoformat() == day)
    return dict(original, public=published.isoformat(), collected=observed.isoformat())


def _receipt(plan, receipt, files, version, prior, day):
    result = receipt["status"]
    kind = "originals" if prior else "evidence"
    started, ended = _stamp(plan["start"]), _stamp(receipt["finished"])
    _require(re.fullmatch(r"titan-r"+version+"-"+kind+r"-[a-f0-9]{7}-[a-z0-9]+", plan["execution"])
             and result in ("CAPTURED", "PARTIAL")
             and all(plan[k] == receipt[k] for k in ("day", "start", "execution"))
             and started.astimezone(fa.IST).date().isoformat() == day == plan["day"]
             and ended.astimezone(fa.IST).date().isoformat() == day
             and started <= ended <= _stamp(files["Receipt.json"]["createdTime"]) <= datetime.now(fa.IST)
             and plan["source"] == "https://www.bseindia.com/corporates/ann.html"
             and all(obj[k] is False for obj in (plan, receipt) for k in _FALSE)
             and plan["attachments_requested"] is receipt["attachments_requested"] is True
             and plan["visible"] is True and plan["max_passes"] == 1 and plan["retries"] == 0
             and plan["browser_budget_seconds"] == (3270 if prior else 900)
             and all(_HASH.fullmatch(plan[f]) for f in ("collector_sha256", "reader_sha256")))
    proof = receipt["verified"]
    _require(set(proof) == set(files) - {"Receipt.json"} and "Receipt.json" not in proof)
    for name, meta in proof.items():
        obj = files[name]
        _require(_unchanged(obj) and meta["id"] == obj["id"] and meta["sha256"] == obj["sha256Checksum"]
                 and _HASH.fullmatch(meta["sha256"]) and 0 < meta["bytes"] <= _LIMIT
                 and started <= _stamp(obj["createdTime"]) <= _stamp(meta["verified_at"]) <= ended)
    ready = _stamp(proof["Plan.json"]["verified_at"])
    if not prior:
        valid = receipt["verification"]
        _require(set(proof) == {"Plan.json", "Capture.zip"} and receipt["frozen_scan_unchanged"] is True
                 and fa.pack(plan) == fa.pack({k: receipt[k] for k in plan})
                 and _HASH.fullmatch(receipt["evidence_index_sha256"])
                 and result == "CAPTURED" and valid["exit"] == 0 and valid["timeout"] is False
                 and valid["denial_or_failure"] == []
                 and sorted(valid["verified_pdf_ids"]) == sorted(r["news_id"] for r in plan["items"]))
    else:
        _require(version == "132" and plan["request"] == receipt["request"]
                 and plan["request_sha256"] == receipt["request_sha256"]
                 and _HASH.fullmatch(receipt["request_sha256"])
                 and receipt["skipped"] == len(plan["skipped_existing"])
                 and set(proof) == {"Plan.json"} | {"Originals%03d.zip" % i for i in range(len(proof)-1)})
        # Only an exact original selection can reproduce this digest. Do not
        # guess an interleaving if the collector skipped existing attachments.
        _require(plan["skipped_existing"] == []
                 and fa.checksum(fa.pack(plan["items"]) + b"\n") == receipt["request_sha256"])
        urls = [r["attachment_url"] for r in plan["items"]]
        attempted = receipt["attempted"]
        _require(len(set(urls)) == len(urls) and set(attempted) == set(urls[:len(attempted)]))
        if result == "PARTIAL":
            [stop] = receipt["stop"]
            _require(set(stop) == {"at", "reason"} and stop["reason"] == "Budget"
                     and ready <= _stamp(stop["at"]) <= ended
                     and all(_stamp(v["retrieved"]) <= _stamp(stop["at"]) for v in attempted.values()))
        else:
            _require(receipt["stop"] == [])
        matched = sum(bool(v.get("file") and v.get("match") and v.get("verified_http"))
                      for v in attempted.values())
        _require(matched == receipt["matching"] and
                 ((matched == len(urls) and not receipt["stop"]) == (result == "CAPTURED")))
    return ready, started + timedelta(seconds=plan["browser_budget_seconds"])


class _Supplement:
    """Keep older releases cold until an item from their capture date is requested."""
    def __init__(self, owner, folders):
        self.owner = owner
        self.legacy = set(owner.by_key)
        self.dates, self.bad, self.urls = {}, set(), {}
        self.pages, self.locations, self.parsed = OrderedDict(), {}, {}
        self.root = folders
        for f in folders:
            hit = _FOLDER.fullmatch(f["name"])
            if hit and not (hit[1] == "131" and hit[3] == "PRIOR_ORIGINALS"):
                self.dates.setdefault(hit[2], []).append((hit[1], hit[3], f))
        # The post-market worker needs exact keys to avoid a fresh browser request.
        self.discover(datetime.now(fa.IST).date())

    def discover(self, day):
        rows = self.dates.pop(day.strftime("%Y%m%d"), ())
        for version, kind, folder in rows:
            try:
                self.load(folder, version, kind == "PRIOR_ORIGINALS", day.isoformat())
            except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as error:
                fa.LOG.warning("Prior PDF evidence held for %s (%s)", day, type(error).__name__)

    def load(self, folder, version, prior, day):
        drive = self.owner.drive
        files = _files(drive.list_files(folder["id"]))
        if "Plan.json" not in files:
            return
        plan_raw = _read(drive, files["Plan.json"], 8_000_000)
        plan = _object(plan_raw)
        items = plan["items"]
        _require(isinstance(items, list) and len(items) <= 3000)
        by_key = self.owner.by_key
        links = []
        for info in items:
            row = _entry(info, day)
            _require(_stamp(row["collected"]) <= _stamp(plan["start"]))
            key, url = info["key"], row["url"]
            if key in by_key or url in self.urls or info.get("alternate_keys"):
                self.bad.add(key)
                if url in self.urls:
                    self.bad.add(self.urls[url])
                for alt in info.get("alternate_keys", []):
                    _require(_HASH.fullmatch(alt))
                    self.bad.add(alt)
                    by_key.setdefault(alt, None)
            self.urls[url] = key
            by_key.setdefault(key, None)
            links.append((key, row, info))
        if "Receipt.json" not in files:
            return
        meta = files["Receipt.json"]
        _require(_unchanged(meta))
        receipt = _object(_read(drive, meta, 8_000_000))
        saved = receipt["verified"]
        _require(saved["Plan.json"]["bytes"] == len(plan_raw))
        ready, expires = _receipt(plan, receipt, files, version, prior, day)
        details = dict(day=day, version=version, prior=prior, receipt=receipt, ready=ready, expires=expires,
                       sha=meta["sha256Checksum"], plan_hash=saved["Plan.json"]["sha256"])
        for key, row, info in links:
            if key in self.legacy or key in self.bad:
                continue
            link = dict(row=row, info=info, details=details)
            name = "Capture.zip"
            if prior:
                attempt = receipt["attempted"].get(row["url"])
                if attempt is None:
                    # Unattempted suffix of a finalized Budget receipt. The
                    # standard queue alone controls future eligibility.
                    if receipt["status"] == "PARTIAL":
                        by_key.pop(key, None)
                        self.urls.pop(row["url"], None)
                    continue
                if not attempt.get("match") or not attempt.get("verified_http"):
                    continue
                name = "Originals%03d.zip" % attempt["batch"]
                link["result"] = attempt
            by_key[key] = (link, files[name], saved[name], receipt["execution"])

    def read(self, key, item):
        if key not in self.owner.by_key and self.dates and item.get("state") == "Listed" and item.get("public"):
            self.discover(_stamp(item["public"]).astimezone(fa.IST).date())
            if key not in self.owner.by_key and item.get("collected"):
                self.discover(_stamp(item["collected"]).astimezone(fa.IST).date())
        if key not in self.owner.by_key and item.get("url") not in self.urls:
            return None
        try:
            _require(key not in self.bad and self.owner.by_key.get(key))
            link, file, proof, execution = self.owner.by_key[key]
            row, info, details = link["row"], link["info"], link["details"]
            _require(all(item[k] == row[k] for k in ("news", "code", "state", "attachment", "url"))
                     and _stamp(item["public"]) == _stamp(row["public"])
                     and _stamp(row["collected"]) <= _stamp(item["collected"]) <= datetime.now(fa.IST)
                     and _HASH.fullmatch(item["page_hash"]) and 0 < len(item["subject"].strip()) < 500)
            if details["prior"]:
                _require(info["announcement"] == item["subject"] and not info["alternate_keys"]
                         and info["NEWSID"] == row["news"] and str(info["SCRIP_CD"]) == row["code"]
                         and info["ATTACHMENTNAME"] == row["attachment"]
                         and any(m["sha256"] == row["page_hash"] and m["retrieved_at"] == row["collected"]
                                 for m in info["manifest"]))
            original = self.page(row, details)
            _require(fa._announcement_public_time(original) == _stamp(row["public"])
                     and original["NEWSSUB"] == item["subject"]
                     and str(original["SCRIP_CD"]) == row["code"]
                     and original["ATTACHMENTNAME"] == row["attachment"])
            routine, question, _, priority = fa.classify_bse_notice(original)
            old = dict(row, subject=original["NEWSSUB"], question=question,
                       tier=2 if routine else (0 if priority else 1))
            _require(old["question"] == item["question"] and old["tier"] == item["tier"]
                     and fa._same_capture_or_relisted(old, item))
            entry, body = self.extract(link, file, proof)
            received = _stamp(entry["retrieved"])
            _require(details["ready"] <= _stamp(entry["start"]) <= _stamp(entry["observed"]) <= received
                     <= _stamp(file["createdTime"]) <= _stamp(proof["verified_at"])
                     and _stamp(entry["start"]) <= details["expires"]
                     and (received <= details["expires"] or (details["prior"]
                          and received <= details["expires"] + timedelta(seconds=20)))
                     and entry["news"] == row["news"]
                     and entry["scrip"] == row["code"] and entry["bytes"] == len(body)
                     and 10 < len(body) <= fa.MAX_BYTES and str(len(body)) == str(original["Fld_Attachsize"])
                     and (not details["prior"] or info["bytes_declared"] == len(body))
                     and entry["sha256"] == fa.checksum(body)
                     and body.startswith(b"%PDF-") and b"%%EOF" in body[-4096:])
            return body, dict(execution=execution, batch_sha256=proof["sha256"], sha256=entry["sha256"],
                              retrieved_at=entry["retrieved"], source_status=details["receipt"]["status"],
                              source_page_sha256=row["page_hash"], receipt_sha256=details["sha"],
                              plan_sha256=details["plan_hash"], forecast_credit=False, publishable=False)
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError, BadZipFile) as exc:
            self.bad.add(key)
            raise fa.SupplementConflict("Supplemental original not independently verified") from exc

    def page(self, row, details):
        """The case plan lacks subject and length. Bind the actual original page, on demand."""
        day = details["day"]
        job = "ingest-eod" if details["version"] == "131" else "ingest-morning"
        location = (job, day)
        digest = row["page_hash"]
        if location not in self.locations:
            self.locations[location] = {}
            siblings = self.root
            for name in ("staging", job, day, "bse_data", "announcements"):
                [here] = [f for f in siblings if f["name"] == name]
                if name != "announcements":
                    siblings = self.owner.drive.list_folders(here["id"])
            self.locations[location] = _files(self.owner.drive.list_files(here["id"]))
        if digest not in self.pages:
            if len(self.pages) >= 32:
                self.pages.popitem(last=False)
            self.pages[digest] = None
            pattern = row["public"][:10] + r"_ann_(?:page|recheck)_\d+(?:_recheck)?[.]json"
            candidates = [f for n, f in self.locations[location].items()
                          if f.get("sha256Checksum") == digest and re.fullmatch(pattern, n)]
            _require(candidates)
            file = min(candidates, key=lambda f: f["name"])
            _require(_unchanged(file))
            payload = _object(_read(self.owner.drive, file, 2_000_000))
            _require(len(payload["Table"]) <= 100)
            self.pages[digest] = payload["Table"]
        self.pages.move_to_end(digest)
        [original] = [v for v in self.pages[digest] if v["NEWSID"].lower() == row["news"]]
        return original

    def extract(self, link, file, proof):
        """Read a complete bounded archive once, then return one named PDF only."""
        cache = self.owner.cache
        fid = file["id"]
        details, row = link["details"], link["row"]
        prior, receipt = details["prior"], details["receipt"]
        key, url = link["info"]["key"], row["url"]
        if fid not in cache:
            if len(cache) >= 2:
                cache.popitem(last=False)
            cache[fid] = None
            raw = _read(self.owner.drive, file, _LIMIT, proof)
            with ZipFile(BytesIO(raw)) as bundle:
                _safe(bundle, prior)
                if prior:
                    records = _doc(bundle, "items.json")
                    _require(all("Originals%03d.zip" % v["batch"] == file["name"] for v in records.values()))
                    _require(1 <= len(records) <= 18 and all(
                        v == receipt["attempted"][u] for u, v in records.items()))
                    names = [v["file"] for v in records.values() if v.get("file")]
                    _require(set(bundle.namelist()) == {"items.json", *names} and len(names) == len(set(names)))
                else:
                    index = _doc(bundle, "index.json")
                    _require(fa.checksum(bundle.read("index.json")) == receipt["evidence_index_sha256"]
                             and set(bundle.namelist()) == set(index) | {"index.json"})
                    for name, pinned in index.items():
                        member = bundle.read(name)
                        _require(len(member) == pinned["bytes"] and fa.checksum(member) == pinned["sha256"])
                    steps = _doc(bundle, "steps.json")
                    records = steps["results"]
                    planned = [r["attachment_url"] for r in receipt["items"]]
                    _require(not steps["stopped"] and set(records) == set(planned)
                             and [v["url"] for v in steps["trace"]] == planned
                             and all(v["status"] == 200 for v in steps["trace"]))
                    records = {v["url"]: dict(records[v["url"]], observed=v["at"]) for v in steps["trace"]}
            cache[fid] = (proof["sha256"], records, raw)
        cache.move_to_end(fid)
        batch_hash, records, raw = cache[fid]
        _require(batch_hash == proof["sha256"])
        record = records[url]
        if prior:
            [observation] = record["observed_http"]
            _require(len(observation) == 2 and record == link["result"] and record["key"] == key and not record.get("error")
                     and record["verified_http"] is record["match"] is True and observation[0] == 200
                     and record["file"] == key + ".pdf")
            record = dict(record, observed=observation[1])
        else:
            _require(record["file"] == row["attachment"])
        with ZipFile(BytesIO(raw)) as bundle:
            return record, bundle.read(record["file"])
