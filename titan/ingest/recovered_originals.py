"""Use exact read-back originals as input to the normal PDF validator.

A recovery never supplies a decision, text review, trading permission, or
publication receipt. Only the normal archive writer can commit the new object.
"""
from collections import OrderedDict
from datetime import datetime
from hashlib import md5
from io import BytesIO
import json
import re
from zipfile import ZipFile, ZIP_STORED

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
        for directory in folders:
            match = re.fullmatch(r"TITAN_R122_([0-9]{8})_ISOLATED_EVIDENCE", directory["name"])
            if match:
                self._load(directory["id"], match[1])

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
        if key not in self.by_key:
            return None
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
