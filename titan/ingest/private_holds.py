"""A prior hold blocks further requests. Only pinned, revalidated bytes can be reused.

The private image input binds a separately checked full-document signature to an
immutable plan, terminal receipt, ZIP and PDF. It carries no text or decisions.
"""
from collections import Counter
from datetime import datetime
from io import BytesIO
import logging
from pathlib import Path
import re
from zipfile import BadZipFile, ZIP_STORED, ZipFile

from titan.ingest import filing_archive as fa
from titan.ingest.recovered_originals import _read, _stamp
from titan.pipeline.review_contract import parse

LOG = logging.getLogger(__name__)
_UI = "https://www.bseindia.com/corporates/ann.html"
_HEX = re.compile("[0-9a-f]{64}")
_INVALID = (ValueError, TypeError, KeyError, AttributeError, IndexError, BadZipFile)
_FLAGS = ("assessment_complete", "production", "publishable", "historical_substitution",
          "forecast_credit", "trade_clearance")


def check(value):
    if not value:
        raise ValueError("Private held evidence is not verified")


def pins():
    try:
        path = Path(__file__).with_name("private_evidence_hashes.json")
        if not path.is_file():
            return {}
        check(not path.is_symlink() and path.stat().st_size <= 65536)
        obj = parse(path.read_bytes())
        check(isinstance(obj, dict) and set(obj) == {"plan", "terminal", "originals"}
              and isinstance(obj["originals"], dict) and 0 < len(obj["originals"]) <= 128)
        hashes = [obj["plan"], obj["terminal"]]
        for key, values in obj["originals"].items():
            check(isinstance(values, dict) and set(values) == {"zip", "pdf"})
            hashes.extend([key, values["zip"], values["pdf"]])
        check(all(_HEX.fullmatch(x) for x in hashes) and len(set(hashes)) == len(hashes))
        return obj
    except (*_INVALID, OSError):
        LOG.warning("Private signature pins invalid. Retaining holds.")
        return {}


def _read_bound(client, file, limit, digest, proof=None):
    check(file["sha256Checksum"] == digest and (not proof or 0 < proof["bytes"] <= limit))
    body = _read(client, file, limit, proof)
    return body


def _terminal(plan, end, files, trusted, plan_size):
    rows = plan["items"]
    requests = end["attempted"]
    check(all(plan[k] == end[k] for k in ("start", "execution", "day", "request", "request_sha256"))
          and all(obj[k] is False for obj in (plan, end) for k in _FLAGS)
          and plan["attachments_requested"] is end["attachments_requested"] is plan["visible"] is True
          and plan["max_passes"] == 1 and plan["retries"] == end["skipped"] == 0
          and plan["request_sha256"] == fa.checksum(fa.pack(rows))
          and plan["skipped_existing"] == [] and end["status"] == "PARTIAL" and end["stop"] == []
          and _stamp(plan["start"]) <= _stamp(end["finished"]) <= _stamp(files["Receipt.json"]["createdTime"])
          and len(rows) == len(requests) == len({row["url"].casefold() for row in rows})
          == len({row["request_key"] for row in rows})
          and end["matching"] == sum(bool(s.get("file") and s["match"] and s["verified_http"])
                                     for s in requests.values()))
    proof = end["verified"]["Plan.json"]
    check(proof["id"] == files["Plan.json"]["id"] and proof["sha256"] == trusted["plan"]
          and proof["bytes"] == plan_size
          and _stamp(plan["start"]) <= _stamp(files["Plan.json"]["createdTime"])
          <= _stamp(proof["verified_at"]) <= _stamp(end["finished"]))
    for row in rows:
        st = requests[row["url"]]
        check(st["key"] == row["request_key"] == fa.request_key(row) and st["news"] == row["news"]
              and st["scrip"] == row["code"] and row["state"] == "Listed"
              and row["attachment"] and fa.attachment(row["url"]) == row["attachment"]
              and bool(st.get("file")) != bool(st.get("held")))


def validate(plan, end, row, file, trusted, data):
    key = fa.request_key(row)
    ref = trusted["originals"][key]
    st = end["attempted"][row["url"]]
    proof = end["verified"][file["name"]]
    [[status, seen]] = st["observed_http"]
    check(row["bytes_declared"] is None and st["held"] == "UnknownDeclaredSize"
          and st["match"] is False and st["verified_http"] is True and status == 200
          and "file" not in st and st["key"] == key and st["sha256"] == ref["pdf"]
          and file["name"] == "Held-" + key + ".zip" and fa.checksum(data) == ref["zip"]
          and _stamp(row["public"]) <= _stamp(row["collected"]) <= _stamp(plan["start"])
          <= _stamp(end["verified"]["Plan.json"]["verified_at"]) <= _stamp(st["start"])
          <= _stamp(seen) <= _stamp(st["retrieved"]) <= _stamp(file["createdTime"])
          <= _stamp(proof["verified_at"]) <= _stamp(end["finished"]))
    with ZipFile(BytesIO(data)) as z:
        check(sorted(z.namelist()) == ["original.pdf", "receipt.json"])
        for member in z.infolist():
            check(member.compress_type == ZIP_STORED and not member.flag_bits & 1
                  and member.filename == member.orig_filename and 0 < member.file_size <= fa.MAX_BYTES)
        check(z.getinfo("receipt.json").file_size <= 65536)
        check(parse(z.read("receipt.json")) == {k: v for k, v in st.items() if k != "held"})
        raw = z.read("original.pdf")
    check(len(raw) == st["bytes"] and raw.startswith(b"%PDF-") and b"%%EOF" in raw[-4096:]
          and fa.checksum(raw) == ref["pdf"])
    return raw, dict(execution=plan["execution"], retrieved_at=st["retrieved"], sha256=ref["pdf"],
                     plan_sha256=trusted["plan"], receipt_sha256=trusted["terminal"],
                     batch_sha256=ref["zip"], original_page_reference=row["page_hash"],
                     source_hold=st["held"], full_document_integrity_checked=True,
                     certificate_identity_verified=False, forecast_credit=False, publishable=False)


class Holds:
    def __init__(self, client, folders):
        self.client = client
        self.keys, self.names, self.ready = set(), set(), {}
        self.trusted = pins()
        self.keys.update(self.trusted.get("originals", {}))
        self.current = {}
        counts = Counter()
        for folder in folders:
            match = re.fullmatch(r"TITAN_R135_([0-9]{8})_PRIVATE_MISSING_ONLY_VERIFIED", folder["name"])
            if not match:
                continue
            listing = client.list_files(folder["id"])
            held = [m[1] for f in listing if (m := re.fullmatch(r"Held-([a-f0-9]{64})[.]zip", f["name"]))]
            if not held:
                continue
            counts.update(held)
            self.keys.update(held)
            try:
                self._load(listing, held, match[1])
            except _INVALID:
                LOG.warning("Retaining private document holds for %s", match[1])
        for key in list(self.ready):
            if counts[key] != 1:
                self.ready.pop(key)

    def _load(self, listing, held, day):
        [file] = [f for f in listing if f["name"] == "Plan.json"]
        data = _read(self.client, file, 8_000_000)
        plan = parse(data)
        check(plan["day"].replace("-", "") == day and plan["source"] == _UI
              and isinstance(plan["items"], list))
        for row in plan["items"]:
            if (row["request_key"] in held and row["request_key"] == fa.request_key(row)
                    and row["attachment"] and fa.attachment(row["url"]) == row["attachment"]):
                self.names.add(row["attachment"].casefold())
        if not self.trusted or fa.checksum(data) != self.trusted["plan"]:
            return
        files = {x["name"]: x for x in listing}
        check(len(files) == len(listing) == len({f["id"] for f in listing}))
        end = parse(_read_bound(self.client, files["Receipt.json"], 8_000_000, self.trusted["terminal"]))
        _terminal(plan, end, files, self.trusted, len(data))
        for row in plan["items"]:
            key = row["request_key"]
            if key in held and key in self.trusted["originals"]:
                self.ready[key] = plan, end, row, files["Held-" + key + ".zip"]

    def blocks(self, item):
        return fa.request_key(item) in self.keys or item["attachment"].casefold() in self.names

    def observe(self, folder, items, day):
        """Require a current, hash-bound listing. Old queue entries cannot activate a pin."""
        self.current.clear()
        wanted = {item["news"]: item for item in items if fa.request_key(item) in self.ready}
        if not wanted:
            return
        try:
            m = parse((folder / "manifest.json").read_bytes())
            check(m["dataset"] == "announcements" and m["status"] == "VALIDATED_DATED_RECORDS"
                  and m["source_url"] == _UI and m["requested_report_date"] == day
                  and m["page_http_status"] == 200 and m["access_errors"] == [])
            invalid = set()
            for daily in m["daily_reconciliation"]:
                check(daily["status"] == "VALIDATED_DATED_RECORDS")
                for req in daily["requests"]:
                    name = req["file"]
                    check(req["http_status"] == 200 and re.fullmatch(
                        re.escape(daily["date"]) + r"_ann_(?:page|recheck)_\d+(?:_recheck)?[.]json", name))
                    data = (folder / name).read_bytes()
                    check(len(data) == req["bytes"] and fa.checksum(data) == req["sha256"])
                    for row in parse(data)["Table"]:
                        news = str(row.get("NEWSID") or "").strip().lower()
                        if news not in wanted:
                            continue
                        item = wanted[news]
                        key = fa.request_key(item)
                        if (row.get("Fld_Attachsize", False) is not None
                                or str(row.get("SCRIP_CD")) != item["code"]
                                or row.get("NEWSSUB") != item["subject"]
                                or row.get("ATTACHMENTNAME") != item["attachment"]
                                or fa._announcement_public_time(row) != _stamp(item["public"])):
                            invalid.add(key)
                            continue
                        if req["sha256"] != item["page_hash"] or req["retrieved_at"] != item["collected"]:
                            continue
                        dom = folder / (name[:-5] + "_after_dom.json")
                        body = dom.read_bytes()
                        if (req.get("after_dom") != dict(file=dom.name, bytes=len(body), sha256=fa.checksum(body))
                                or item["url"] not in {a.get("url") for a in parse(body)["links"]}):
                            invalid.add(key)
                            continue
                        self.current[key] = dict(item)
            for key in invalid:
                self.current.pop(key, None)
        except (*_INVALID, OSError):
            self.current.clear()
            LOG.warning("Cannot bind held originals to this live capture")

    def permits(self, item):
        return self.current.get(fa.request_key(item)) == item

    def read(self, item):
        key = fa.request_key(item)
        try:
            check(self.permits(item))
            plan, end, row, file = self.ready[key]
            check(all(row[k] == item[k] for k in ("news", "code", "attachment", "url", "public",
                                                    "subject", "state", "tier", "question"))
                  and _stamp(end["finished"]) <= _stamp(item["collected"]) <= datetime.now(fa.IST))
            data = _read_bound(self.client, file, fa.MAX_BYTES + 131072,
                               self.trusted["originals"][key]["zip"], end["verified"][file["name"]])
            return validate(plan, end, row, file, self.trusted, data)
        except _INVALID as error:
            raise fa.RelistingConflict("Private original stays on hold") from error
