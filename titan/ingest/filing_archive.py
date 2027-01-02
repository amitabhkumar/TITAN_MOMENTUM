"""Pre-publication filing archive. No calls to ranking, access or decision writers."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timedelta
from hashlib import md5, sha256
from io import BytesIO
import json
import logging
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.parse import urlsplit
from zipfile import ZipFile, ZIP_STORED

from titan.common.calendar_gate import IST
from titan.pipeline.bse_triage import classify_bse_notice
from titan.pipeline.staged_loader import _announcement_public_time

LOG = logging.getLogger(__name__)
JOBS = {"run-morning": "ingest-morning", "run-evening": "ingest-eod"}
FILE = re.compile(r"[A-Za-z0-9_-]{1,160}\.pdf", re.I)
MAX_BYTES = 32 * 1024 * 1024
DEFER_TEXT_BYTES = 2 * 1024 * 1024
VERSION = "TITAN_FILING_ARCHIVE_1"


def checksum(data):
    return sha256(data).hexdigest()


def description(data, name):
    # Google Drive exposes md5Checksum for stored binary objects. SHA-256 binds the readback.
    return VERSION + ":" + name + ":" + checksum(data) + ":" + md5(data, usedforsecurity=False).hexdigest()


def pack(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":")).encode()


def stamp():
    return datetime.now(IST).isoformat()


def attachment(url):
    parts = urlsplit(url)
    if parts.scheme != "https" or parts.netloc != "www.bseindia.com" or parts.query or parts.fragment:
        return ""
    match = re.fullmatch(r"/xml-data/corpfiling/(?:AttachLive|AttachHis)/([^/]+)", parts.path)
    if not match or not FILE.fullmatch(match[1]) or url != "https://www.bseindia.com" + parts.path:
        return ""
    return match[1]


def request_key(item):
    return checksum(pack([item["news"], item["code"], item["attachment"]]))


def merge_rows(rows):
    """Repeated copies of an ID are eligible only when identity and attachment agree."""
    grouped = defaultdict(list)
    for item in rows:
        grouped[item["news"]].append(item)
    merged = []
    for copies in grouped.values():
        item = dict(copies[-1])
        if len({request_key(t) for t in copies}) != 1 or any(t["state"] == "Conflict" for t in copies):
            item.update(state="Conflict", url="")
        elif any(t["state"] == "Listed" for t in copies):
            item = next(t for t in reversed(copies) if t["state"] == "Listed")
        merged.append(item)
    return sorted(merged, key=lambda t: (t["tier"], t["public"], t["news"]))


def read_capture(folder, day, start, *, require_dom_receipts=False):
    """Use only hash-checked official response rows and links in saved page snapshots."""
    manifest = json.loads((folder / "manifest.json").read_bytes())
    if manifest["dataset"] != "announcements" or manifest["requested_report_date"] != day:
        raise ValueError("Unexpected capture")
    started = datetime.fromisoformat(manifest["started_at"])
    if started < start or started.astimezone(IST).date().isoformat() != day:
        raise ValueError("Stale capture")
    if (manifest.get("access_errors") or manifest.get("status") == "ACCESS_BLOCKED"
            or re.search(r"HTTP (?:401|403|429)\b", str(manifest.get("error", "")))):
        raise PermissionError("Collection denied")
    rows, links, issues = [], defaultdict(set), Counter()
    for receipt in manifest.get("daily_reconciliation", []):
        observed_day = receipt["date"]
        if datetime.fromisoformat(observed_day).date().isoformat() != observed_day:
            raise ValueError("Invalid receipt date")
        if observed_day > day:
            raise ValueError("Unexpected future date")
        if receipt.get("status") != "VALIDATED_DATED_RECORDS":
            issues["incomplete_day"] += 1
        for request in receipt.get("requests", []):
            if request["http_status"] in (401, 403, 429):
                raise PermissionError("Collection denied")
            file = request["file"]
            if request["http_status"] != 200 or not re.fullmatch(
                re.escape(observed_day) + r"_ann_(?:page|recheck)_\d+(?:_recheck)?\.json", file
            ):
                issues["unverified_page"] += 1
                continue
            data = (folder / file).read_bytes()
            if checksum(data) != request["sha256"]:
                raise ValueError("Invalid page receipt")
            when = datetime.fromisoformat(request["retrieved_at"])
            if when < started or when.astimezone(IST).date().isoformat() != day:
                raise ValueError("Mismatched page time")
            snapshot = folder / (file[:-5] + "_after_dom.json")
            if snapshot.is_file():
                body = snapshot.read_bytes()
                if require_dom_receipts or "after_dom" in request:
                    if request.get("after_dom") != dict(file=snapshot.name, bytes=len(body), sha256=checksum(body)):
                        raise ValueError("Unverified filing links")
                for a in json.loads(body).get("links", []):
                    url = a.get("url") or ""
                    filename = attachment(url)
                    if filename:
                        links[filename].add(url)
            else:
                issues["no_dom"] += 1
            for r in json.loads(data)["Table"]:
                published = _announcement_public_time(r)
                code = str(r.get("SCRIP_CD") or "").strip()
                news = str(r.get("NEWSID") or "").strip().lower()
                if (not published or published.astimezone(IST).date().isoformat() != observed_day
                        or published > when or not re.fullmatch(r"[a-z0-9_-]{1,100}", news)
                        or not re.fullmatch(r"[0-9]{6}", code)):
                    issues["invalid_identity_or_time"] += 1
                    continue
                routine, question, _, priority = classify_bse_notice(r)
                filename = str(r.get("ATTACHMENTNAME") or "").strip()
                rows.append(dict(news=news, code=code, attachment=filename,
                                 public=published.astimezone(IST).isoformat(),
                                 collected=when.isoformat(), page_hash=request["sha256"],
                                 tier=2 if routine else (0 if priority else 1),
                                 subject=str(r.get("NEWSSUB") or "")[:500],
                                 question=question, state="Missing link", url=""))
    for item in rows:
        candidates = links.get(item["attachment"], set())
        if not item["attachment"]:
            item["state"] = "No attachment shown"
        elif len(candidates) == 1:
            item.update(state="Listed", url=next(iter(candidates)))
        elif len(candidates) > 1:
            item["state"] = "Ambiguous link"
    if not manifest.get("daily_reconciliation"):
        issues["no_pages"] += 1
    if manifest.get("status") != "VALIDATED_DATED_RECORDS":
        issues["unverified_capture"] += 1
    return merge_rows(rows), dict(issues)


def sample(reader, document=None):
    from titan.ingest.pdf_guard import page_text
    excerpts, sparse = [], []
    for number, page in enumerate(reader.pages):
        if number >= 25:
            break
        try:
            text = page_text(page, document, number + 1)
        except Exception:
            text = ""
        if len("".join(text.split())) < 80:
            sparse.append(number + 1)
        excerpts.append(text[:12000])
    return excerpts, sparse


def body_review(item, excerpts, count, sparse):
    """A bounded review of complete text only. Independent of source admission and decisions."""
    result = dict(status="Pending", forecast_credit=False, trade_clearance=False)
    if not count or len(excerpts) != count or sparse or any(len(p) >= 12000 for p in excerpts):
        return result
    try:
        from titan.pipeline.filing_review import assess
        header = dict(item, isin="", summary="")
        if (not header.get("subject") or not header.get("public") or len(header["subject"]) >= 500
                or not re.fullmatch(r"[0-9]{6}", header["code"])):
            return result
        review = assess(header, dict(count=count, complete=True,
                        pages=[" ".join(p.split()) for p in excerpts]), item["public"])
        if review.get("status") == "Routine":
            result.update(review)
        elif review.get("status") == "Assessed":
            result.update(reason="Link market response before completing issuer assessment", finding=review)
    except (KeyError, ValueError, TypeError, AttributeError, IndexError, ArithmeticError):
        result.update(reason="Unverified body context")
    return result


def retained_batch_keys(client):
    """Locate previous collections for duplicate prevention only. No answers are imported."""
    keys = set()
    for folder in client.list_folders(client.root_folder_id):
        hit = re.fullmatch(r"isolated_R84_([a-f0-9]{7})_([0-9]{8})", folder["name"])
        if not hit:
            continue
        objects = client.list_files(folder["id"])
        lookup = {item["name"]: item for item in objects}
        if len(lookup) != len(objects):
            raise ValueError("Ambiguous private batch")
        if "Collection.json" not in lookup:
            if any(re.fullmatch(r"PDF[0-9]+[.]zip", v) for v in lookup):
                raise ValueError("Collection not finalized")
            continue
        info = lookup["Collection.json"]
        raw = client.download_bytes(info["id"])
        if (len(raw) > 4000000 or not info.get("createdTime")
                or info["createdTime"] != info.get("modifiedTime")
                or checksum(raw) != info.get("sha256Checksum")
                or md5(raw, usedforsecurity=False).hexdigest() != info["md5Checksum"]):
            raise ValueError("Changed collection manifest")
        report = json.loads(raw)
        if (not re.fullmatch(hit[1]+r"[a-f0-9]{33}",report["release"])
                or datetime.fromisoformat(report["started"]).strftime("%Y%m%d") != hit[2]):
            raise ValueError("Mismatched collection")
        seen = []
        for index, batch in enumerate(report["packs"], 1):
            for label, expected in (("pdf",f"PDF{index:03d}.zip"),("text",f"Text{index:03d}.json.gz")):
                entry = batch[label]
                if (entry["name"] != expected or not lookup[expected].get("createdTime")
                        or lookup[expected]["createdTime"] != lookup[expected].get("modifiedTime")
                        or lookup[expected].get("sha256Checksum") != entry["sha256"]
                        or not re.fullmatch("[0-9a-f]{64}", entry["sha256"])
                        or not re.fullmatch("[0-9a-f]{32}", lookup[expected].get("md5Checksum",""))):
                    raise ValueError("Altered batch reference")
            seen.extend(batch["keys"])
        if (len(set(seen))!=len(seen) or seen+report["bad"] != report["attempted"]
                or not all(re.fullmatch("[a-f0-9]{64}", key) for key in seen)):
            raise ValueError("Invalid batch keys")
        keys.update(seen)
    return keys


def evidence(item, raw, *, deferred=False):
    """Archive the unaltered PDF, the extraction and a trace. Never emit reviewer approval."""
    from pypdf import PdfReader
    if (not isinstance(raw, bytes) or not 10 < len(raw) <= MAX_BYTES
            or not raw.startswith(b"%PDF-") or b"%%EOF" not in raw[-4096:]):
        raise ValueError("Malformed or oversized attachment")
    reader = PdfReader(BytesIO(raw), strict=False)
    if reader.is_encrypted or not len(reader.pages):
        raise ValueError("Unreadable PDF")
    excerpts, sparse = ([], []) if deferred else sample(reader, checksum(raw))
    review = dict(schema=VERSION, row=item, sha256=checksum(raw), bytes=len(raw),
                  saved_for_review_at=stamp(), pages=len(reader.pages), sparse_pages=sparse,
                  text_deferred=deferred, text_sample_only=True, assessed=False, forecast_credit=False)
    review["supplemental_review"] = body_review(item, excerpts, len(reader.pages), sparse)
    buf = BytesIO()
    with ZipFile(buf, "w", ZIP_STORED) as bundle:
        bundle.writestr("original.pdf", raw)
        bundle.writestr("receipt.json", pack(review))
        bundle.writestr("page_text.json", pack(excerpts))
    return buf.getvalue()


def _private_hold(store, item):
    # Only an index explicitly attached by the storage reader is evidence.
    # An optional attribute supplied dynamically by a proxy is not a receipt.
    index = getattr(store, "__dict__", {}).get("private_holds")
    return index is not None and index.blocks(item)


def read_isolated_sources(client, *, recover_into=None):
    """Discover only a completed attachment subtask. Other verification stages are independent.
    No partial forecast, access status, old plan or answer can flow into the live queue.
    """
    sources = {}
    folders = client.list_folders(client.root_folder_id)
    if recover_into is not None:
        from titan.ingest.recovered_originals import Originals
        recover_into.recovered = Originals(client, folders=folders)
        from titan.ingest.private_holds import Holds
        recover_into.private_holds = Holds(client, folders)
    for folder in folders:
        match = re.fullmatch(r"isolated_R75_([a-f0-9]{7})_([0-9]{8})", folder["name"])
        if not match:
            continue
        key = folder["id"]
        [result] = [v for v in client.list_files(key) if v["name"] == "Validation.json"]
        report = json.loads(client.download_bytes(result["id"]))
        if (report.get("isolated") is not True or report["verdict"][0] is not True
                or not report["release"].startswith(match.group(1))
                or report["session"].replace("-", "") != match.group(2)):
            continue
        stage = report["attachments"]
        if stage["remaining"] or stage["stopped"] or stage["forecast_credit"] is not False:
            continue
        for part in ("filing_evidence", "bse_v1"):
            [child] = [v for v in client.list_folders(key) if v["name"] == part]
            key = child["id"]
        entries = [v for v in client.list_files(key)
                   if re.fullmatch(r"[0-9a-f]{64}(?:\.source)?\.zip", v["name"])]
        if len(entries) != stage["counts"]["saved"]:
            raise ValueError("Incomplete isolated archive")
        for entry in entries:
            token = entry["name"].split(".")[0]
            if token in sources:
                raise ValueError("Ambiguous isolated evidence")
            sources[token] = entry
    return sources


class RelistingConflict(ValueError):
    """Keep a changed filing pending. Integrity errors still stop processing."""


class SupplementConflict(RelistingConflict):
    """A private recovery cannot independently substantiate this particular notice."""


def _same_capture_or_relisted(old, item):
    # A page is a batch, not the identifier of a document. Preserve both page receipts.
    if old["page_hash"] == item["page_hash"]:
        return True
    required = ("news", "code", "attachment", "url", "public", "subject", "tier", "question", "state")
    if (any(k not in old or k not in item or old[k] != item[k] for k in required)
            or not item["subject"].strip() or len(item["subject"]) >= 500
            or item["state"] != "Listed" or attachment(item["url"]) != item["attachment"]
            or any(not re.fullmatch("[0-9a-f]{64}", x["page_hash"]) for x in (old, item))):
        return False
    stamps = [datetime.fromisoformat(v) for v in (old["public"], old["collected"], item["collected"])]
    return all(t.utcoffset() is not None for t in stamps) and stamps[0] <= stamps[1] <= stamps[2]


def verified_prior(client, source, item):
    """An independent readback is required before skipping a previously collected filing."""
    key = request_key(item)
    name = source["name"]
    if name not in (key + ".zip", key + ".source.zip"):
        raise ValueError("Archive key mismatch")
    blob = client.download_bytes(source["id"])
    if source.get("description") != description(blob, name):
        raise ValueError("Previous filing hash mismatch")
    with ZipFile(BytesIO(blob)) as z:
        proof = json.loads(z.read("receipt.json"))
        original = z.read("original.pdf")
        if (proof["schema"] != VERSION or request_key(proof["row"]) != key
                or proof["forecast_credit"] is not False or proof["assessed"] is not False
                or len(original) != proof["bytes"] or not original.startswith(b"%PDF-")
                or not 0 < len(original) <= MAX_BYTES or checksum(original) != proof["sha256"]):
            raise ValueError("Previous filing differs from the pending request")
        if proof["row"]["url"] != item["url"] or not _same_capture_or_relisted(proof["row"], item):
            raise RelistingConflict("Filing changed since the verified receipt")
    return True


class Archive:
    """Private append-only objects. Drive checksums detect incomplete or conflicting saves."""
    def __init__(self, drive):
        self.drive = drive
        self.folder = drive.ensure_path(["filing_evidence", "bse_v1"])
        self.files = {}
        self.sources, self.proofs = {}, {}
        self.totals = Counter()
        for row in drive.list_files(self.folder):
            name = row["name"]
            if name in self.files:
                raise ValueError("Ambiguous archived object")
            self.files[name] = row

    def read(self, name):
        start = time.monotonic()
        data = self.drive.download_bytes(self.files[name]["id"])
        self.totals["readback_s"] += time.monotonic() - start
        return self.accept(name, data)

    def accept(self, name, data):
        if self.files[name].get("description") != description(data, name):
            raise ValueError("Archive hash mismatch")
        if hasattr(self, "proofs") and name.endswith((".zip", ".text.json")):
            from titan.ingest.research_receipt import capture
            try:
                capture(self, name, data)
            except (ValueError, KeyError, TypeError, AttributeError, IndexError):
                LOG.warning("TITAN_RESEARCH_RECEIPT held invalid source")
                self.invalid_reviews = True
        return data

    def put(self, name, data, *, stages=None):
        # Per-document progress survives exceptions, including failure of
        # the independent byte read after an acknowledged write.
        if stages is None:
            stages = {}
        stages["storage"] = "FAILED"
        if name in self.files:
            raise ValueError("Overwrite forbidden")
        metadata = description(data, name)
        start = time.monotonic()
        try:
            fid, _ = self.drive.create_bytes(self.folder, name, data,
                                            mimetype=("application/zip" if name.endswith(".zip") else
                                                      "application/octet-stream" if name.endswith(".bin")
                                                      else "application/json"),
                                            description=metadata)
        except (TimeoutError, ConnectionError):
            # Never create again. A completed write may have lost its response.
            stages["storage"] = "UNKNOWN"
            LOG.warning("TITAN_FILING_SAVE_UNCERTAIN planned_id=%s", name)
            verify = getattr(type(self.drive), "committed_archive_id", None)
            fid = verify(self.drive, self.folder, name, data, metadata) if verify else None
            if not fid:
                raise
            LOG.info("TITAN_FILING_SAVE_LOCATED planned_id=%s", name)
        if not fid:
            stages["storage"] = "UNKNOWN"
            raise ValueError("Missing archive id")
        stages["storage"] = "OK"
        self.totals["upload_s"] += time.monotonic() - start
        self.files[name] = {"id": fid, "description": metadata}
        stages["readback"] = "FAILED"
        if self.read(name) != data:
            raise ValueError("Readback mismatch")
        stages["readback"] = "OK"

    def previous(self):
        # Snapshots are saved before requests. An interrupted write cannot silently clear the queue.
        plans = sorted(k for k in self.files if re.fullmatch("plan-[0-9]{20}\\.json", k))
        if not plans:
            return [], None
        state = json.loads(self.read(plans[-1]))
        if state["schema"] != VERSION:
            raise ValueError("Unknown plan version")
        self.case_sources = state.get("case_sources", [])
        self.shared_sources = state.get("shared_sources", {})
        for url, name in self.shared_sources.items():
            if (not attachment(url) or name not in self.files or
                    not re.fullmatch(r"[a-f0-9]{64}(?:[.]source)?[.]zip", name)):
                raise ValueError("Invalid shared filing reference")
        return state["pending"], state["since"]

    def recorded(self, item):
        key = request_key(item)
        name = key + ".zip"
        if key + ".source.zip" in self.files:
            if name in self.files:
                raise ValueError("Ambiguous source receipts")
            name = key + ".source.zip"
        if name not in self.files:
            prior = getattr(self, "isolated", {}).get(key)
            return verified_prior(self.drive, prior, item) if prior else False
        info = self.files[name]
        tag = str(info.get("description") or "").split(":")
        if (len(tag) == 4 and tag[:2] == [VERSION, name] and re.fullmatch("[a-f0-9]{64}", tag[2])
                and info.get("md5Checksum") and info["md5Checksum"] == tag[3]
                and (info.get("sha256Checksum") == tag[2] or
                     (not info.get("sha256Checksum") and info.get("version") == "1"))):
            return True
        data = self.read(name)
        with ZipFile(BytesIO(data)) as bundle:
            proof = json.loads(bundle.read("receipt.json"))
            if (proof["schema"] != VERSION or request_key(proof["row"]) != request_key(item)
                    or proof["sha256"] != checksum(bundle.read("original.pdf"))):
                raise ValueError("Archived evidence inconsistent")
        return True


def finish_text(archive, deadline, stopped, *, only=None):
    """Extract from durable originals only after collection. Source receipts never change."""
    from pypdf import PdfReader
    queue = sorted(name.removesuffix(".source.zip") for name in archive.files
                   if re.fullmatch(r"[a-f0-9]{64}\.source\.zip", name)
                   and name.removesuffix(".source.zip") + ".text.json" not in archive.files)
    done = 0
    for key in queue:
        if stopped or time.monotonic() + 45 >= deadline:
            break
        if only is not None and key not in only:
            continue
        with ZipFile(BytesIO(archive.read(key + ".source.zip"))) as bundle:
            proof = json.loads(bundle.read("receipt.json"))
            raw = bundle.read("original.pdf")
        if (not proof["text_deferred"] or proof["schema"] != VERSION
                or request_key(proof["row"]) != key or proof["sha256"] != checksum(raw)):
            raise ValueError("Inconsistent deferred text source")
        reader = PdfReader(BytesIO(raw), strict=False)
        if len(reader.pages) != proof["pages"]:
            raise ValueError("Page count changed")
        excerpts, sparse = sample(reader, proof["sha256"])
        archive.put(key + ".text.json", pack(dict(
            schema=VERSION, key=key, sha256=proof["sha256"], pages=proof["pages"],
            page_text=excerpts, sparse_pages=sparse, text_sample_only=True,
            supplemental_review=body_review(proof["row"], excerpts, proof["pages"], sparse),
            assessed=False, forecast_credit=False, extracted_at=stamp())))
        done += 1
    return dict(saved=done, remaining=len(queue)-done)


def attention(directory, day):
    """Match the current private watch to the current digest. Never use a company-name match."""
    path = Path(directory).parents[4] / "processed" / "sop_v3_latest_session_digest.json"
    if not path.is_file():
        return {}
    from titan.pipeline.handoff import read_pair
    mode = {"ingest-eod":"EVENING_DISCOVERY","ingest-morning":"MORNING_SCAN"}.get(
        Path(directory).parents[2].name)
    payload = read_pair(path.parent, session=day, mode=mode, as_of=datetime.now(IST))
    history = payload.get("research_follow_up", {}).get("review", {}).get("history", {})
    if (payload.get("run_metadata", {}).get("session_date") != day
            or history.get("status") != "LOADED"):
        return {}
    watch = {q["isin"] for q in history["items"]}
    seen = defaultdict(set)
    for row in payload["incoming_evidence"]["bse_announcements"]["rows"]:
        if row.get("symbol_match") == "ISIN" and row.get("isin") in watch:
            key = str(row.get("scrip_code", ""))
            if re.fullmatch(r"[0-9]{6}", key):
                seen[key].add(row["isin"])
    from titan.pipeline.evidence_intake import Watch
    verified = payload["incoming_evidence"]["bse_announcements"].get("acquisition") or {}
    if verified.get("status") != "VERIFIED_EXPORT":
        return Watch({}, history)
    return Watch({k: next(iter(v)) for k, v in seen.items() if len(v) == 1}, history)


def _watch_class(item, watch):
    if not watch or item["code"] not in watch:
        return 2
    relevant = re.search(r"29\s*\(2\)|sast|acquisition|disposal|settlement|clarif|"
                         r"corrigendum|transcript|revis|insider trading", item.get("subject", ""), re.I)
    return 0 if relevant else 1


def prioritized(items, watch):
    """Only change retrieval order, retaining all pending tasks and their original tiers."""
    return sorted(items, key=lambda item: _watch_class(item, watch))


def _group_stored(items, watch, originals, reused):
    """Keep every live request in its slot. Group stored originals inside equal priorities.

    The index only supplies a locality hint. The regular reader still authenticates
    each archive, source page and original before use. Never move a shared URL,
    unresolved entry, conflicting key or discovery awaiting a later lookup.
    """
    index = getattr(originals, "by_key", None)
    supplement = getattr(originals, "supplement", None)
    if not isinstance(index, dict) or supplement is None:
        return items
    count = Counter(item["url"] for item in items)
    groups = defaultdict(list)
    for position, item in enumerate(items):
        key = request_key(item)
        entry = index.get(key)
        if (not isinstance(entry, tuple) or len(entry) != 4 or key in supplement.bad
                or key in supplement.legacy or item["url"] in reused or count[item["url"]] != 1):
            continue
        link, file, proof, _ = entry
        if (not link["details"]["prior"] or link["row"]["url"] != item["url"]
                or file["id"] != proof["id"] or supplement.urls.get(item["url"]) != key):
            continue
        group = (_watch_class(item, watch), item["tier"])
        groups[group].append((position, file["id"]))
    ordered = list(items)
    for slots in groups.values():
        # First pack encountered wins. Preserve original order within that pack.
        sequence = {}
        for _, fid in slots:
            sequence.setdefault(fid, len(sequence))
        grouped = sorted(slots, key=lambda slot: sequence[slot[1]])
        for (dst, _), (src, _) in zip(slots, grouped):
            ordered[dst] = items[src]
    return ordered


def _reserve(worst, real):
    # Keep the final plan, status and research readback inside the existing budget.
    # In-memory tests and alternate stores have no measured Drive latency.
    return max(30, min(120, 20 + 2 * worst)) if real else 30


def _transport_complete(status):
    """Permission to finish the transport job only. This never clears an assessment."""
    retained = status["counts"].get("retained_for_review", 0)
    values = (retained, status["pending_downloads"], status["remaining"],
              status["held_or_retained"], status["deferred_text"].get("remaining"))
    if any(type(v) is not int or v < 0 for v in values):
        return False
    return (status["prior_issues"] == {} and status["stopped"] is None
            and status["pending_downloads"] == 0
            and status["deferred_text"].get("remaining") == 0
            and status["remaining"] == status["held_or_retained"] == retained
            and status["pending_review"] is True and status["assessment_complete"] is False
            and status["forecast_credit"] is False)


def new_stages():
    """One observed filing attempt. No inferred HTTP or document-review credit."""
    return dict(listing="NOT_RUN", request="NOT_RUN", response="NOT_RUN", download="NOT_RUN",
                validation="NOT_RUN", storage="NOT_RUN", readback="NOT_RUN",
                listing_http=None, attachment_http=None)


def _note(outcomes, item, result, reason, **extra):
    """Track collector actions independently of document review or a network response."""
    key = request_key(item)
    receipt = outcomes.setdefault(key, dict(news=item["news"], key=key, attempted=False))
    if "stages" not in receipt:
        receipt["stages"] = new_stages()
    if result == "REUSED":
        receipt["stages"]["download"] = "REUSED"
    receipt.update(result=result, reason=reason, **extra)


def process(items, issues, day, archive, collect, deadline, *, watch=None, withheld=None, outcomes=None):
    from titan.ingest.held_filings import held, preserve, use_verified
    from titan.ingest.filing_browser import collect_once
    audited = outcomes is not None
    outcomes = {} if outcomes is None else outcomes
    old, since = archive.previous()
    # New installations start with the first live day. Do not backfill historical filings.
    since = since or day
    if since > day:
        raise ValueError("Historical job cannot consume future receipts")
    counts = Counter()
    eligible, holds = [], []
    reusable_urls = dict(getattr(archive, "shared_sources", {}))
    for item in merge_rows(old + items):
        _note(outcomes, item, "PENDING", "Awaiting collector")
        if item["public"][:10] < since:
            counts["before_activation"] += 1
            _note(outcomes, item, "PENDING", "Outside the active capture window")
        elif item["state"] != "Listed":
            counts[item["state"]] += 1
            if item["state"] == "No attachment shown":
                _note(outcomes, item, "NO_ATTACHMENT", item["state"])
            else:
                _note(outcomes, item, "PENDING", item["state"])
                holds.append(item)
        elif not item["attachment"] or attachment(item["url"]) != item["attachment"]:
            _note(outcomes, item, "QUARANTINED", "Archive URL conflict")
            outcomes[request_key(item)]["stages"]["validation"] = "FAILED"
            raise ValueError("Archive URL conflict")
        elif held(archive.files, request_key(item)):
            if use_verified(archive, item):
                counts["reused"] += 1
                _note(outcomes, item, "REUSED", "Verified held document resolution")
                reusable_urls[item["url"]] = request_key(item) + ".zip"
            else:
                counts["document_held"] += 1
                _note(outcomes, item, "QUARANTINED", "Document under hold")
                holds.append(item)
        elif request_key(item) in getattr(archive, "batch_keys", set()):
            # A retained key prevents a repeat fetch. A new assessment still needs the verified body.
            counts["retained_for_review"] += 1
            _note(outcomes, item, "PENDING", "Retained batch, original verification required")
            holds.append(item)
        else:
            try:
                known = archive.recorded(item)
            except RelistingConflict:
                outcomes[request_key(item)]["stages"]["validation"] = "FAILED"
                counts["receipt_conflict"] += 1
                _note(outcomes, item, "QUARANTINED", "Prior receipt conflicts with relisting")
                holds.append(item)
                continue
            if known:
                counts["reused"] += 1
                _note(outcomes, item, "REUSED", "Archive indexed, body review separate")
                for suffix in (".zip", ".source.zip"):
                    name = request_key(item) + suffix
                    if name in archive.files:
                        reusable_urls[item["url"]] = name
            elif _private_hold(archive, item) and (
                    not archive.private_holds.permits(item) or item not in items
                    or request_key(item) in getattr(getattr(archive, "recovered", None), "by_key", {})):
                counts["private_held"] += 1
                _note(outcomes, item, "QUARANTINED", "Unresolved private hold")
                holds.append(item)
            else:
                eligible.append(item)
    # An unresolved alias of a previously rejected link must not request the URL again.
    blocked = {item["url"] for item in holds
               if item["state"] == "Listed" and held(archive.files, request_key(item))}
    if blocked:
        aliases = [item for item in eligible if item["url"] in blocked]
        if aliases:
            counts["held_alias"] += len(aliases)
            for item in aliases:
                _note(outcomes, item, "QUARANTINED", "Alias of held attachment")
            holds.extend(aliases)
            eligible = [item for item in eligible if item["url"] not in blocked]
    if withheld:
        # Retain older pending rows. This restricted worker cannot retry, resolve or
        # newly request an earlier plan's URL, even if the notice was relisted.
        # A dated overlap can include unrecorded older links. Never fetch these
        # (or an alias of them) during an evidence-only hold.
        protected = old + [r for r in items if r["public"][:10] != day]
        prior_keys = {request_key(r) for r in protected}
        prior_urls = {r["url"] for r in protected if r.get("url")}
        deferred = [r for r in eligible if request_key(r) in prior_keys or r["url"] in prior_urls]
        counts["withheld_prior"] = len(deferred)
        for item in deferred:
            _note(outcomes, item, "PENDING", "Prior plan, earlier day or protected alias")
        holds.extend(deferred)
        eligible = [r for r in eligible if request_key(r) not in prior_keys and r["url"] not in prior_urls]
    if withheld:
        # Acquisition order, never placement. Current material leads precede
        # routine rows. Preserve every deferred key in the immutable plan.
        eligible.sort(key=lambda r: (r["tier"], _watch_class(r, watch),
                                     -datetime.fromisoformat(r["public"]).timestamp(), r["news"]))
    elif watch:
        eligible = prioritized(eligible, watch)
    key = datetime.now(IST).strftime("%Y%m%d%H%M%S%f")
    from titan.pipeline.evidence_intake import watch_rows
    carry = watch_rows(getattr(archive, "case_sources", []), items, watch if watch is not None else {},
                       not issues)
    archive.put("plan-" + key + ".json", pack(dict(
        case_sources=carry,
        shared_sources={r["url"]: reusable_urls[r["url"]] for r in eligible + holds if r["url"] in reusable_urls},
        schema=VERSION, day=day, since=since, issues=issues, captured=items, pending=eligible + holds,
        counts=dict(counts), as_of=stamp(), research_complete=False,
        **({"withheld_sha256": withheld} if withheld else {}))))
    # Block browser fallback even when a differently keyed alias would be
    # processed before the recovered record. Independent local checks still run.
    originals = getattr(archive, "recovered", None)
    prior = getattr(originals, "by_key", {})
    no_fetch = {r["attachment"].casefold() for r in holds if r.get("attachment")}
    no_fetch.update(r["attachment"].casefold() for r in eligible if request_key(r) in prior)
    for k in getattr(getattr(originals, "supplement", None), "legacy", ()):
        entry = prior.get(k)
        if entry and entry[0]["row"].get("attachment"):
            no_fetch.add(entry[0]["row"]["attachment"].casefold())
    visited = dict(reusable_urls)
    failure = None
    initial_holds = counts["document_held"]
    timers = Counter()
    outstanding = {request_key(r):r["news"] for r in eligible}
    worst = 0
    for item in _group_stored(eligible, watch, getattr(archive, "recovered", None), reusable_urls):
        tick = time.monotonic()
        stages = outcomes[request_key(item)]["stages"]
        if collect is None or tick + _reserve(worst, isinstance(archive, Archive)) >= deadline:
            failure = "Budget"
            break
        if item["url"] in visited and visited[item["url"]] is None:
            _note(outcomes, item, "QUARANTINED", "Same unreadable URL")
            outstanding.pop(request_key(item))
            counts["same_unreadable_url"] += 1
            continue
        try:
            try:
                if _private_hold(archive, item):
                    recovered = archive.private_holds.read(item)
                else:
                    recovered = (archive.recovered.read(item)
                                 if hasattr(archive, "recovered") and (
                                     item["url"] not in visited or request_key(item) in prior) else None)
            except RelistingConflict as exc:
                # Leave this key pending. No browser fallback, no successful-collection credit.
                no_fetch.add(item["attachment"].casefold())
                stages["validation"] = "FAILED"
                _note(outcomes, item, "QUARANTINED", type(exc).__name__)
                counts["supplement_conflict" if isinstance(exc, SupplementConflict)
                       else "relisting_conflict"] += 1
                continue
            if recovered is not None:
                stages["download"] = "REUSED"
                raw, trace = recovered
                item = dict(item, original_recovery=trace)
                origin = "Verified private original"
                counts["verified_recovery"] += 1
            elif item["url"] in visited:
                stages["download"] = "REUSED"
                stages["validation"] = "FAILED"
                origin = "Previously verified shared URL"
                with ZipFile(BytesIO(archive.read(visited[item["url"]]))) as source:
                    raw = source.read("original.pdf")
                    proof = json.loads(source.read("receipt.json"))
                    if (proof["row"]["url"] != item["url"] or proof["sha256"] != checksum(raw)
                            or request_key(proof["row"]) != visited[item["url"]].split(".")[0]):
                        raise ValueError("Shared source mismatch")
                counts["shared_url"] += 1
            elif item["attachment"].casefold() in no_fetch:
                _note(outcomes, item, "PENDING", "Recovery alias blocked")
                counts["blocked_recovery_alias"] += 1
                continue
            else:
                # Preserve the serial browser, pacing and stop conditions.
                started = time.monotonic()
                try:
                    origin = "Collector download"
                    _note(outcomes, item, "PENDING", "Download invoked, response unknown",
                          attempted=True, attempted_at=stamp())
                    raw = collect_once(collect, item["url"], stages)
                    _note(outcomes, item, "PENDING", "Bytes returned, readback outstanding",
                          returned_at=stamp())
                finally:
                    timers["browser_s"] += time.monotonic() - started
                timers["download_bytes"] += len(raw)
        except Exception as exc:
            failure = type(exc).__name__
            _note(outcomes, item, "UNAVAILABLE", failure)
            break
        stages["validation"] = "FAILED"
        if not raw.startswith(b"%PDF-"):
            failure = "NonPDF"
            _note(outcomes, item, "QUARANTINED", failure)
            break
        try:
            deferred = len(raw) >= DEFER_TEXT_BYTES
            started = time.monotonic()
            data = evidence(item, raw, deferred=deferred)
            timers["validation_text_archive_s"] += time.monotonic() - started
        except Exception as exc:
            _note(outcomes, item, "QUARANTINED", "Validation failed: " + type(exc).__name__)
            preserve(archive, item, raw, exc)
            counts["document_held"] += 1
            outstanding.pop(request_key(item))
            visited[item["url"]] = None
            continue
        # Drive exceptions propagate. Do not make another request following an uncertain upload.
        name = request_key(item) + (".source.zip" if deferred else ".zip")
        _note(outcomes, item, "PENDING", "Archive commit unconfirmed")
        stages["validation"] = "OK"
        try:
            if isinstance(archive, Archive):
                archive.put(name, data, stages=stages)
            else:
                # Legacy write-only transports can exercise the processing
                # pipeline without an audit. Never use one for a receipt.
                read = getattr(archive, "read", None)
                if audited and not callable(read):
                    raise ValueError("An audited capture requires archive readback")
                stages["storage"] = "UNKNOWN"
                archive.put(name, data)
                stages.update(storage="OK", readback="UNKNOWN")
                if callable(read):
                    stages["readback"] = "FAILED"
                    if read(name) != data:
                        raise ValueError("Readback mismatch")
                    stages["readback"] = "OK"
        except Exception as exc:
            action = "readback" if stages["storage"] == "OK" else "commit"
            _note(outcomes, item, "PENDING", "Archive " + action + " unconfirmed: " + type(exc).__name__)
            raise
        if stages["readback"] == "OK":
            _note(outcomes, item, "ARCHIVED", origin, archive=name, sha256=checksum(data),
                  original_sha256=checksum(raw), readback_at=stamp(), deferred_text=deferred)
        else:
            _note(outcomes, item, "PENDING", "Transport completed without archive readback")
        visited[item["url"]] = name
        counts["saved"] += 1
        outstanding.pop(request_key(item))
        worst = max(worst, time.monotonic() - tick)
    started = time.monotonic()
    if withheld:
        text = finish_text(archive, deadline, failure, only={request_key(r) for r in eligible})
    else:
        text = finish_text(archive, deadline, failure)
    timers["deferred_wall_s"] = time.monotonic() - started
    timers["longest_completed_s"] = worst
    timers.update(getattr(archive, "totals", {}))
    LOG.info("TITAN_FILING_TIMING %s", dict(timers))
    pending_downloads = len(eligible) - counts["saved"] - counts["same_unreadable_url"] - (
        counts["document_held"] - initial_holds)
    result = dict(schema=VERSION, day=day, prior_issues=issues, counts=dict(counts), deferred_text=text,
                  pending_downloads=pending_downloads, held_or_retained=len(holds) +
                  counts["same_unreadable_url"] + counts["document_held"] - initial_holds,
                  remaining=len(eligible)+len(holds)-counts["saved"], stopped=failure,
                  pending_review=True, forecast_credit=False, finished=stamp())
    result.update(collection_complete=not any((issues, failure, result["remaining"],
                  result["pending_downloads"], result["held_or_retained"], text.get("remaining", 1))),
                  assessment_complete=False)
    # Separate a verified previous collection from a new transport error.
    # Leave all prior entries in the review plan and the full collection flag intact.
    if len(outstanding) != pending_downloads:
        raise ValueError("Missing original accounting")
    result.update(transport_complete=_transport_complete(result), missing_by_key=outstanding,
                  timing=dict(timers), plan="plan-" + key + ".json")
    for row in outcomes.values():
        if row["reason"] == "Awaiting collector":
            row["reason"] = "Not attempted after " + (failure or "worker stop")
        if row.get("deferred_text"):
            row["deferred_text"] = row["key"] + ".text.json" not in archive.files
    result.update(capture_outcomes_sha256=checksum(pack(outcomes)),
                  capture_outcome_counts=dict(Counter(v["result"] for v in outcomes.values())),
                  download_invocations=sum(v["attempted"] for v in outcomes.values()))
    if withheld:
        result.update(withheld_sha256=withheld, publishable=False)
    archive.put("status-" + key + ".json", pack(result))
    return result


def receipt_path(folder, start):
    """Local reference for the current worker. Never a normal publication token."""
    return Path(folder) / (".filing-research-" + checksum(start.encode()) + ".json")


def _audit(folder, start, day, withheld):
    record = dict(schema="TITAN_FILING_RESEARCH_AUDIT_1", day=day, start=start,
                  withheld_sha256=withheld, publishable=False, trade_clearance=False,
                  forecast_credit=False, watermark_advance=False, status="PENDING",
                  reason="Collector unfinished", run_id=None, source_digest_sha256=None,
                  research=None, research_sha256=None, outcomes={},
                  attempted_scope="Collector download invocation only. No claim of an HTTP response.")
    source = folder / "sop_v3_latest_session_digest.json"
    if folder.is_symlink() or source.is_symlink():
        return record
    try:
        raw = source.read_bytes()
        meta = json.loads(raw)["run_metadata"]
        if meta["session_date"] == day:
            record.update(run_id=meta["run_id"], source_digest_sha256=checksum(raw))
    except (OSError, ValueError, TypeError, KeyError):
        pass  # Keep a failed or unbound attempt visible without inferring the parent.
    return record


def _local_receipt(path, audit):
    if path.parent.is_symlink():
        raise OSError("Unsafe research receipt directory")
    audit.setdefault("finished", stamp())
    data = pack(audit)
    with path.open("xb") as stream:
        stream.write(data)
    if path.read_bytes() != data:
        raise ValueError("Local research audit readback")
    LOG.info("TITAN_FILING_RESEARCH_AUDIT state=%s rows=%d sha256=%s",
             audit["status"], len(audit["outcomes"]), checksum(data))


def run(directory, day, start, budget, withheld=None):
    folder = Path(directory).parents[4] / "processed"
    if folder.is_symlink() or not folder.is_dir():
        raise ValueError("Missing or unsafe research receipt directory")
    path = receipt_path(folder, start)
    if path.exists():
        raise FileExistsError("Collector already observed")
    audit = _audit(folder, start, day, withheld)
    try:
        if (folder / "sop_v3_latest_session_digest.json").is_symlink():
            raise ValueError("Unsafe digest")
        return _collect(directory, day, start, budget, withheld, audit)
    except Exception as exc:
        audit.update(status="FAILED", reason=type(exc).__name__)
        raise
    finally:
        _local_receipt(path, audit)


def _collect(directory, day, start, budget, withheld, audit):
    from titan.ingest.filing_browser import Browser
    from titan.storage.gdrive import GDriveConfig, GoogleDriveClient, build_drive_service
    deadline = time.monotonic() + int(budget)
    items, issues = read_capture(Path(directory), day, datetime.fromisoformat(start),
                                 require_dom_receipts=bool(withheld))
    for item in items:
        _note(audit["outcomes"], item, "PENDING", "Capture admission unconfirmed")
    if withheld:
        from titan.pipeline.filing_publication import withheld_capture, marker
        withheld_capture(Path(directory), day, datetime.fromisoformat(start), withheld, items, issues)
        # A second invocation for this run is never a reason to revisit the exchange.
        with marker(Path(directory).parents[4] / "processed", start).open("xb") as stream:
            stream.write(pack(dict(withheld_sha256=withheld, publishable=False)))
    config = GDriveConfig.from_env()
    if not config:
        raise ValueError("Missing storage")
    store = Archive(GoogleDriveClient(build_drive_service(config), config.root_folder_id))
    store.isolated = read_isolated_sources(store.drive, recover_into=store)
    store.batch_keys = retained_batch_keys(store.drive)
    if not issues and getattr(store, "__dict__", {}).get("private_holds") is not None:
        store.private_holds.observe(Path(directory), items, day)
    try:
        watch = attention(directory, day)
    except (KeyError, IndexError, OSError, ValueError, AttributeError, TypeError):
        LOG.warning("TITAN_FILING_WATCH unavailable")
        watch = {}
    # Reserve time for both the content-addressed research ledger and the
    # independent collector receipt. This does not extend the task or cutoff.
    kwargs = dict(watch=watch, withheld=withheld, outcomes=audit["outcomes"])
    if time.monotonic() + 50 >= deadline:
        status = process(items, issues, day, store, None, deadline, **kwargs)
    else:
        with Browser() as reader:
            status = process(items, issues, day, store, reader.download, deadline, **kwargs)
    audit.update(worker_status=status["plan"].replace("plan-", "status-", 1),
                 worker_status_sha256=checksum(pack(status)), stopped=status["stopped"],
                 transport_complete=status["transport_complete"])
    LOG.warning("TITAN_FILING_STATUS %s", json.dumps({k:v for k,v in status.items()
                                                      if k != "missing_by_key"}))
    if status["pending_downloads"]:
        LOG.error("TITAN_FILING_INCOMPLETE pending=%d stop=%s", status["pending_downloads"], status["stopped"])
    from titan.ingest.research_receipt import finish
    # A failed scan can still have independently verified research. Never create
    # an ordinary worker token on a hold, even when all transfers succeeded.
    store.transport = status
    store.source_digest_sha256 = audit["source_digest_sha256"]
    joined = None
    if getattr(store, "invalid_reviews", False):
        audit.update(status="FAILED", reason="Conflicting archive readback")
    elif time.monotonic() + 12 >= deadline:
        audit["reason"] = "No time for verified research write"
    else:
        try:
            joined = finish(directory, day, store, deadline - 6, stamp())
        except (ValueError, TypeError, KeyError, IndexError, AttributeError, ArithmeticError) as exc:
            # Keep the acquisition ledger even when the document join is held.
            # Never retry the join or let this authorize publication.
            audit.update(status="FAILED", reason="Research join held: " + type(exc).__name__)
        if joined:
            if (joined["parent"] != audit["run_id"] or not audit["source_digest_sha256"]
                    or not joined["name"].endswith("-" + joined["sha256"] + ".json")
                    or joined["name"] not in store.files):
                raise ValueError("Research receipt not bound to this run")
            audit.update(status="RECORDED", reason="Scoped ledger read back",
                         research=joined["name"], research_sha256=joined["sha256"])
            LOG.warning("TITAN_RESEARCH_RECEIPT %s", json.dumps(joined))
        elif audit["status"] != "FAILED":
            audit["reason"] = "No eligible research queue"
    audit["finished"] = stamp()
    data = pack(audit)
    store.put("filing-audit-" + checksum(data) + ".json", data)
    if audit["status"] == "FAILED":
        return False
    if withheld:
        LOG.warning("TITAN_FILING_WITHHELD evidence_only=true publishable=false sha256=%s", withheld)
    elif status["transport_complete"]:
        from titan.pipeline.filing_publication import record_worker
        record_worker(Path(directory).parents[4] / "processed", start, status, joined)
    return status["transport_complete"]


# Keep aligned with the two deployed Cloud Run job templates. Count ingestion
# and publication against the same task. A late start cannot move the SOP cutoff.
TASK_SECONDS = 3600
READINESS_LEAD = timedelta(minutes=10)
EXIT_RESERVE = 30
RECOVERY_RESERVE = 90


def filing_limit(started, observed, job):
    """Time remaining to save evidence before either deadline, in seconds."""
    from titan.common.calendar_gate import MODE_CUTOFF_TIMES, RunMode
    if job not in JOBS or started.utcoffset() is None or observed.utcoffset() is None:
        return 0
    start, now = started.astimezone(IST), observed.astimezone(IST)
    if now < start or start.date() != now.date():
        return 0
    mode = RunMode.MORNING_SCAN if job == "run-morning" else RunMode.EVENING_DISCOVERY
    cutoff = datetime.fromisoformat(f"{start.date()}T{MODE_CUTOFF_TIMES[mode]}")
    stop = min(start + timedelta(seconds=TASK_SECONDS), cutoff - READINESS_LEAD)
    return max(0, int((stop - now).total_seconds()) - EXIT_RESERVE)


def after_sync(job, root, day, started, *, withheld=None):
    """Bounded child after staging, before any review publication."""
    folder = Path(root).parent / "processed"
    failure = None
    try:
        if job not in JOBS or day != started.date().isoformat():
            return
        limit = filing_limit(started, datetime.now(IST), job)
        from titan.pipeline.preliminary import enabled
        # Reserve the join and publication window on the ordinary path too.
        # Externally invoked archive-only runs retain their full existing budget.
        if (withheld and enabled()) or (not withheld and
                (folder / "sop_v3_publication_receipt.json").is_file()):
            limit = max(0, limit - RECOVERY_RESERVE)
        LOG.info("TITAN_FILING_WINDOW job=%s task_s=%d remaining_s=%d", job, TASK_SECONDS, limit)
        if limit < 30:
            failure = "Budget"
            LOG.warning("TITAN_FILING_DEFERRED budget")
            return False
        directory = root / JOBS[job] / day / "bse_data" / "announcements"
        args = [sys.executable, "-m", __name__, str(directory), day, started.isoformat(), str(limit-10)]
        if withheld:
            args.append(withheld)
        proc = subprocess.run(args, timeout=limit, check=False)
        if proc.returncode:
            failure = "Worker exited without verified completion"
            LOG.warning("TITAN_FILING_INCOMPLETE worker exit %d", proc.returncode)
        return proc.returncode == 0
    except Exception as exc:
        failure = type(exc).__name__
        LOG.warning("TITAN_FILING_INCOMPLETE %s", type(exc).__name__)
        return False
    finally:
        if failure and not folder.is_symlink() and folder.is_dir():
            path = receipt_path(folder, started.isoformat())
            if not path.exists():
                # A killed child can have incomplete writes. Never infer that
                # an attachment was absent or not requested from missing rows.
                audit = _audit(folder, started.isoformat(), day, withheld)
                audit.update(status="PENDING" if failure == "Budget" else "FAILED",
                             reason=failure)
                try:
                    _local_receipt(path, audit)
                except OSError as exc:
                    LOG.error("TITAN_FILING_AUDIT_UNAVAILABLE %s", type(exc).__name__)


if __name__ == "__main__":
    try:
        if not run(*sys.argv[1:]):
            sys.exit(2)
    except Exception as exc:
        LOG.error("TITAN_FILING_INCOMPLETE %s", type(exc).__name__)
        sys.exit(1)
