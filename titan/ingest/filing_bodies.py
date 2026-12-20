"""Bounded acquisition of original exchange documents. Never called by a replay."""
from datetime import datetime
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from pypdf import PdfReader
from pypdf.constants import UserAccessPermissions

from titan.common.calendar_gate import IST
from titan.common.nse_sources import RECEIPT_HOSTS
from titan.pipeline.bse_triage import classify_bse_notice

MAX_PDF = 8_000_000
MAX_PAGES = 80
MATERIAL = re.compile(
    r"board|regulatory|acqui|guidance|result|credit|rating|order|merger|agreement|award|"
    r"proceedings|allotment|restructur|press release|amend|correction|suspension|"
    r"changes? in|complaint|clarification|management|resignation|approval|dividend|"
    r"buy.?back|slump sale|m&a|litigation|default|capacity|insolvency|presentation", re.I)


def document_url(venue, attachment):
    if not isinstance(attachment, str):
        return None
    name = attachment.strip()
    if venue == "BSE" and re.fullmatch(r"[\w.-]+\.pdf", name, re.I):
        name = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/" + name
    hosts = {"NSE": {"nsearchives.nseindia.com", "nsearchives.nseindia.in", "archives.nseindia.com", *RECEIPT_HOSTS},
             "BSE": {"www.bseindia.com", "www.bseindia.in"}}
    try:
        url = urlsplit(name)
    except ValueError:
        return None
    if (url.scheme != "https" or url.netloc.lower() not in hosts[venue] or url.fragment
            or not url.path.lower().endswith(".pdf") or ".." in url.path or "\\" in name):
        return None
    return name


def download(session, url, limit):
    with session.get(url, timeout=(4, 12), stream=True, allow_redirects=False) as response:
        if response.status_code != 200:
            raise ValueError(f"HTTP {response.status_code}")
        raw = bytearray()
        for chunk in response.iter_content(65536):
            raw.extend(chunk)
            if len(raw) > limit:
                raise ValueError("Acquisition byte budget exceeded")
        return bytes(raw)


def extract(body):
    if not body.startswith(b"%PDF") or len(body) > MAX_PDF:
        raise ValueError("Invalid or oversized PDF")
    doc = PdfReader(BytesIO(body))
    # Some exchange PDFs allow public reading but restrict copying. Never supply a password.
    if doc.is_encrypted and not ((doc.user_access_permissions or 0) & UserAccessPermissions.EXTRACT):
        raise ValueError("Document does not permit text extraction")
    if not 1 <= len(doc.pages) <= MAX_PAGES:
        raise ValueError("Manual review required for document length")
    pages = []
    for page in doc.pages:
        text = " ".join((page.extract_text() or "").split())
        if not text or len(text) > 150000:
            raise ValueError("Page requires manual text verification")
        pages.append(text)
    # Retain the source sentence, unit, qualifier and page. Never infer a denominator or sentiment.
    tokens = re.compile(r"(?:₹|INR\b|Rs\.?|crores?|lakhs?|%|million|billion|effective date|"
                        r"execut(?:ed|ion)|non.binding|guidance|downgrad|upgrad|valid until|"
                        r"\d{1,2}[-/ ](?:[A-Za-z]{3,9}|\d{1,2})[-/ ]\d{4})", re.I)
    facts = [{"page": i, "text": line} for i, page in enumerate(pages, 1)
             for line in re.split(r"(?<=[.!?])\s+(?=[A-Z])", page) if tokens.search(line)]
    return {"pages": pages, "source_passages": facts}


def review_order(job):
    """Spend the bounded current-session acquisition window on priority disclosures first."""
    key, row, _, published = job
    priority = classify_bse_notice(row)[3]
    return (not priority, str(row.get("CRITICALNEWS")) != "1", -published.timestamp(), key)


# Additional BSE subjects warrant reading the original, never a disposition.
_BSE_DOCUMENT = re.compile(
    r"\b(?:letter\s+of\s+acceptance|JDA|(?:US)?FDA|form\s+483|fire\s+incident|"
    r"(?:re[ -]?)?appointments?|company\s+secretary|compliance\s+officer|"
    r"volume\s+movement|rights?\s+issue|change\s+of\s+(?:company\s+)?name|"
    r"corrigendum|commercial\s+paper|(?:redemption|repayment)\s+of\s+CP)\b", re.I)


def eligible(row, venue="BSE"):
    reason, _, _, priority = classify_bse_notice(row)
    text = " ".join(str(row.get(k) or "") for k in ("HEADLINE", "MORE", "NEWSSUB", "SUBCATNAME"))
    if reason:
        return False
    if priority or MATERIAL.search(text) or re.search(
            r"trading window|74\s*\(5\)|investor meet|analyst meet", text, re.I):
        return True
    subject = re.sub(r"^.*?\s+-\s+\d{6}\s+-\s+", "", str(row.get("NEWSSUB") or ""))
    fields = (subject, row.get("HEADLINE"), row.get("MORE"), row.get("SUBCATNAME"))
    return venue == "BSE" and any(_BSE_DOCUMENT.search(str(v or "")) for v in fields)


def verified_cache(folders):
    for directory in folders:
        cache = directory / "filing_evidence"
        try:
            receipt = json.loads((directory / "ingest_summary.json").read_bytes())["filing_evidence"]
            raw = (cache / "bodies.json").read_bytes()
            if (receipt["session"] != directory.name or receipt["bodies_sha256"] != sha256(raw).hexdigest()
                    or receipt != json.loads((cache / "manifest.json").read_bytes())):
                continue
            for key, record in json.loads(raw).items():
                if isinstance(record, dict) and record.get("sha256"):
                    yield key, (cache, record)
        except (ValueError, OSError, KeyError, TypeError, AttributeError):
            continue


def acquire(folder, jobs, *, fetch, start, cutoff, clock=lambda: datetime.now(IST),
            max_files=30, max_bytes=48_000_000, cache_dirs=(), stopped=None):
    """Each job has a verified publication time. Never retry unchanged URLs within this run."""
    folder.mkdir(parents=True, exist_ok=True)
    index = folder / "bodies.json"
    records, seen = {}, {}
    requests = 0
    cached = dict(verified_cache(cache_dirs))
    budget = min(max_bytes, MAX_PDF * max_files)
    for key, row, venue, published in jobs:
        if not start <= published <= cutoff or not eligible(row, venue):
            continue
        url = document_url(venue, row.get("ATTACHMENTNAME"))
        if not url:
            records[key] = {"gap": "Original PDF URL unavailable"}
            continue
        if key in cached:
            old, proof = cached[key]
            try:
                body, text = verified_body(old, proof, min(cutoff, clock()), url, published)
                digest = proof["sha256"]
                if old != folder:
                    (folder / (digest + ".pdf")).write_bytes(body)
                    (folder / (digest + ".json")).write_bytes(text)
                records[key] = dict(proof, reused=True)
                continue
            except (ValueError, OSError, TypeError, KeyError):
                pass
        if published.astimezone(IST).date() != cutoff.astimezone(IST).date():
            records[key] = {"gap": "Prior-window body missing from verified cache", "url": url}
            continue
        if url in seen:
            # Share one attempt only for the same published version. A later version
            # at the same URL cannot inherit a prior failure or prior evidence.
            stamp, result = seen[url]
            if stamp == published:
                records[key] = dict(result)
            else:
                records[key] = {"gap": "Shared URL with different publication time", "url": url}
            continue
        if stopped is not None and stopped(venue):
            records[key] = {"gap": "Exchange browser stopped after earlier transport failure", "url": url}
            continue
        now = clock()
        if (requests >= max_files or budget <= 0 or now > cutoff or now < published
                or now.astimezone(IST).date() != cutoff.astimezone(IST).date()):
            records[key] = {"gap": "Acquisition budget or cutoff reached", "url": url}
            continue
        record = records[key] = {"url": url}
        seen[url] = (published, record)
        requests += 1
        limit = min(MAX_PDF, budget)
        # Reserve the full allowance for an interrupted stream. When a complete
        # body arrives, count the bytes received even if extraction fails.
        charged = limit
        try:
            raw = fetch(url, limit)
            received = clock()
            if not isinstance(raw, bytes) or len(raw) > limit:
                raise ValueError("Outside acquisition limit")
            charged = len(raw)
            digest = sha256(raw).hexdigest()
            if raw.startswith(b"%PDF-"):
                (folder / (digest + ".pdf")).write_bytes(raw)
                record["unreviewed_sha256"] = digest
            else:
                raise ValueError("Invalid PDF signature")
            if not now <= received <= cutoff:
                raise ValueError("Outside acquisition window")
            payload = extract(raw)
            text = json.dumps(payload, ensure_ascii=False).encode()
            (folder / (digest + ".json")).write_bytes(text)
            finished = clock()
            if not received <= finished <= cutoff:
                raise ValueError("Extraction outside acquisition window")
            record.pop("unreviewed_sha256")
            record.update(sha256=digest, extracted_sha256=sha256(text).hexdigest(),
                          retrieved_at=received.isoformat(), available_at=finished.isoformat())
        except Exception as exc:
            detail = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            record.update(gap=f"Original unavailable for review ({detail[:130]})")
        finally:
            budget -= charged
    index.write_text(json.dumps(records))
    return sha256(index.read_bytes()).hexdigest()


def verified_body(folder: Path, record, cutoff, expected_url, published):
    if (not expected_url or record.get("url") != expected_url or not record.get("sha256")
            or record.get("unreviewed_sha256") or record.get("gap")):
        raise ValueError("No matching body")
    digest = record["sha256"]
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Invalid filing hash")
    retrieved, available = (datetime.fromisoformat(record[k]) for k in ("retrieved_at", "available_at"))
    if (not published or not published <= retrieved <= available <= cutoff
            or retrieved.astimezone(IST).date() != published.astimezone(IST).date()):
        raise ValueError("Filing evidence not available at cutoff")
    raw, text = ((folder / (digest + ext)).read_bytes() for ext in (".pdf", ".json"))
    if sha256(raw).hexdigest() != digest or sha256(text).hexdigest() != record["extracted_sha256"]:
        raise ValueError("Filing cache hash mismatch")
    return raw, text
