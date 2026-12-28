"""Read-only joins to retained evidence. No ranking, trading or publication."""
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256
from io import BytesIO
import json
import re
from zipfile import ZipFile
from zoneinfo import ZoneInfo

from titan.pipeline.primary_evidence import (
    _object, _read, _source, adjudicate, check, digest, instant,
)

IST = ZoneInfo("Asia/Kolkata")


def _admit(ledger, accepted, issues):
    primary = ledger["primary"]
    blocked = set(issues) | set(primary["issues"])
    merged = dict(primary["resolved"])
    for result in accepted:
        key = result["id"]
        if key in merged and merged[key]["source_sha256"] != result["source_sha256"]:
            blocked.add(key)
        elif key not in blocked:
            merged[key] = result
    primary["resolved"] = {k:v for k,v in merged.items() if k not in blocked}
    primary["issues"] = sorted(blocked)
    if accepted or blocked:
        primary["status"] = "CHECKED"


def independent(client, files, ledger, cutoff):
    """Join individual independent receipts with their original source.

    Permit an earlier verified bundle for an unchanged question, or an individual
    independent receipt. Never accept answers embedded in the question ledger.
    """
    primary = ledger["primary"]
    if primary["status"] == "SOURCE_HELD":
        return
    questions = {q["id"]:q for q in ledger["questions"]}
    rows = []
    bad = set()
    prefix = "sop_v3_admitted_" + ledger["sha256"] + "_"
    for item in files:
        name = item["name"]
        if name.startswith(prefix):
            continue
        match = re.fullmatch(r"sop_v3_(?:admitted_([a-f0-9]{64})|verified)_([a-f0-9]{64})\.json", name)
        if not match or instant(item["modifiedTime"]) > cutoff:
            continue
        raw, when = _read(client, item, cutoff, match[2])
        bundle = json.loads(raw, object_pairs_hook=_object)
        check(bundle["schema"] == 1 and bundle["scope"] == "INDEPENDENTLY_VERIFIED_PRIMARY_EVIDENCE")
        if match[1]:
            check(bundle["ledger_sha256"] == match[1])
            refs = bundle["entries"]
        else:
            refs = [bundle["entry"]]
        check(isinstance(refs, list) and len(refs) <= 100)
        for ref in refs:
            key = ref["id"]
            if key not in questions or ref["question_sha256"] != digest(questions[key]):
                continue
            if (primary["resolved"].get(key, {}).get("source_sha256") == ref["source_sha256"]
                    and key in primary["resolved"]):
                continue
            rows.append((key, ref, when))
    accepted = []
    for key, ref, when in rows:
        try:
            q = questions[key]
            task = ref["task"]
            check(ref["provider"] and task["required"] == q["required"])
            check(instant(ref["verified"]) <= when)
            doc = _source(client, files, ref, when)
            if q["kind"] == "Ownership":
                check(task.get("reconciled_reports"))
            if q["kind"] == "Settlement":
                [party] = task["parties"]
                compact = lambda x: re.sub(r"[\s,]+", "", x.upper())
                check(re.search(r"\b" + str(party["quantity_sold"]) + r"\s+shares\b",
                                q["question"].replace(",", ""), re.I))
                check(re.search(r"\b" + re.escape(party["venue"]) + r"\b", q["question"], re.I))
                name = re.sub(r"\s+(?:(?:PVT|PRIVATE)\s+)?(?:LTD|LIMITED)\.?$", "", party["party"], flags=re.I)
                check(name.strip() and compact("by "+name+" settle") in compact(q["question"]))
                trade = datetime.fromisoformat(task["trade_date"])
                check(trade.strftime("%d %B").lstrip("0").casefold() in q["question"].casefold())
                check(trade.year == instant(ledger["recorded_at"]).astimezone(IST).year)
            accepted.append(adjudicate(q, task, doc, ref, when))
        except (ValueError, TypeError, LookupError, AttributeError):
            bad.add(key)
    _admit(ledger, accepted, bad)


def _answer(q, body):
    """Only accept explicit issuer responses tied to the original notice.
    Nothing in a PDF is executed. A match on topic, issuer or date is insufficient.
    """
    normalized = " ".join(body.split())
    if (q["kind"] != "Issuer" or len(q["source"]) < 12 or
            q["source"].lower() not in normalized.lower() or
            not re.search(r"\b" + re.escape(q["isin"]) + r"\b", normalized)):
        return
    # Avoid deriving an answer from a headline, tentative or negated statement.
    if re.search(r"\b(?:pending|unconfirmed|withdrawn|cancelled|superseded|proposed|may|might|not yet)\b",
                 normalized, re.I):
        return
    query = q["question"].casefold()
    pattern = None
    if "trading window" in query and "year" in query:
        pattern = (r"\b(?:corrected|revised) (?:effective |commencement )?date (?:of |for )?"
                   r"(?:the )?trading window closure(?: is|:)\s*(?:[0-3]?\d [a-z]+ \d{4})\b")
    elif "proposal" in query and "meeting" in query:
        day = re.search(r"\b\d{1,2} [a-z]+\b", query)
        if day:
            pattern = (r"\b(?:agenda|proposal) for (?:the )?(?:board )?meeting (?:on |dated )?"
                       + re.escape(day[0]) + r" \d{4}:\s*(?:to consider |approval of )"
                       r"(?:issuance|acquisition|merger|dividend|buyback|fund raising|amalgamation)\b[^.]{0,180}\.")
    elif "bse enquiry" in query:
        moment = re.search(r"\b\d\d:\d\d\b",query)
        day = re.search(r"\b\d{1,2} [a-z]+\b",query)
        if moment and day:
            pattern = (r"\bin response to (?:the )?bse (?:enquiry|query) dated " +
                       re.escape(day[0]) + r" \d{4} at " + re.escape(moment[0]) +
                       r"\b[^.]{0,250}\b(?:we confirm|we clarify|we inform)\b[^.]{15,360}\.")
    if not pattern:
        return
    matches = re.findall(pattern, normalized, re.I)
    if len(matches) == 1:
        return matches[0]


def _archive_result(client, item, row, q, cutoff, *, leads=None):
    from pypdf import PdfReader
    from titan.ingest.filing_archive import attachment, description, request_key, VERSION, MAX_BYTES
    when = instant(item["modifiedTime"])
    check(when <= cutoff)
    raw = client.download_bytes(item["id"])
    check(len(raw) <= MAX_BYTES + 2_000_000 and item["description"] == description(raw, item["name"]))
    with ZipFile(BytesIO(raw)) as z:
        names = z.namelist()
        check(len(names)==len(set(names)) and sum(f.file_size for f in z.infolist()) <= MAX_BYTES + 2_000_000)
        meta = json.loads(z.read("receipt.json"),object_pairs_hook=_object)
        pdf = z.read("original.pdf")
    check(meta["schema"]==VERSION and pdf.startswith(b"%PDF-") and len(pdf)==meta["bytes"]
          and meta["sha256"]==sha256(pdf).hexdigest())
    src = meta["row"]
    check(src["state"]=="Listed" and attachment(src["url"])==row["attachment"]
          and src["news"]==row["news"] and src["code"]==row["code"]
          and src["attachment"]==row["attachment"] and request_key(src)==request_key(row)
          and src["subject"].strip()==row["subject"] and instant(src["public"])==row["public"]
          and row["public"] <= instant(src["collected"]) <= instant(meta["saved_for_review_at"]) <= when)
    reader = PdfReader(BytesIO(pdf))
    check(0 < len(reader.pages) <= 25)
    from titan.ingest.pdf_guard import page_text
    pages = [page_text(p, meta["sha256"], i) for i, p in enumerate(reader.pages, 1)]
    if leads is not None:
        from titan.pipeline.evidence_intake import qualify
        leads.append(qualify(q, row, meta, pages))
    check(all(len(p.strip()) >= 80 for p in pages))
    answer = _answer(q, "\n".join(pages))
    if not answer:
        return
    return dict(id=q["id"], source_type="issuer_response", source_sha256=meta["sha256"],
                outcome="documented_response", response=answer, news_id=src["news"],
                published=src["public"], source_locator=src["url"], verified=when.isoformat())


def filings(client, ledger, rows, cutoff, bindings=None):
    """Retain small, source-linked leads separately from independently accepted answers."""
    if not client or ledger.get("status") != "LOADED" or ledger["primary"]["status"] == "SOURCE_HELD":
        return
    from titan.pipeline.evidence_intake import collect
    accepted, bad = collect(client, ledger, rows, cutoff, bindings or {}, _archive_result)
    _admit(ledger, accepted, bad)


def staged_questions(client, staged, cutoff):
    from titan.pipeline.review_followup import load_questions
    ledger = load_questions(client, cutoff)
    if ledger.get("status") != "LOADED":
        return ledger
    try:
        rows = []
        verified = (getattr(staged, "bse_announcement_evidence", None) or {}).get("status") == "VERIFIED_EXPORT"
        bindings = {code: sec.isin if sec else None
                    for code,sec in getattr(staged, "bse_announcement_listings", {}).items()}
        for raw in (staged.bse_announcements if verified else []):
            code = str(raw.get("SCRIP_CD") or "").strip()
            sec = staged.bse_announcement_listings.get(code)
            if not sec:
                continue
            at = datetime.fromisoformat(str(raw.get("DissemDT") or raw.get("NEWS_DT") or raw.get("DT_TM")))
            rows.append(dict(code=code, isin=sec.isin, news=str(raw.get("NEWSID") or "").strip().lower(),
                             subject=str(raw.get("NEWSSUB") or "").strip(),
                             attachment=str(raw.get("ATTACHMENTNAME") or "").strip(),
                             public=at if at.tzinfo else at.replace(tzinfo=IST)))
        filings(client, ledger, rows, cutoff, bindings)
    except Exception as exc:
        ledger["primary"]["archive_hold"] = type(exc).__name__
    return ledger


def block_completion(ledger):
    if not ledger or ledger.get("status") == "NO_INPUT":
        return False
    if ledger.get("status") != "LOADED":
        return True
    evidence = ledger["primary"]
    return (evidence["status"] != "CHECKED" or bool(evidence["issues"]) or
            bool(evidence.get("archive_hold")) or set(evidence["resolved"])!={q["id"] for q in ledger["questions"]})
