"""Keep rejected originals private. Only independently checked evidence can resolve a hold."""
from collections import Counter
from datetime import datetime
from hashlib import md5
from io import BytesIO
import re
from zipfile import BadZipFile, ZipFile, ZIP_STORED

from titan.ingest import filing_archive as archive
from titan.pipeline.review_contract import parse


def require(ok):
    if not ok:
        raise ValueError("Unverified held filing")


def names(key):
    return "hold-" + key + ".json", "quarantine-" + key + ".bin"


def held(files, key):
    return any(name in files for name in names(key))


def preserve(store, item, raw, error):
    """Save the bytes first. An interrupted second write must never trigger another request."""
    hold, original = names(archive.request_key(item))
    require(isinstance(raw, bytes) and raw.startswith(b"%PDF-") and len(raw) <= archive.MAX_BYTES)
    store.put(original, raw)
    memo = dict(schema=archive.VERSION, row=item, reason=type(error).__name__,
                body_hash=archive.checksum(raw), size=len(raw), reviewed=False)
    store.put(hold, archive.pack(memo))


def compact(text):
    return "".join(re.findall("[a-z0-9]+", text.casefold()))


def check_source(body, pages, terms):
    """Independently read the actual bytes. Never supply credentials or modify a PDF."""
    from pypdf import PdfReader
    from titan.ingest.pdf_guard import page_text
    try:
        pdf = PdfReader(BytesIO(body), strict=False)
        require(not pdf.is_encrypted and 0 < len(pdf.pages) == len(pages) <= 25)
        digest = archive.checksum(body)
        observed = [compact(page_text(page, digest, n)) for n, page in enumerate(pdf.pages, 1)]
    except Exception as error:
        raise ValueError("Original cannot be checked") from error
    require(all(len(text) >= 60 for text in observed))
    require(all(compact(term) and compact(term) in "".join(observed) for term in terms))
    for text, page in zip(observed, pages):
        # Space, layout and line-break differences are common between readers.
        words = set(re.findall("[a-z0-9]{4,}", page.casefold()))
        require(len(words) >= 5 and sum(word in text for word in words) >= 0.85 * len(words))


def check_ending(body, row, review, pages):
    """A document with trailing bytes never gains a valid-signature assertion."""
    end = body.rfind(b"%%EOF")
    require(end > 0)
    tail = body[end + 5:]
    if not tail.strip():
        return {}
    # Narrow exception for a one-page administrative notice. Reject arbitrary
    # suffixes, additional objects, payloads of other lengths and partial text.
    require(len(pages) == 1 and row["subject"].casefold().endswith("closure of trading window"))
    require(review["scope"] == "administrative_text_only" and
            review["signature_status"] == "UNVERIFIED" and review["trailer_checked"] is True)
    require(review["suffix_sha256"] == archive.checksum(tail) and
            review["exchange_bytes"] == len(body) and review["corroboration_checked"] is True)
    ref = review["corroboration"]
    require(re.fullmatch(r"[a-f0-9]{64}", ref["manifest_hash"]) and ref["record"]
            and re.fullmatch(r"https://nsearchives[.]nseindia[.]in/corporate/[a-zA-Z0-9_.-]+[.]pdf",
                             ref["earlier_issuer_letter"])
            and datetime.fromisoformat(row["public"]) <= datetime.fromisoformat(ref["review_time"])
            <= datetime.fromisoformat(review["verified_at"]))
    require(body.count(b"/ByteRange") == 1 and 4096 < len(tail) <= 131072)
    field = re.search(rb"/ByteRange\[\s*0 (\d+) (\d+) (\d+)\] *?/Contents", body[:end])
    require(field is not None)
    start, stop, size = map(int, field.groups())
    require(start == field.end() and stop + size == end + 7 and body[end+5:end+7] == b"\r\n")
    require(re.fullmatch(rb"<0+>", body[start:stop]) and stop-start >= 1024)
    gap = len(body) - (stop-start) - (stop+size)
    require(0 < gap < 8192 and body[stop+size:stop+size+gap] == b"\x00"*gap)
    require(re.fullmatch(rb"<30[0-9a-f]+>", body[stop+size+gap:]) and
            all(token not in body for token in
                (b"/JavaScript", b"/JS", b"/OpenAction", b"/EmbeddedFile", b"/Launch")))
    words = Counter(pages[0].split())
    require(all(Counter(x["observed_text"].split()) == words for x in review["readers"].values()))
    excerpt = review["confirmed_passage"]
    require(160 <= len(excerpt) <= 3000 and excerpt in pages[0] and
            all(excerpt in x["observed_text"] for x in review["readers"].values()))
    require("trading window" in excerpt.casefold() and "48 hours" in excerpt.casefold())
    require(all(term in excerpt for term in review["anchors"]))
    return dict(signature_status="UNVERIFIED", verification_scope="administrative_text_only",
                suffix_sha256=review["suffix_sha256"])


def verify(client, files, key, *, item=None, as_of=None):
    """Check the hold, original and independent review, without following links or fetching new filings."""
    hold, original = names(key)
    prefix = "resolution-" + key + "-"
    reviews = [n for n in files if n.startswith(prefix)]
    require(len(reviews) == 1 and hold in files and original in files)
    name = reviews[0]
    require(re.fullmatch(re.escape(prefix) + r"[a-f0-9]{64}[.]json", name))
    require(len({files[n]["id"] for n in (hold, original, name)}) == 3)
    require(key + ".source.zip" not in files and key + ".text.json" not in files)

    def read(n):
        meta = files[n]
        require(meta["name"] == n and meta["id"])
        data = client.download_bytes(meta["id"])
        if n != name:
            require(meta.get("description") == archive.description(data, n))
        else:
            require(n == prefix + archive.checksum(data) + ".json")
        require(meta["sha256Checksum"] == archive.checksum(data)
                and meta["md5Checksum"] == md5(data, usedforsecurity=False).hexdigest())
        return data

    raw_hold, body, raw_review = read(hold), read(original), read(name)
    memo, review = parse(raw_hold), parse(raw_review)
    row = memo["row"]
    require(memo["schema"] == archive.VERSION and memo["reviewed"] is False
            and row["state"] == "Listed" and row["attachment"]
            and archive.attachment(row["url"]) == row["attachment"]
            and archive.request_key(row) == key == review["key"])
    if item is not None:
        require(all(row[k] == item[k] for k in
                    ("news", "code", "attachment", "subject", "public", "url", "state")))
    require(review["schema"] == "TITAN_HELD_REVIEW_1"
            and review["hold_sha256"] == archive.checksum(raw_hold)
            and review["sha256"] == memo["body_hash"] == archive.checksum(body)
            and review["bytes"] == memo["size"] == len(body)
            and 10 < len(body) <= archive.MAX_BYTES and body.startswith(b"%PDF-"))
    require(review["page_review_complete"] is True and review["identity_verified"] is True
            and review["trade_clearance"] is review["forecast_credit"] is review["assessed"] is False)
    observed = datetime.fromisoformat(review["verified_at"])
    require(datetime.fromisoformat(row["public"]) <= datetime.fromisoformat(row["collected"])
            <= observed <= (as_of or datetime.now(archive.IST)))
    pages = review["page_text"]
    require(type(pages) is list and 0 < len(pages) <= 25 and all(
        isinstance(p, str) and len("".join(p.split())) >= 80 and len(p) < 12000
        and "\ufffd" not in p for p in pages))
    text = " ".join(pages)
    require(row["code"] in text and review["issuer_anchor"].strip()
            and len(review["issuer_anchor"]) >= 4 and review["issuer_anchor"].casefold() in text.casefold()
            and review["issuer_anchor"].casefold() in row["subject"].casefold())
    readers = review["readers"]
    require(set(readers) == {"MuPDF", "Poppler"})
    for check in readers.values():
        require(check["input_sha256"] == memo["body_hash"] and check["opened_without_credentials"] is True
                and check["pages"] == len(pages) == len(check["render_sha256"])
                and all(re.fullmatch("[a-f0-9]{64}", h) for h in check["render_sha256"]))
    require(readers["MuPDF"]["render_sha256"] != readers["Poppler"]["render_sha256"])
    require(review["text_sha256"] == archive.checksum(archive.pack(pages)))
    require(type(review["anchors"]) is list and len(review["anchors"]) >= 2 and len(set(review["anchors"])) == len(review["anchors"]))
    for term in review["anchors"]:
        require(len(term.strip()) >= 4 and term.casefold() in text.casefold()
                and all(term.casefold() in r["observed_text"].casefold() for r in readers.values()))
    check_source(body, pages, [row["code"], review["issuer_anchor"], *review["anchors"]])
    proof = dict(schema=archive.VERSION, row=row, sha256=archive.checksum(body), bytes=len(body),
                 saved_for_review_at=review["verified_at"], pages=len(pages), sparse_pages=[],
                 text_deferred=False, text_sample_only=True, assessed=False, forecast_credit=False,
                 resolution_sha256=archive.checksum(raw_review), held_source_sha256=archive.checksum(raw_hold))
    proof.update(check_ending(body, row, review, pages))
    return proof, body, pages


def bundle(proof, body, pages):
    buf = BytesIO()
    with ZipFile(buf, "w", ZIP_STORED) as z:
        for name, raw in (("receipt.json", archive.pack(proof)), ("original.pdf", body),
                          ("page_text.json", archive.pack(pages))):
            z.writestr(name, raw)
    return buf.getvalue()


def check_bundle(data, proof, body, pages):
    with ZipFile(BytesIO(data)) as z:
        require(sorted(z.namelist()) == ["original.pdf", "page_text.json", "receipt.json"])
        for name, raw in (("receipt.json", archive.pack(proof)), ("original.pdf", body),
                          ("page_text.json", archive.pack(pages))):
            require(z.getinfo(name).file_size == len(raw) and z.read(name) == raw)


def use_verified(store, item):
    """No overwrite or retry. Keep the hold, its original and the separate review intact."""
    key = archive.request_key(item)
    if not any(n.startswith("resolution-" + key + "-") for n in store.files):
        return False
    name = key + ".zip"
    try:
        proof, body, pages = verify(store.drive, store.files, key, item=item)
        if proof.get("signature_status") == "UNVERIFIED":
            archive.LOG.warning("TITAN_FILING_TEXT_ONLY unverified signature, retained original %s", key)
        if name in store.files:
            check_bundle(store.read(name), proof, body, pages)
            return True
    except (ValueError, KeyError, TypeError, AttributeError, IndexError, BadZipFile):
        return False
    data = bundle(proof, body, pages)
    check_bundle(data, proof, body, pages)
    store.put(name, data)
    return True
