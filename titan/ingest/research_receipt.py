"""Consume archived evidence during the existing worker. No scan, order or forecast calls."""
from io import BytesIO
import json
from pathlib import Path
import re
import time
from zipfile import ZipFile

from titan.pipeline.consolidation import (check, digest, encode, join, review_seed, summary,
                                          notice_map, instant)


def capture(store, name, raw):
    """Only consume a verified archive readback. Deferred text must match its original."""
    from titan.ingest.filing_archive import VERSION, request_key, attachment, MAX_BYTES
    file = re.fullmatch(r"([a-f0-9]{64})(\.source\.zip|\.zip|\.text\.json)", name)
    if not file:
        return
    key, suffix = file.groups()
    if suffix == ".text.json":
        obj = json.loads(raw)
        if key not in store.sources:
            return
        proof = store.sources[key]
        check(obj["key"] == key and obj["schema"] == VERSION and obj["sha256"] == proof["sha256"]
              and obj["pages"] == proof["pages"] and obj["forecast_credit"] is False
              and obj["assessed"] is False, "Deferred body mismatch")
        proof = dict(proof, page_text=obj["page_text"], sparse_pages=obj["sparse_pages"])
    else:
        with ZipFile(BytesIO(raw)) as z:
            check(len(z.namelist()) == len(set(z.namelist())) and
                  0 < z.getinfo("original.pdf").file_size <= MAX_BYTES, "Invalid archive")
            obj = json.loads(z.read("receipt.json"))
            item = obj["row"]
            body = z.read("original.pdf")
            check(obj["schema"] == VERSION and obj["forecast_credit"] is obj["assessed"] is False
                  and key == request_key(item) and item["attachment"]
                  and attachment(item["url"]) == item["attachment"]
                  and body.startswith(b"%PDF-") and len(body) == obj["bytes"]
                  and digest(body) == obj["sha256"], "Receipt verification")
            if obj["text_deferred"]:
                check(suffix == ".source.zip", "Incorrect deferred storage")
                store.sources[key] = obj
                return
            check(suffix == ".zip", "Incorrect original storage")
            proof = dict(obj, page_text=json.loads(z.read("page_text.json")))
    notice = proof["row"]["news"]
    previous = store.proofs.get(notice)
    if notice in store.proofs and previous != proof:
        store.proofs[notice] = None
    else:
        store.proofs[notice] = proof


def finish(directory, day, store, deadline, prepared):
    from titan.ingest.filing_archive import request_key
    folder = Path(directory).parents[4] / "processed"
    path = folder / "sop_v3_latest_session_digest.json"
    if not path.is_file():
        return None
    from titan.pipeline.handoff import read_pair
    raw = path.read_bytes()
    mode = {"ingest-eod":"EVENING_DISCOVERY","ingest-morning":"MORNING_SCAN"}.get(
        Path(directory).parents[2].name)
    doc = read_pair(folder, session=day, mode=mode, as_of=instant(prepared))
    check(json.loads(raw) == doc, "Digest changed during handoff")
    run = doc["run_metadata"]
    check(mode and run["mode"] == mode and run["session_date"] == day and
          instant(run["completion_time_ist"]) <= instant(prepared), "Worker and digest differ")
    if not run["is_trading_day"] or not doc.get("triage_summary", {}).get("pending_items"):
        return None
    technical = doc.get("technical_assessments", {}).get("rows", [])
    seeds = [review_seed(folder, prepared)]
    # A saved post-publication receipt is an input only for exact notice matches.
    receipts = sorted((k for k in store.files if re.fullmatch(
        r"research-\d{8}T\d{12}-[a-f0-9]{64}\.json", k)), reverse=True)
    for name in receipts[:2]:
        if time.monotonic() + 20 >= deadline:
            break
        old = store.read(name)
        check(name.endswith("-"+digest(old)+".json"), "Prior research checksum")
        seeds.append(json.loads(old))
    seen = {r["notice"] for s in seeds if s and instant(s["prepared"]) <= instant(prepared)
            for r in s["filings"] if r["status"] != "Pending"}
    ann = notice_map(doc)
    # Old verified, non-deferred sources can predate this worker. Never fetch PDFs again.
    for q in doc["triage_summary"]["pending_items"]:
        if time.monotonic()+20 >= deadline:
            break
        if q["source"] != "BSE_ANNOUNCEMENTS" or not q["attachment"]:
            continue
        k = q["source_record_id"].lower()
        if not ann.get(k) or k in store.proofs or k in seen:
            continue
        key = request_key(dict(news=k,code=ann[k]["scrip_code"],attachment=q["attachment"]))
        if key+".zip" in store.files:
            store.read(key+".zip")
        elif key+".source.zip" in store.files and key+".text.json" in store.files:
            if key not in store.sources:
                store.read(key+".source.zip")
            store.read(key+".text.json")
    check(not getattr(store, "invalid_reviews", False), "Unverified archive source")
    from titan.ingest.filing_archive import stamp
    prepared = stamp()
    obj = join(doc, technical, prepared, seeds=seeds, proofs=store.proofs)
    obj["source_digest_sha256"] = digest(raw)
    data = encode(obj)
    name = "research-"+instant(prepared).strftime("%Y%m%dT%H%M%S%f")+"-"+digest(data)+".json"
    check(time.monotonic()+6 < deadline, "Insufficient time for receipt readback")
    store.put(name, data)
    return dict(summary(obj), name=name, sha256=digest(data))
