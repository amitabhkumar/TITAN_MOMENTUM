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


def reusable_keys(seeds, prepared, run):
    """Index eligible research only. The final join still enforces conflicts and body hashes."""
    kept = {}
    for seed in seeds:
        if not seed or instant(seed["prepared"]) > instant(prepared):
            continue
        for row in seed["filings"]:
            if row.get("status") not in ("Routine", "Assessed"):
                continue
            if seed["parent"] != run and (row.get("linked_reply") or row.get("event_group")):
                continue
            binding = row.get("binding")
            if binding:
                kept[binding] = row
    return kept


def verified_match(q, ann, prior):
    """Do not suppress a saved body read merely because a prior answer exists."""
    from titan.pipeline.consolidation import identity, link
    row = prior.get(identity(q, ann))
    if not row:
        return False
    try:
        return (ann[row["notice"]]["isin"] == row["isin"]
                and row["binding"] == link(q, row, ann)["binding"])
    except (KeyError, ValueError, TypeError):
        return False


def needs_research_join(doc):
    """A closure can have fresh disclosures. Use the same calendar proof on both paths."""
    run = doc["run_metadata"]
    check(type(run["is_trading_day"]) is bool, "Missing trading session state")
    if run["mode"] == "EVENING_DISCOVERY" and (not run["is_trading_day"] or "market_closure" in run):
        from titan.pipeline.preliminary import _closed_evening
        _closed_evening(doc, dict(session=run["session_date"], target=doc["handoff"]["target"],
                                  cutoff=run["cutoff_time_ist"]))
        check(doc.get("technical_assessments", {}).get("rows", []) == [],
              "Closure cannot issue fresh technical assessments")
    elif not run["is_trading_day"]:
        return False
    return bool(doc["triage_summary"]["pending_items"])


def finish(directory, day, store, deadline, prepared):
    from titan.ingest.filing_archive import request_key
    folder = Path(directory).parents[4] / "processed"
    path = folder / "sop_v3_latest_session_digest.json"
    if not path.is_file():
        return None
    from titan.pipeline.handoff import read_pair
    raw = path.read_bytes()
    expected = getattr(store, "source_digest_sha256", None)
    if expected is not None:
        check(digest(raw) == expected, "Collector input changed before research")
    mode = {"ingest-eod":"EVENING_DISCOVERY","ingest-morning":"MORNING_SCAN"}.get(
        Path(directory).parents[2].name)
    doc = read_pair(folder, session=day, mode=mode, as_of=instant(prepared))
    check(json.loads(raw) == doc, "Digest changed during handoff")
    run = doc["run_metadata"]
    check(mode and run["mode"] == mode and run["session_date"] == day and
          instant(run["completion_time_ist"]) <= instant(prepared), "Worker and digest differ")
    transport = getattr(store, "transport", None)
    held = transport and transport.get("withheld_sha256")
    if not needs_research_join(doc):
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
    # A notice ID is not an assessment key. In particular the live
    # question or security can change while the news ID stays the same.
    reusable = reusable_keys(seeds, prepared, run["run_id"])
    ann = notice_map(doc)
    # Old verified, non-deferred sources can predate this worker. Never fetch PDFs again.
    groups = []
    for q in doc["triage_summary"]["pending_items"]:
        if time.monotonic()+20 >= deadline:
            break
        if q["source"] != "BSE_ANNOUNCEMENTS" or not q["attachment"]:
            continue
        k = q["source_record_id"].lower()
        if not ann.get(k) or k in store.proofs:
            continue
        if verified_match(q, ann, reusable):
            continue
        key = request_key(dict(news=k,code=ann[k]["scrip_code"],attachment=q["attachment"]))
        if key+".zip" in store.files:
            groups.append([key+".zip"])
        elif key+".source.zip" in store.files and key+".text.json" in store.files:
            groups.append(([] if key in store.sources else [key+".source.zip"]) + [key+".text.json"])
    read_groups(store, groups, deadline)
    check(not getattr(store, "invalid_reviews", False), "Unverified archive source")
    from titan.ingest.filing_archive import stamp
    prepared = stamp()
    if not run["is_trading_day"]:
        check(instant(doc["generated_at_ist"]) <= instant(prepared) <= instant(run["cutoff_time_ist"]),
              "Closure research outside this scan")
    obj = join(doc, technical, prepared, seeds=seeds, proofs=store.proofs)
    obj["source_digest_sha256"] = digest(raw)
    if transport:
        obj["filing_status"] = transport
    if held:
        check(transport["publishable"] is False and transport["day"] == day
              and re.fullmatch("[a-f0-9]{64}", held), "Foreign hold")
        obj.update(publishable=False, watermark_advance=False, withheld_sha256=held)
    data = encode(obj)
    name = "research-"+instant(prepared).strftime("%Y%m%dT%H%M%S%f")+"-"+digest(data)+".json"
    check(time.monotonic()+6 < deadline, "Insufficient time for receipt readback")
    store.put(name, data)
    return dict(summary(obj), name=name, sha256=digest(data))

def read_groups(store, groups, deadline):
    """Read existing Drive objects in pairs. Consume each original before its text.
    Do not share HTTP transports, mutate evidence in threads or contact the exchange.
    """
    if not groups:
        return
    from concurrent.futures import ThreadPoolExecutor
    from threading import local
    from titan.storage.gdrive import GoogleDriveClient, GDriveConfig, build_drive_service
    cfg = GDriveConfig.from_env() if type(getattr(store, "drive", None)) is GoogleDriveClient else None
    if not cfg or cfg.root_folder_id != store.drive.root_folder_id:
        for group in groups:
            if time.monotonic() + 20 >= deadline:
                break
            for key in group:
                store.read(key)
        return
    workers = local()

    def fetch(group):
        if not hasattr(workers, "drive"):
            workers.drive = GoogleDriveClient(build_drive_service(cfg), cfg.root_folder_id)
        return [(key, workers.drive.download_bytes(store.files[key]["id"])) for key in group]

    worst = 0
    with ThreadPoolExecutor(max_workers=2) as pool:
        for pos in range(0, len(groups), 2):
            start = time.monotonic()
            if start + max(20, 12 + worst) >= deadline:
                break
            batch = [pool.submit(fetch, group) for group in groups[pos:pos+2]]
            for result in batch:
                for key, data in result.result():
                    store.accept(key, data)
            worst = max(worst, time.monotonic() - start)
