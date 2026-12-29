"""SOP V3 outcome review. Carry evidence and pending questions, never issue calls."""
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256
import json
import logging
import re
from types import SimpleNamespace

from titan.common.calendar_gate import IST, previous_trading_day
from titan.pipeline.bse_triage import classify_bse_notice
from titan.pipeline.queue_integrity import canonical_hash, object_pairs
from titan.pipeline.review_contract import validate_continuity, warning_rows
from titan.schemas.sop_v3_models import PendingItem, UniqueItemAccounting

LOG = logging.getLogger(__name__)
FIELDS = ("news_id", "scrip_code", "news_dt", "company_name", "subject", "attachment")
NEGATIVE = ("Unavailable", "Constrained")


def require(ok):
    if not ok:
        raise ValueError("Unverified review continuity")


def parse(raw):
    return json.loads(raw, object_pairs_hook=object_pairs)


def morning(folder, storage, history, session, cutoff, *, worker_pin=None):
    """Require the actual indexed morning freeze AND the matching synced publication."""
    from titan.pipeline.reviewer_input import validate
    proof = parse((folder / "sop_v3_publication_receipt.json").read_bytes())
    run = proof["run"]
    stem = run["artifact_basename"]
    prefix = f"TITAN_V3.0_{session}_MORNING_SCAN_"
    require(run["mode"] == "MORNING_SCAN" and run["session_date"] == session
            and stem == prefix + run["run_id"] and re.fullmatch(r"[A-Za-z0-9-]+", run["run_id"]))
    records = [r for r in history.freeze_records if r.artifact_basename.startswith(prefix)]
    require(not any(s.startswith(prefix) for s in history.unindexed + history.unknown_json))
    matches = [r for r in records if r.artifact_basename == stem]
    require(len(matches) == 1)
    parent = matches[0]
    require(parent.durably_frozen and parent.json_file_id and parent.json_sha256 == proof["frozen_sha256"])
    require(all(r is parent or datetime.fromisoformat(r.verified_at_ist)
                < datetime.fromisoformat(parent.verified_at_ist) for r in records))
    item = storage.client.find_file(storage.folder_id, stem + ".freeze_receipt.json", require_unique=True)
    seal = storage.client.download_bytes(item["id"])
    require(parse(seal)["json_file_id"] == parent.json_file_id)
    raw = storage.client.download_bytes(parent.json_file_id)
    validate(folder, report=raw, freeze=seal, expected_run=run["run_id"],
             revision=proof["revision_sha256"], session=session, mode="MORNING_SCAN", as_of=cutoff)
    data = (folder / "sop_v3_latest_session_digest.json").read_bytes()
    doc = parse(data)
    recall = parse((folder / "sop_v3_recall_summary.json").read_bytes())
    require(canonical_hash(doc) == proof["revision_sha256"] and
            canonical_hash(recall) == proof["handoff"]["recall_sha256"])
    require(canonical_hash(parse((folder / "sop_v3_publication_receipt.json").read_bytes()))
            == canonical_hash(proof))
    # A missing worker proof is a separate hold. Do not invalidate or replace
    # the verified parent, or infer a worker from a date and folder listing.
    if worker_pin is not None and isinstance(proof.get("filing_evidence"), dict):
        worker_pin.update(proof["filing_evidence"])
    return doc, recall, sha256(data).hexdigest()


def worker_record(raw, digest_hash, doc, cutoff):
    """Read-only observation. Never turn the research worker into a decision writer."""
    from titan.pipeline.research_ledger import stable_id
    row = parse(raw)
    run = doc["run_metadata"]["run_id"]
    require(row["version"] == "TITAN_RESEARCH_JOIN_1" and row["source_digest_sha256"] == digest_hash
            and row["parent"] == run and row["original_preserved"] is True
            and row["trade_clearance"] is row["forecast_credit"] is False and row["decisions_issued"] == 0
            and datetime.fromisoformat(doc["generated_at_ist"]) <= datetime.fromisoformat(row["prepared"]) <= cutoff)
    pending = doc["triage_summary"]["pending_items"]
    records = {v["decision_id"]: v for v in row["rows"]}
    require(len(records) == len(pending) == len(row["rows"]))
    for p in pending:
        v = records[p["decision_id"]]
        require(v["event_id"] == p["event_id"] and v["research_key"] == stable_id(run, p)
                and v["trade_clearance"] is v["forecast_credit"] is False
                and v["status"] in ("Pending", "Routine", "Assessed"))
    values = {k: v["status"] for k, v in records.items()}
    require(dict(Counter(values.values())) == row["counts"])
    filing = row.get("filing_status")
    if filing is not None:
        require(filing["day"] == doc["run_metadata"]["session_date"]
                and filing["forecast_credit"] is filing["assessment_complete"] is False
                and filing["pending_downloads"] == len(filing["missing_by_key"])
                and datetime.fromisoformat(filing["finished"]) <= datetime.fromisoformat(row["prepared"]))
    return dict(status="VERIFIED_RESEARCH_ONLY", sha256=sha256(raw).hexdigest(),
                filing_status=filing or {"status":"SEPARATE_RECEIPT_REQUIRED"},
                prepared=row["prepared"], counts=row["counts"], by_decision=values)


def latest_worker(client, doc, digest_hash, cutoff, *, pin=None):
    """Replay the named morning worker once, including its capture and status.

    A different same-day receipt is neither evidence of this worker nor a
    reason to discard a uniquely pinned one. No fallback to loose receipts.
    """
    if not pin or not pin.get("worker", {}).get("research_file"):
        return dict(status="UNVERIFIED", reason="NO_WORKER_RECEIPT")
    from titan.ingest import filing_archive as archive
    from titan.pipeline.filing_publication import result, scope

    run = doc["run_metadata"]
    day = cutoff.astimezone(IST).date().isoformat()
    require(run["mode"] == "MORNING_SCAN" and run["session_date"] == day
            and run["is_trading_day"] is True and pin["status"] == "VERIFIED_FILING_INPUTS"
            and pin["source_digest_sha256"] == digest_hash and pin["run_id"] == run["run_id"]
            and pin["trade_clearance"] is pin["forecast_credit"] is pin["assessment_complete"] is False)
    expected = scope(doc)
    listed = sum(bool(v) for v in expected.values())
    require(pin["scope_sha256"] == archive.checksum(archive.pack(expected))
            and re.fullmatch(r"[a-f0-9]{64}", pin["inventory_sha256"])
            and (pin["notices"], pin["listed"], pin["inline_only"])
            == (len(expected), listed, len(expected) - listed))
    worker = pin["worker"]
    ref = dict(status=worker["status_file"], status_hash=worker["status_sha256"],
               research=worker["research_file"], research_hash=worker["research"]["sha256"],
               digest=digest_hash)
    stamp = day.replace("-", "")
    require(re.fullmatch("status-" + stamp + r"[0-9]{12}[.]json", ref["status"])
            and re.fullmatch("research-" + stamp + r"T[0-9]{12}-[a-f0-9]{64}[.]json", ref["research"]))
    folder = client.root_folder_id
    for part in ("filing_evidence", "bse_v1"):
        matches = [v["id"] for v in client.list_folders(folder) if v["name"] == part]
        require(len(matches) == 1)
        folder = matches[0]
    generated = datetime.fromisoformat(doc["generated_at_ist"])
    stored = {}
    for name in (ref["status"], ref["status"].replace("status-", "plan-", 1), ref["research"]):
        item = client.find_file(folder, name, require_unique=True)
        require(item and generated <= datetime.fromisoformat(item["modifiedTime"]) <= cutoff)
        stored[name] = item
    require(len({v["id"] for v in stored.values()}) == len(stored))
    # Reuse the publisher's identity, checksum, timing, capture, transport
    # and exact queue checks. Compare the entire result with the saved pin.
    status_id = stored[ref["status"]]["id"]
    status_raw = client.download_bytes(status_id)

    def read(ident):
        return status_raw if ident == status_id else client.download_bytes(ident)

    checked = result(SimpleNamespace(download_bytes=read), stored, ref, doc, expected,
                     digest_hash, generated, cutoff)
    require(canonical_hash(checked) == canonical_hash(worker))
    return dict(checked["research"], filing_status=parse(status_raw))


def identify(row):
    return tuple(str(row.get(k) or "").strip() for k in FIELDS)


def notice(raw):
    def value(*keys):
        return next((str(raw[k]).strip() for k in keys if raw.get(k)), "")
    return dict(news_id=value("NEWSID"), scrip_code=value("SCRIP_CD"),
                news_dt=value("DissemDT", "NEWS_DT", "DT_TM"), company_name=value("SLONGNAME"),
                subject=value("NEWSSUB", "HEADLINE"), attachment=value("ATTACHMENTNAME"))


def listing(x):
    return tuple(x.get(k) or "" for k in ("exchange", "ticker", "series", "isin"))


def prior_context(doc, recall):
    rows = doc["incoming_evidence"]["bse_announcements"]["rows"]
    old = {r["news_id"]: r for r in rows}
    require(len(old) == len(rows) and all(old))
    options = defaultdict(set)
    for r in rows:
        key = r["scrip_code"], r["company_name"]
        if all(key):
            options[key].add(listing(r))
    prices = doc["run_metadata"].get("price_session") or {}
    day = previous_trading_day(doc["run_metadata"]["session_date"])
    verified = prices.get("expected") == day and prices.get("gaps") == [] and all(
        prices.get(k) == [day] for k in ("nse_equity", "bse_equity", "nse_indices"))
    validate_continuity(doc)
    warnings = list(warning_rows([doc, recall]))
    meta = dict(parent=doc["run_metadata"]["run_id"], revision=canonical_hash(doc),
                inherited_open_warnings=warnings, inherited_warning_count=len(warnings),
                inherited_warning_sha256=canonical_hash(warnings),
                question_ledger_status=doc.get("question_continuity", {}).get("status", "UNVERIFIED"),
                prior_price_session=day if verified else None,
                prior_sector_map=doc.get("sector_map_coverage", {}),
                prior_memberships=doc.get("index_memberships", {}),
                prior_question_scope=doc.get("carried_question_scope", {}))
    follow = doc.get("research_follow_up", {}).get("review", {}).get("history", {})
    meta["prior_questions"] = follow.get("items", [])
    meta["prior_question_state"] = follow.get("status", "UNVERIFIED")
    meta["prior_attachment_gaps"] = follow.get("primary", {}).get("missing_or_ambiguous_archives", [])
    # Preserve issuer-level questions separately. A new notice for the same issuer
    # does not answer an earlier question or inherit its description.
    meta["prior_evidence_issues"] = follow.get("primary", {}).get("issues", [])
    return old, options, meta


def build(raw_rows, run_id, cutoff, doc=None, recall=None, worker=None):
    old, options, meta = prior_context(doc, recall) if doc else ({}, {}, {})
    history = doc and doc.get("bse_delivery_history")
    if history:
        from titan.pipeline.bse_delivery import decode_history, export
        try:
            recent = decode_history(history, cutoff)
            require(all(day < doc["run_metadata"]["session_date"] for day in recent))
            # No new session, signal, or settlement inference. Carry quantities
            # only, leaving morning coverage and matches with the original.
            if recent:
                meta["_prior_delivery"] = export(dict(recent=recent, status={}, errors=[], seed_sha256=None))
        except (ValueError, KeyError, TypeError, OSError, EOFError, AttributeError):
            meta["prior_delivery_issue"] = "Unverified morning history"
    original = doc["triage_summary"]["pending_items"] if doc else []
    pending = [PendingItem.model_validate(p) for p in original]
    require(canonical_hash([p.model_dump(mode="json") for p in pending]) == canonical_hash(original))
    parent_ids = {p.source_record_id: p for p in pending if p.source == "BSE_ANNOUNCEMENTS"}
    require(len(parent_ids) == sum(p.source == "BSE_ANNOUNCEMENTS" for p in pending))
    require(all(k in old and old[k]["attachment"] == p.attachment for k, p in parent_ids.items()))
    seen, mapping, conflicts, references = {}, {}, [], {}
    candidates = {}
    for raw in raw_rows:
        fields = notice(raw)
        key = fields["news_id"]
        token = identify(fields)
        require(key and (key not in seen or token == seen[key]))
        if key in seen:
            continue
        seen[key] = token
        try:
            instant = datetime.fromisoformat(fields["news_dt"])
            if instant.tzinfo is None:
                instant = instant.replace(tzinfo=IST)
            valid_time = instant <= cutoff
        except ValueError:
            valid_time = False
        prior = old.get(key)
        same = prior and token == identify(prior)
        code, company = fields["scrip_code"], fields["company_name"]
        choices = options.get((code, company), set())
        ref = listing(prior) if same else None
        if valid_time and not prior and len(choices) == 1 and all(next(iter(choices))):
            candidates[key] = next(iter(choices))
        if (prior and not same) or not valid_time:
            conflicts.append(key)
            ref = None
        if ref and all(ref) and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", ref[-1]):
            references[key] = dict(zip(("exchange", "ticker", "series", "isin"), ref))
        if same and valid_time and key in parent_ids:
            mapping[key] = parent_ids[key].decision_id
            continue
        # A changed notice remains a separate, open event. Never transfer its old answer.
        fingerprint = canonical_hash(token)[:32]
        reason, question, relevance, priority = classify_bse_notice(raw)
        label = fields["subject"] or "Exchange notice " + key
        security = references.get(key) or dict(exchange="BSE", ticker=code, series="", isin="")
        task = PendingItem(
            pending_id="PEND-PM-" + fingerprint, decision_id="DEC-" + run_id + "-" + fingerprint,
            event_id="EV-PM-" + fingerprint, source="BSE_ANNOUNCEMENTS", source_record_id=key,
            public_time=fields["news_dt"] or "Unknown", attachment=fields["attachment"],
            security=dict(issuer_name=company or code, **security), event_summary=label,
            research_priority="Priority" if priority else "Standard",
            exact_unanswered_question=question or f"Does the original notice {key} contain any material change?",
            why_it_matters=relevance or "A procedural heading alone cannot establish the filing's scope.",
            next_checkpoint="Check the original document and current listing at the next evidence review.")
        pending.append(task)
        mapping[key] = task.decision_id
    require(len(set(v.decision_id for v in pending)) == len(set(v.pending_id for v in pending)) == len(pending))
    n = len(pending)
    triage = SimpleNamespace(pending_items=pending, routine_items=[], headline_decisions=[], flagged_decisions=[],
               developing_restriction_items=[], rejected_thesis_items=[], momentum_scan=None,
               accounting=UniqueItemAccounting(raw_items=len(original)+len(raw_rows), unique_items=n,
                 routine_items=0, assessed_items=0, pending_items=n, candidate_signals_separate=0))
    meta.update(status="PARENT_VERIFIED" if doc else "PARENT_UNVERIFIED", inherited=len(original),
                parent_queue_sha256=canonical_hash(original), added=n-len(original), by_notice=mapping,
                conflicts=conflicts, candidate_listings_for_recheck=candidates,
                worker=worker or {"status":"UNVERIFIED"},
                access_clearance=False, forecast_credit=False)
    return triage, (meta, references, old)


def prepare(folder, storage, history, staged, session, cutoff, run_id):
    doc = recall = worker = None
    if history is not None:
        try:
            pin = {}
            doc, recall, digest_hash = morning(folder, storage, history, session, cutoff, worker_pin=pin)
        except Exception as exc:
            LOG.warning("Morning publication held: %s", type(exc).__name__)
        else:
            # A missing worker must not invalidate a separately verified morning parent.
            try:
                worker = latest_worker(storage.client, doc, digest_hash, cutoff, pin=pin)
            except Exception as exc:
                LOG.warning("Worker receipt held: %s", type(exc).__name__)
                worker = dict(status="UNVERIFIED", reason="WORKER_VERIFICATION_FAILED",
                              error_type=type(exc).__name__)
    # If a synced publication cannot be matched, the frozen index still supplies
    # a separately pinned pending inventory. No identity, price or access reuse.
    raw = staged.bse_announcements if staged else []
    triage, state = build(raw, run_id, cutoff, doc, recall, worker)
    if history is not None and doc is None:
        prefix = f"TITAN_V3.0_{session}_MORNING_SCAN_"
        selected = [r for r in history.freeze_records if r.artifact_basename.startswith(prefix)]
        if len(selected) == 1:
            parent = selected[0]
            if parent.durably_frozen and parent.json_file_id and datetime.fromisoformat(parent.verified_at_ist) <= cutoff:
                payload = storage.client.download_bytes(parent.json_file_id)
                require(sha256(payload).hexdigest() == parent.json_sha256)
                frozen = parse(payload)
                require(frozen["mode"] == "MORNING_SCAN" and frozen["calendar_gate"]["session_date"] == session
                        and frozen["freeze_record"]["artifact_basename"] == parent.artifact_basename)
                holds = frozen["pending_items"]
                require(len(holds) == frozen["accounting"]["pending_items"])
                # Keep this unjoined inventory outside the local count. It may overlap current events.
                state[0].update(frozen_only_pending=holds, frozen_only_sha256=parent.json_sha256)
    return triage, state


def attach(doc, state, acquisition):
    meta, refs, previous = state
    if "_prior_delivery" in meta:
        meta = dict(meta)
        doc["bse_delivery_history"] = meta.pop("_prior_delivery")
    current = doc["incoming_evidence"]["bse_announcements"]
    current["acquisition"] = acquisition or {"status":"UNVERIFIED"}
    conflicts = set(meta["conflicts"])
    for row in current["rows"]:
        key = row["news_id"]
        ref, old = refs.get(key), previous.get(key)
        row["review_decision_id"] = meta["by_notice"][key]
        if old and key not in conflicts and identify(row) == identify(old):
            row["prior_access_label"] = old["access_label"]
            if old["access_label"] in NEGATIVE:
                if row["access_label"] != "Unavailable":
                    row["access_label"] = old["access_label"]
        if ref:
            if not old or identify(row) != identify(old):
                conflicts.add(key)
                continue
            if row.get("isin") and listing(row) != listing(ref):
                conflicts.add(key)
                continue
            if not row.get("isin"):
                row.update(ref, symbol=ref["ticker"] if ref["exchange"] == "NSE" else "",
                           symbol_match="MORNING_REFERENCE_ONLY")
            row["reference_parent"] = meta["parent"]
    meta["conflicts"] = sorted(conflicts)
    doc["postmarket_continuity"] = meta
    if not doc["sector_map_coverage"].get("mapped_symbols") and meta.get("prior_sector_map"):
        doc["sector_map_coverage"] = dict(meta["prior_sector_map"], basis="MORNING_REFERENCE_ONLY",
                                         parent=meta["parent"])
        doc["index_memberships"] = meta["prior_memberships"]
    run = doc["run_metadata"]
    prices = run.get("price_session") or {}
    day = run["session_date"]
    verified = prices.get("gaps") == [] and all(prices.get(k) == [day] for k in
                                                ("nse_equity", "bse_equity", "nse_indices"))
    run["price_evidence"] = dict(target=day, current_session_verified=verified,
                                 reference=day if verified else meta.get("prior_price_session"))
    validate_inventory(doc)


def validate_inventory(doc):
    if "handoff" in doc:
        validate_continuity(doc)
    meta = doc["postmarket_continuity"]
    q = doc["triage_summary"]["pending_items"]
    n = meta["inherited"]
    require(type(n) is int and 0 <= n <= len(q) and len(q) == n + meta["added"]
            and canonical_hash(q[:n]) == meta["parent_queue_sha256"])
    ids = {p["decision_id"]: p for p in q}
    rows = doc["incoming_evidence"]["bse_announcements"]["rows"]
    require(len(rows) == len(meta["by_notice"]) == len(set(r["news_id"] for r in rows)))
    for row in rows:
        key = row["news_id"]
        ref = meta["by_notice"][key]
        require(row["review_decision_id"] == ref and ref in ids and ids[ref]["source_record_id"] == key
                and ids[ref]["attachment"] == row["attachment"])
        if row.get("reference_parent"):
            require(row["reference_parent"] == meta["parent"] and
                    listing(ids[ref]["security"]) == listing(row))
        if row.get("prior_access_label") in NEGATIVE:
            require(row["access_label"] in NEGATIVE and
                    (row["prior_access_label"] != "Unavailable" or row["access_label"] == "Unavailable"))
