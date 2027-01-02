"""Portable, read-only consumer of a pinned research publication. Standard library only."""
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import re

IST = timezone(timedelta(hours=5, minutes=30))
MODES = ("EVENING_DISCOVERY", "MORNING_SCAN", "POST_MARKET_REVIEW", "WEEKLY_REVIEW")


def require(valid):
    if not valid:
        raise ValueError("Review evidence does not match the selected publication")


def pairs(items):
    result = dict(items)
    require(len(result) == len(items))
    return result


def parse(raw):
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=lambda _: require(False))


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                             separators=(",", ":")).encode()).hexdigest()


def checked_carry(source):
    """Preserve all rows, including repeated warnings. Counts never replace identities."""
    warnings = source.get("open_warnings", [])
    pending = source.get("pending_work", [])
    require(isinstance(warnings, list) and isinstance(pending, list))
    for key, rows in (("open_warnings_count", warnings), ("pending_total_count", pending)):
        count = source.get(key, len(rows))
        require(type(count) is int and count == len(rows))
    keys = []
    for row in pending:
        require(isinstance(row, dict) and all(isinstance(row.get(k), str) and row[k].strip()
                for k in ("event_id", "symbol", "question", "next_checkpoint")))
        keys.append((row["event_id"], row["symbol"], row.get("target_session")))
    require(len(keys) == len(set(keys)))
    require(all(isinstance(w, (str, dict)) and w for w in warnings))
    return dict(open_warnings=warnings, pending_work=pending,
                open_warnings_count=len(warnings), pending_total_count=len(pending))


def restore_context(parent_bytes, *, expected_sha256, source_id, carry):
    """Recover omissions from an independently pinned parent, never merge unrelated lineages."""
    require(sha256(parent_bytes).hexdigest() == expected_sha256)
    parent = parse(parent_bytes)
    require(source_id and carry.get("last_run_file_id") == source_id)
    require(carry.get("last_run_file") == parent["run_id"] + ".json")
    full = checked_carry(parent)
    for field in ("open_warnings_count", "pending_total_count"):
        require(type(carry[field]) is int and full[field] == carry[field])
    provided = [v["warning"] for v in carry["open_warnings"]]
    require(provided == full["open_warnings"][:len(provided)])
    for row in carry.get("pending_work", []):
        require(row in full["pending_work"])
    return dict(full, missing_warnings=len(full["open_warnings"]) - len(provided),
                parent_sha256=expected_sha256, source_id=source_id, research_only=True,
                trade_clearance=False, forecast_credit=False)


def question_inventory(ledger, cutoff):
    """Expose one warning per unresolved verified ledger row outside the current queue.

    The source is the private ledger read by load_questions, never another digest,
    a supplement, a new notice or an estimate of unresolved work.
    """
    if ledger.get("status") != "LOADED":
        return dict(status=ledger["status"], reason=ledger.get("reason"),
                    pending=None, blocks_completion=True)
    primary = ledger["primary"]
    resolved = primary["resolved"]
    rows = [dict(q) for q in ledger["questions"] if q["id"] not in resolved]
    result = dict(status="LOADED", ledger_sha256=ledger["sha256"],
                  parent_sha256=ledger["parent_sha256"], recorded_at=ledger["recorded_at"],
                  published=ledger["published"], input_count=len(ledger["questions"]),
                  primary_status=primary["status"],
                  resolved_sources={k: v["source_sha256"] for k, v in resolved.items()},
                  pending=len(rows), pending_sha256=digest(rows), inherited_open_warnings=rows,
                  trade_clearance=False, forecast_credit=False)
    require(all(k == v["id"] for k, v in resolved.items()))
    require(not set(resolved).intersection(primary["issues"]))
    require(set(resolved) <= {q["id"] for q in ledger["questions"]})
    _check_questions(result, cutoff)
    return result


def _check_questions(state, cutoff):
    if state["status"] != "LOADED":
        require(state["pending"] is None and state["blocks_completion"] is True
                and "inherited_open_warnings" not in state)
        return
    rows = state["inherited_open_warnings"]
    resolved = state["resolved_sources"]
    require(isinstance(rows, list) and type(state["pending"]) is int and
            state["pending"] == len(rows) and digest(rows) == state["pending_sha256"])
    require(type(state["input_count"]) is int and len(rows) + len(resolved) == state["input_count"])
    require(state["trade_clearance"] is state["forecast_credit"] is False)
    require(not resolved or state["primary_status"] == "CHECKED")
    require(all(re.fullmatch("[0-9a-f]{64}", h) for h in
                (state["ledger_sha256"], state["parent_sha256"], *resolved.values())))
    recorded, published = (datetime.fromisoformat(state[k]) for k in ("recorded_at", "published"))
    require(recorded.utcoffset() is not None and published.utcoffset() is not None
            and cutoff.utcoffset() is not None and recorded <= published <= cutoff)
    seen = set(resolved)
    for row in rows:
        require(set(row) == {"id", "isin", "ticker", "kind", "source", "question", "required"})
        require(all(type(v) is str and v.strip() and len(v) <= 4096 for v in row.values()))
        require(row["id"] not in seen and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", row["isin"])
                and row["kind"] in ("Issuer", "Ownership", "Settlement"))
        seen.add(row["id"])


def validate_continuity(doc):
    """Recheck warning counts and identities at publication and on readback."""
    state = doc.get("question_continuity")
    post = doc.get("postmarket_continuity", {})
    if "inherited_warning_sha256" in post:
        rows = post["inherited_open_warnings"]
        require(isinstance(rows, list) and len(rows) == post["inherited_warning_count"]
                and digest(rows) == post["inherited_warning_sha256"])
        require(not (post.get("question_ledger_status") == "LOADED" and state is not None))
    # Pre-existing frozen publications use the original binding with no inventory.
    if state is None:
        return
    _check_questions(state, datetime.fromisoformat(doc["handoff"]["observed"]))
    history = doc.get("research_follow_up", {}).get("review", {}).get("history", {})
    if history.get("status") == "LOADED":
        require(state["status"] == "LOADED" and state["ledger_sha256"] == history["sha256"]
                and state["input_count"] == history["input_count"] and state["pending"] == history["pending"]
                and state["inherited_open_warnings"] == history["items"])
        require(state["resolved_sources"] == {k: v["source_sha256"]
                                             for k, v in history["primary"]["resolved"].items()})
    scope = doc.get("carried_question_scope", {})
    if scope.get("status") == "CHECKED":
        require(scope["ledger_sha256"] == state["ledger_sha256"] and scope["pending"] == state["pending"]
                and scope["evidence_resolved"] == sorted(state["resolved_sources"])
                and [x["id"] for x in scope["decisions"]] == [x["id"] for x in state["inherited_open_warnings"]])
    prior = doc["triage_summary"].get("parent_research", {})
    diagnostic = prior.get("review_diagnostic", {})
    if "parent_pending_count" in diagnostic:
        carried = [p["pending_id"] for p in prior["carried_open"]]
        answers = prior.get("assessments", {})
        require(len(set(carried)) == len(carried) and not set(carried).intersection(answers)
                and len(carried) + len(answers) == diagnostic["parent_pending_count"])
        require(not answers or prior["status"] == "INTEGRATED")
        register = doc.get("review_register", {})
        if register.get("status") == "INDEXED":
            require(sorted(carried) == sorted(r["parent"] for r in register["records"] if "parent" in r))


def warning_rows(obj):
    if isinstance(obj, dict):
        for k, value in obj.items():
            if k in ("inherited_open_warnings", "open_warnings", "warnings") and isinstance(value, list):
                yield from value
            else:
                yield from warning_rows(value)
    elif isinstance(obj, list):
        for item in obj:
            yield from warning_rows(item)


def binding(doc, recall, price_session):
    run = doc["run_metadata"]
    meta = doc["handoff"]
    tri = doc["triage_summary"]
    queue = tri["pending_items"]
    require(run["mode"] in MODES and run["run_id"] and isinstance(queue, list))
    require(tri["accounting"]["pending_items"] == len(queue))
    for key in ("pending_id", "decision_id"):
        ids = [r[key] for r in queue]
        require(all(isinstance(x, str) and x.strip() for x in ids) and len(set(ids)) == len(ids))
    if "carry_forward" in doc:
        checked_carry(doc["carry_forward"])
    if run["mode"] == "POST_MARKET_REVIEW" and "price_evidence" in run:
        evidence = run["price_evidence"]
        require(evidence["target"] == run["session_date"])
        price_session = evidence["reference"]
        if evidence["current_session_verified"]:
            require(price_session == run["session_date"] and run["price_session"]["gaps"] == []
                    and all(run["price_session"][k] == [price_session] for k in
                            ("nse_equity", "bse_equity", "nse_indices")))
        else:
            require(price_session is None or price_session < run["session_date"])
    validate_continuity(doc)
    warnings = list(warning_rows([doc, recall]))
    return dict(schema="TITAN_REVIEW_1", run_id=run["run_id"], session=run["session_date"],
                mode=run["mode"], target=meta["target"], price_session=price_session,
                revision=digest(doc), recall=digest(recall), warnings=len(warnings),
                warnings_sha256=digest(warnings), pending=len(queue), queue_sha256=digest(queue),
                research_only=True, trade_clearance=False, forecast_credit=False)


def calendar_scope(*, mode, session, target, price_session, review_day, last_close,
                   next_session, closed):
    """A holiday may inherit prices. It cannot inherit news coverage or issue time."""
    require(mode in MODES and type(closed) is bool)
    for value in (session, target, review_day):
        require(date.fromisoformat(value).isoformat() == value)
    require(session <= review_day)
    if session == review_day:
        if mode == MODES[0]:
            require(target == next_session)
            if closed:
                require(price_session == last_close)
        return "SAME_SESSION"
    require(closed and mode == MODES[0] and last_close <= session < review_day
            and price_session == last_close and target == next_session > review_day)
    return "PRICES_ONLY"


def read_set(files, *, hashes, pin, as_of):
    """Return the full evidence inventory. Obtain pins independently of downloaded content."""
    require(as_of.utcoffset() is not None and pin["mode"] in MODES)
    require(as_of.astimezone(IST).date().isoformat() == pin["session"])
    require(len(files) == 6 and set(files) == set(hashes))
    for name, data in files.items():
        require(len(data) == hashes[name]["bytes"] > 0 and
                sha256(data).hexdigest() == hashes[name]["sha256"])
    receipt = parse(files["sop_v3_publication_receipt.json"])
    doc = parse(files["sop_v3_latest_session_digest.json"])
    recall = parse(files["sop_v3_recall_summary.json"])
    run, meta = doc["run_metadata"], doc["handoff"]
    require(run == receipt["run"] and receipt["handoff"] == meta)
    require((run["mode"], run["session_date"], run["run_id"], run["cutoff_time_ist"], meta["target"]) ==
            tuple(pin[k] for k in ("mode", "session", "run", "cutoff", "target")))
    for mark in (meta["observed"], doc["generated_at_ist"], pin["cutoff"]):
        stamp = datetime.fromisoformat(mark)
        require(stamp.utcoffset() is not None and stamp.astimezone(IST).date().isoformat() == pin["session"])
    observed = datetime.fromisoformat(meta["observed"])
    generated = datetime.fromisoformat(doc["generated_at_ist"])
    require(observed <= datetime.fromisoformat(pin["cutoff"]) and observed <= generated <= as_of)
    require(meta["holds"] == [] and meta["purpose"] == "RESEARCH_ONLY" and
            meta["trade_clearance"] is False and meta["forecast_credit"] is False)
    require(digest(doc) == pin["revision"] == receipt["revision_sha256"])
    require(meta["digest_sha256"] == digest({k: v for k, v in doc.items() if k != "handoff"}))
    require(meta["recall_sha256"] == digest(recall))
    require((recall["latest_session_date"], recall["latest_run_mode"], recall["generated_at_ist"]) ==
            (pin["session"], pin["mode"], doc["generated_at_ist"]))
    stem = run["artifact_basename"]
    source = files[stem + ".json"]
    frozen = parse(source)
    seal = parse(files[stem + ".freeze_receipt.json"])
    require(seal["durably_frozen"] is True and seal["json_state"] == "Verified")
    require(seal["artifact_basename"] == frozen["freeze_record"]["artifact_basename"] == stem)
    require(sha256(source).hexdigest() == seal["json_sha256"] ==
            receipt["frozen_sha256"] == doc["pdf_delivery"]["frozen_sha256"] == pin["parent"])
    require(observed <= datetime.fromisoformat(seal["verified_at_ist"]) <= generated)
    require(frozen["run_id"] == pin["run"] and frozen["mode"] == pin["mode"]
            and frozen["calendar_gate"]["session_date"] == pin["session"])
    require(frozen["sop_version"] == doc["sop_version"] == recall["sop_version"] == pin["sop_version"])
    routes = doc["routes_coverage"]
    require(routes == frozen["routes_coverage"] and sorted(x["route_id"] for x in routes) == list(range(1, 10)))
    tri = doc["triage_summary"]
    for k in ("pending_items", "accounting", "routine_items", "headline_decisions", "flagged_decisions",
              "developing_restriction_items", "rejected_thesis_items"):
        require(digest(tri[k]) == digest(frozen[k]))
    a = tri["accounting"]
    require(a["raw_items"] >= a["unique_items"] ==
            a["routine_items"] + a["assessed_items"] + a["pending_items"])
    require(a["routine_items"] == len(tri["routine_items"]) and receipt["queue"]["accounting"] == a)
    info = binding(doc, recall, pin["price_session"])
    require(info == receipt["review_binding"] and info["queue_sha256"] ==
            meta["queue_sha256"] == receipt["queue"]["queue_sha256"])
    require(receipt["queue"]["triage_sha256"] == digest(tri))
    require(files[pin["pdf_name"]].startswith(b"%PDF") and pin["pdf_name"].endswith(stem + ".pdf"))
    from titan.pipeline.review_routes import ordinary_context
    inventory = ordinary_context(doc, frozen, info["price_session"])
    if 'ordinary_research' in receipt:
        from titan.pipeline.ordinary_evidence import consume
        inventory.update(consume(doc, files["sop_v3_latest_session_digest.json"], receipt, as_of))
    elif (receipt.get('filing_evidence') or {}).get('ordinary_evidence_required') or (
            'scan_inputs' in doc and (receipt.get('filing_evidence') or {}).get('worker',{}).get('research_file')):
        raise ValueError('Missing authenticated ordinary evidence')
    return dict(binding=info, routes=routes, **inventory, observed=meta["observed"], accounting=a,
                pending=tri["pending_items"], warnings=list(warning_rows([doc, recall])),
                trade_clearance=False, forecast_credit=False)

