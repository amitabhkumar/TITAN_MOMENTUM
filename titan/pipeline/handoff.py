"""Validate research handoffs against a separately expected run and evidence revision."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
import json
import math
from pathlib import Path
import re

from titan.common.calendar_gate import IST, next_trading_day, previous_trading_day
from titan.pipeline.queue_integrity import inventory

LISTS = ('top_gainers', 'top_losers', 'high_delivery_movers', 'high_turnover_movers')
DISCOVERY = ('EVENING_DISCOVERY', 'MORNING_SCAN')
VERSION = 'TITAN_HANDOFF_R91_1'


def fingerprint(value):
    return sha256(json.dumps(value, sort_keys=True, allow_nan=False,
                            ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def event_key(source, record, lineage, issuer, attachment):
    """Stable under reordering. A revision with changed document identity must not inherit a review."""
    return 'EV-' + fingerprint([source, (record or '').strip().casefold(), lineage,
                                issuer, attachment])[:32]


def checks(doc):
    reasons = []
    run = doc['run_metadata']
    tri = doc['triage_summary']
    acc = tri['accounting']
    pending = tri['pending_items']
    n = [acc[k] for k in ('routine_items', 'assessed_items', 'pending_items')]
    if (any(type(x) is not int or x < 0 for x in n) or sum(n) != acc['unique_items']
            or acc['raw_items'] < acc['unique_items'] or n[2] != len(pending)
            or n[0] != len(tri['routine_items'])
            or len({x['pending_id'] for x in pending}) != len(pending)
            or len({x['decision_id'] for x in pending}) != len(pending)):
        reasons.append("UNBALANCED_QUEUE")
    if any(not all(x.get(k) for k in ('event_id', 'exact_unanswered_question',
                                      'why_it_matters', 'next_checkpoint')) for x in pending):
        reasons.append("INSUFFICIENT_PENDING_CONTEXT")
    for k in ('headline_decisions', 'flagged_decisions'):
        if len(tri[k]) > 5:
            reasons.append("UNVERIFIED_SELECTION")
        for row in tri[k]:
            access = row.get("access_status") or {}
            label = access.get("label") if isinstance(access, dict) else access
            if label not in ("Constrained", "No known special constraint"):
                reasons.append("UNVERIFIED_SELECTION")
    routes = doc['routes_coverage']
    if (len(routes) != 9 or {r['route_id'] for r in routes} != set(range(1,10))
            or any(r['status'] not in ('Done', 'Partial', 'Unavailable') for r in routes)):
        reasons.append('INVALID_ROUTE_SET')
    for r in routes:
        if r['status'] == 'Done' and any(not r.get(k) or any(z in r[k].lower() for z in
                ('unverified', 'unexecuted', 'unavailable', 'missing_source'))
                for k in ('scope', 'source', 'window')):
            reasons.append("UNSUPPORTED_ROUTE")
    if run['completeness'] == 'COMPLETE' and (any(r['status'] != 'Done' for r in routes)
            or any(x.get('is_consequential', True) for x in pending)
            or datetime.fromisoformat(run['completion_time_ist']) < datetime.fromisoformat(run['cutoff_time_ist'])):
        reasons.append('UNSUPPORTED_COMPLETION')
    gates = doc.get("route_evidence_checks")
    if gates is not None and "coverage_pending" in gates and "INVALID_ROUTE_SET" not in reasons:
        from titan.pipeline.reference_refresh import route_controls
        if fingerprint(gates) != fingerprint(route_controls(doc)):
            reasons.append("STALE_ROUTE_EVIDENCE")
    if run["completeness"] == "COMPLETE" and run["mode"] in DISCOVERY and (
            not gates or gates.get("pending_checks") != 0 or gates.get("coverage_pending") != 0):
        reasons.append("UNVERIFIED_ROUTE_EVIDENCE")
    carry = doc.get("carried_question_scope")
    if carry is not None and run["completeness"] == "COMPLETE":
        if (carry.get("status") != "CHECKED" or carry.get("blocks_completion") is not False
                or carry.get("blocking") != [] or carry.get("gaps")
                or carry.get("pending") != len(carry.get("decisions", []))
                or carry["pending"] + len(carry["evidence_resolved"]) != carry.get("input_count")
                or any(d.get("state") != "CARRY" for d in carry["decisions"])
                or carry.get("decisions_sha256") != fingerprint(carry["decisions"])):
            reasons.append("UNSUPPORTED_CARRY")
    pdf = doc['pdf_delivery']
    if not (pdf.get('durably_frozen') and pdf.get('json_state') == 'Verified'
            and re.fullmatch('[0-9a-f]{64}',pdf.get('frozen_sha256',''))
            and pdf.get('artifact_basename') == run['artifact_basename']):
        reasons.append('UNVERIFIED_PARENT')
    if run['mode'] in DISCOVERY:
        if doc.get('four_levels', {}).get('status') not in ('HISTORICAL_ONLY', 'UNAVAILABLE', 'REJECTED', 'JOIN_HELD'):
            reasons.append('NO_CLASSIFICATION_STATE')
        if not run['is_trading_day']:
            closure = run.get('market_closure', {})
            if closure.get('comparison',{}).get('status') != 'Checked subset' and any(
                    doc['market_movers'][k] for k in LISTS):
                reasons.append('UNCHECKED_CLOSED_MARKET')
    return sorted(set(reasons))


def price_day(run):
    day = run['session_date']
    if not run['is_trading_day']:
        return previous_trading_day(day)
    return previous_trading_day(day) if run['mode'] == 'MORNING_SCAN' else day


def decorate(doc, staged):
    """Recheck every displayed mover against the checked raw-data calculation, not its own arithmetic."""
    run = doc['run_metadata']
    if run['mode'] not in DISCOVERY:
        return []
    expected = price_day(run)
    ctx = doc['four_levels']
    mappings = {tuple(k) for k in ctx.get('listings', [])} if ctx.get('signal_session') == expected else set()
    basis = getattr(staged, 'price_basis', None) or {}
    failures = []
    for collection in LISTS:
        seen = set()
        for r in doc['market_movers'][collection]:
            ident = (r['exchange'], r['symbol'], r['series'], r['isin'])
            q = basis.get((*ident[:3], expected))
            if (not q or q.isin != ident[-1] or ident[-1] in seen or not q.adjustment_verified
                    or q.signal_session != expected or r['price_session_date'] != expected
                    or not q.prior_sessions or not q.previous_close or q.previous_close <= 0
                    or not math.isfinite(q.previous_close) or not math.isfinite(q.close)
                    or q.close <= 0 or r['close'] != round(q.close, 2) or r['volume'] != q.volume
                    or r['prev_close'] != round(q.previous_close, 2)
                    or not math.isclose(r['return_pct_unrounded'], 100*(q.close/q.previous_close-1), abs_tol=1e-8)
                    or r['return_pct'] != round(100*(q.close/q.previous_close-1), 2)):
                failures.append("MOVER_BASIS_MISMATCH")
            seen.add(ident[-1])
            r.pop("historical_classification", None)
            if ident in mappings and ctx.get("status") == "HISTORICAL_ONLY":
                # Never relabel a historical sector as a current sector or index membership.
                r['historical_classification'] = dict(isin=ident[-1], **ctx['by_isin'][ident[-1]])
            elif ctx.get('signal_session') == expected and ctx.get('status') == "HISTORICAL_ONLY":
                link = ctx.get("predecessors", {}).get("/".join(ident))
                if link and link['current_isin'] == ident[-1] and link['historical_only']:
                    old = link['prior_isin']
                    r['historical_classification'] = dict(isin=old, predecessor=link, **ctx['by_isin'][old])
    return sorted(set(failures))


def seal(doc, recall, staged, observed):
    run = doc["run_metadata"]
    target = next_trading_day(run["session_date"]) if run["mode"] == "EVENING_DISCOVERY" else run["session_date"]
    holds = checks(doc) + decorate(doc, staged)
    if not observed or observed.tzinfo is None or observed > datetime.fromisoformat(run["cutoff_time_ist"]):
        holds.append("UNVERIFIED_CUTOFF")
    if (recall["latest_session_date"], recall["latest_run_mode"], recall["generated_at_ist"]) != (
            run['session_date'], run['mode'], doc["generated_at_ist"]):
        holds.append("MIXED_RECALL")
    return dict(version=VERSION, target=target, observed=observed.isoformat() if observed else None,
                holds=sorted(set(holds)), purpose="RESEARCH_ONLY", trade_clearance=False, forecast_credit=False,
                all_routes_done=not holds and doc.get("route_evidence_checks", {}).get("coverage_pending") == 0
                and all(r['status']=='Done' for r in doc['routes_coverage']),
                digest_sha256=fingerprint(doc), recall_sha256=fingerprint(recall))


def read_for_research(doc, recall, *, run_id, session, mode, target, frozen_sha256,
                      revision_sha256, as_of, withdrawn=()):
    """The caller must obtain the latest accepted revision and expected key from a separate receipt."""
    meta = doc.get("handoff") or {}
    if meta.get("version") != VERSION or meta.get("holds") != [] or meta.get("trade_clearance") is not False:
        raise ValueError("Legacy or held handoff")
    run = doc["run_metadata"]
    if (not run_id or (run['run_id'],run['session_date'],run['mode'],meta['target']) !=
            (run_id,session,mode,target) or mode not in DISCOVERY
            or doc['pdf_delivery']['frozen_sha256'] != frozen_sha256 or not revision_sha256
            or fingerprint(doc) != revision_sha256 or revision_sha256 in withdrawn
            or fingerprint({k:v for k,v in doc.items() if k != 'handoff'}) != meta['digest_sha256']
            or fingerprint(recall) != meta['recall_sha256'] or checks(doc)):
        raise ValueError("Wrong, superseded or inconsistent research handoff")
    observed, generated = (datetime.fromisoformat(v) for v in (meta['observed'], doc["generated_at_ist"]))
    if (not observed <= generated <= as_of or as_of.astimezone(IST).date().isoformat() != session
            or observed.astimezone(IST).date().isoformat() != session
            or observed > datetime.fromisoformat(run["cutoff_time_ist"])):
        raise ValueError("Expired or future evidence")
    return doc


def publish(path, recall_path, doc, recall, staged, observed, write):
    # Publish the commit record last. A torn pair cannot pass the reader.
    meta = seal(doc, recall, staged, observed)
    doc["handoff"] = meta
    if not meta["holds"]:
        try:
            queue = inventory(doc)
            meta["queue_sha256"] = queue["queue_sha256"]
        except (ValueError, TypeError, KeyError):
            meta["holds"].append("INVALID_QUEUE_INVENTORY")
    if meta["holds"]:
        # The previous run is invalid for this run ID. Retain an explicit failure receipt.
        write(path.with_name("sop_v3_publication_receipt.json"),
              dict(run=doc["run_metadata"]["run_id"], handoff=meta))
        raise ValueError("Handoff held: " + ",".join(meta["holds"]))
    write(recall_path, recall)
    if fingerprint(json.loads(recall_path.read_bytes())) != meta['recall_sha256']:
        raise ValueError("Recall readback mismatch")
    write(path, doc)
    digest = fingerprint(doc)
    reopened = json.loads(path.read_bytes())
    if fingerprint(reopened) != digest or inventory(reopened) != queue:
        raise ValueError("Digest readback mismatch")
    receipt = dict(run=doc["run_metadata"], revision_sha256=digest, handoff=meta, queue=queue,
                   frozen_sha256=doc["pdf_delivery"]["frozen_sha256"])
    from titan.pipeline.review_contract import binding
    receipt["review_binding"] = binding(reopened, recall, price_day(receipt["run"]))
    commit = path.with_name("sop_v3_publication_receipt.json")
    write(commit, receipt)
    if json.loads(commit.read_bytes()) != receipt:
        raise ValueError("Receipt readback mismatch")


def read_pair(folder, *, session, mode, as_of, expected_run=None, expected_hash=None):
    """Require the matching stage receipt. External readers also pin the expected revision."""
    def distinct(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError("Duplicate handoff field")
        return obj
    def read(name):
        return json.loads((Path(folder) / name).read_bytes(), object_pairs_hook=distinct)
    proof = read("sop_v3_publication_receipt.json")
    doc = read("sop_v3_latest_session_digest.json")
    if (proof["run"] != doc["run_metadata"] or proof["handoff"] != doc.get("handoff")
            or ("queue_sha256" in doc.get("handoff", {}) and (
                "queue" not in proof or proof["queue"].get("queue_sha256") != doc["handoff"]["queue_sha256"]))
            or ("queue" in proof and proof["queue"] != inventory(doc))
            or proof.get("frozen_sha256") != doc["pdf_delivery"]["frozen_sha256"]
            or proof.get("revision_sha256") != fingerprint(doc)
            or (expected_hash is not None and expected_hash != proof["revision_sha256"])
            or (expected_run is not None and expected_run != proof["run"]["run_id"])):
        raise ValueError("Uncommitted research pair")
    target = next_trading_day(session) if mode == "EVENING_DISCOVERY" else session
    return read_for_research(doc, read("sop_v3_recall_summary.json"),
            run_id=expected_run or proof["run"]["run_id"], session=session, mode=mode,
            target=target, frozen_sha256=proof["frozen_sha256"],
            revision_sha256=expected_hash or proof["revision_sha256"], as_of=as_of)
