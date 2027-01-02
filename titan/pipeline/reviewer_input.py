"""Read-only checks for a separately selected, current review input. Never issue a decision."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from titan.common.calendar_gate import IST, MODE_CUTOFF_TIMES, next_trading_day
from titan.pipeline.handoff import DISCOVERY, VERSION, checks, fingerprint
from titan.pipeline.queue_integrity import inventory, object_pairs, reconcile_saved
from titan.pipeline.scheduled_reader import (
    read_indexed_slot, read_preliminary, read_private_slot, research_summary,
)
from titan.schemas.sop_v3_models import RunMode, SOP_VERSION_LOCK


def require(test):
    if not test:
        raise ValueError("Unverified review input")


def validate(folder, *, report, freeze, expected_run, revision, session, mode, as_of, withdrawn=()):
    """Require a pinned publication and independent frozen report and receipt bytes.

    The caller selects the run using the new pipeline's frozen index and must
    pin the current revision before reading the pair. Do not select by mtime.
    This returns a research inventory only, including any unassessed items.
    """
    def parse(data):
        return json.loads(data, object_pairs_hook=object_pairs)

    def local(name):
        return (Path(folder) / name).read_bytes()

    require(mode in (*DISCOVERY, "POST_MARKET_REVIEW", "WEEKLY_REVIEW"))
    require(expected_run and revision and revision not in withdrawn and as_of.utcoffset() is not None)
    require(as_of.astimezone(IST).date().isoformat() == session)
    proof = parse(local("sop_v3_publication_receipt.json"))
    raw = local("sop_v3_latest_session_digest.json")
    doc = parse(raw)
    recall = parse(local("sop_v3_recall_summary.json"))
    immutable = parse(freeze)
    original = parse(report)
    run = doc["run_metadata"]
    meta = doc.get("handoff") or {}
    require(doc["sop_version"] == original["sop_version"] == recall.get("sop_version") == SOP_VERSION_LOCK)
    require((run["run_id"], run["session_date"], run["mode"]) == (expected_run, session, mode))
    from titan.pipeline.handoff import price_day
    from titan.pipeline.review_contract import binding
    require(proof.get("review_binding") == binding(doc, recall, price_day(run)))
    require(proof["run"] == run and proof["handoff"] == meta and not checks(doc))
    require(meta.get("version") == VERSION and meta.get("holds") == [] and meta.get("purpose") == "RESEARCH_ONLY")
    require(meta.get("trade_clearance") is False and meta.get("forecast_credit") is False)
    require(fingerprint(doc) == proof["revision_sha256"] == revision)
    require(meta["digest_sha256"] == fingerprint({k: v for k, v in doc.items() if k != "handoff"}))
    require(meta["recall_sha256"] == fingerprint(recall))
    require((recall["latest_session_date"], recall["latest_run_mode"], recall["generated_at_ist"]) ==
            (session, mode, doc["generated_at_ist"]))
    require(meta["target"] == (next_trading_day(session) if mode == "EVENING_DISCOVERY" else session))
    require(immutable["durably_frozen"] is True and immutable["json_state"] == "Verified")
    require(immutable["artifact_basename"] == run["artifact_basename"] == original["freeze_record"]["artifact_basename"])
    require(sha256(report).hexdigest() == immutable["json_sha256"] == proof["frozen_sha256"])
    cutoff = datetime.fromisoformat(run["cutoff_time_ist"])
    observed, verified, generated = map(datetime.fromisoformat,
                                        (meta["observed"], immutable["verified_at_ist"], doc["generated_at_ist"]))
    require(all(t.utcoffset() is not None and t.astimezone(IST).date().isoformat() == session
                for t in (observed, cutoff, verified, generated)))
    require(cutoff == datetime.fromisoformat(session + "T" + MODE_CUTOFF_TIMES[RunMode(mode)]))
    require(observed <= cutoff and observed <= verified <= generated <= as_of)
    require(run["completeness"] == original["completeness"] and
            run["is_trading_day"] is original["calendar_gate"]["is_trading_day"])
    reconcile_saved(raw, report, expected_digest=sha256(raw).hexdigest(), expected_parent=immutable["json_sha256"])
    queue = inventory(doc)
    require(queue == proof["queue"] and queue["queue_sha256"] == meta["queue_sha256"])
    require(parse(local("sop_v3_publication_receipt.json")) == proof)
    from titan.pipeline.review_routes import ordinary_context
    context = ordinary_context(doc, original, proof["review_binding"]["price_session"])
    if 'ordinary_research' in proof:
        from titan.pipeline.ordinary_evidence import consume
        context.update(consume(doc, raw, proof, as_of))
    elif (proof.get('filing_evidence') or {}).get('ordinary_evidence_required') or (
            'scan_inputs' in doc and (proof.get('filing_evidence') or {}).get('worker',{}).get('research_file')):
        raise ValueError('Missing authenticated ordinary evidence')
    return dict(**context, run=expected_run, mode=mode, session=session, target=meta["target"], queue=queue,
                revision=revision, parent=proof["frozen_sha256"], completeness=run["completeness"],
                routes={r["route_id"]: r["status"] for r in doc["routes_coverage"]},
                requires_review=True, trade_clearance=False, forecast_credit=False)


def recover_review(folder, *, handoff, review, check_record, render, check_pdf,
                   lookup, publish, **expected):
    """Opt-in only. Callers pin a single journal before reading attachments.

    Validate the already selected session before handing a research inventory
    to the reviewer. Re-entering after delivery only verifies persisted bytes.
    """
    from titan.pipeline.review_recovery import preflight

    preflight()
    result = {}

    def verify():
        checked = validate(folder, **expected)
        stamp = checked['session'] + 'T' + MODE_CUTOFF_TIMES[RunMode(checked['mode'])]
        pin = {k: checked[k] for k in ('mode', 'session', 'run', 'revision', 'target')}
        require(dict(pin, cutoff=stamp) == handoff.pin)
        result.update(checked)
        return True

    return handoff.deliver(validate=verify, review=lambda: review(result),
                           check_record=check_record, render=render,
                           check_pdf=check_pdf, lookup=lookup, publish=publish)


def closed_price_context(folder, *, report, freeze, expected_run, revision, session,
                         as_of, withdrawn=()):
    """Read an earlier verified evening strictly as prices on a subsequent closure."""
    from datetime import timedelta
    from titan.common.calendar_gate import previous_trading_day
    from titan.pipeline.handoff import LISTS
    from titan.pipeline.review_contract import calendar_scope
    require(as_of.utcoffset() is not None)
    review = as_of.astimezone(IST).date()
    day = review.isoformat()
    require(session < day and previous_trading_day(str(review + timedelta(days=1))) < day)
    # Validate at the end of the publisher's day without changing its dates or decision time.
    archived = datetime.fromisoformat(session + "T23:59:59.999999+05:30")
    raw = (Path(folder) / "sop_v3_latest_session_digest.json").read_bytes()
    doc = json.loads(raw, object_pairs_hook=object_pairs)
    require(fingerprint(doc) == revision)
    checked = validate(folder, report=report, freeze=freeze, expected_run=expected_run,
                       revision=revision, session=session, mode="EVENING_DISCOVERY",
                       as_of=archived, withdrawn=withdrawn)
    last = previous_trading_day(day)
    movers = doc["market_movers"]
    rows = [row for key in LISTS for row in movers[key]]
    require(rows and all(row["price_session_date"] == last for row in rows))
    scope = calendar_scope(mode=checked["mode"], session=session, target=checked["target"],
                           price_session=last, review_day=day, last_close=last,
                           next_session=next_trading_day(day), closed=True)
    return dict(scope=scope, publication=expected_run, revision=revision, review_day=day,
                price_session=last, target=checked["target"], news_coverage="UNVERIFIED",
                market_movers={key: movers[key] for key in LISTS},
                trade_clearance=False, forecast_credit=False, allow_decisions=False)
