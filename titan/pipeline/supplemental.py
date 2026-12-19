"""As-of external research receipts. No network requests, permissions or automatic calls."""
from urllib.parse import urlparse
from titan.common.identity import _event, _id
from titan.pipeline.listings import unresolved
from titan.pipeline.route8_state import EXCEPTIONS, digest, encode, processed, read, stamp
from titan.schemas.research import Provenance
from titan.schemas.sop_v3_models import PendingItem, RouteStatus

FILENAME = "sop_v3_coverage_inputs.json"
STREAMS = {
    5: {"issuer_release", "rating_action", "exchange_filing"},
    6: {"ownership", "pledge", "transaction"},
    7: {"institutional_note", "rating_revision", "target_revision", "consensus_change"},
    9: {"index_change", "listing", "corporate_action"},
}
QUESTION = {
    5: "What binding terms and incremental economic impact does the original document establish?",
    6: "Does this change net ownership after offsetting transactions, and by how much relative to float?",
    7: "What changed against the dated prior research, and is that change supported by primary evidence?",
    9: "Which effective date, share count and adjustment basis apply to the listing?",
}


def parse(data, obj, cutoff, detected):
    if obj["session"] != data.session_date or obj["retrospective_only"] is not False or stamp(obj["as_of"]) > cutoff:
        raise ValueError("Wrong scan or late evidence")
    at = stamp(obj["as_of"])
    items, proofs, refs = [], {}, set()
    for stream in obj["streams"]:
        route = stream["route"]
        if type(route) is not int or route not in STREAMS or route in proofs:
            raise ValueError("Unsupported or ambiguous scope")
        raw = stream["report"]
        url = urlparse(stream["url"])
        start, end, retrieved = map(stamp, (raw["from"], raw["through"], stream["retrieved"]))
        prior = stamp(stream["prior_success_through"]) if stream.get("prior_success_through") else None
        if (url.scheme != "https" or not url.hostname or url.username or url.password or not raw["publisher"].strip()
                or digest(encode(raw)) != stream["sha256"] or not start <= end <= retrieved <= at
                or raw["count"] != len(raw["entries"]) or not isinstance(raw["entries"], list)
                or (prior and not start < prior <= end)):
            raise ValueError("Scope, count, overlap or source receipt failed")
        for row in raw["entries"]:
            public = stamp(row["published"])
            if (not start <= public <= end or row["kind"] not in STREAMS[route]
                    or not row["source_id"].strip() or not row["subject"].strip() or not row["locator"].strip()
                    or not row["excerpt"].strip()):
                raise ValueError("Incomplete external observation")
            key = _event(_id("source", raw["publisher"], row["source_id"], row["isin"]), row)
            if key.event_id in refs:
                raise ValueError("Resolve duplicate or revised reports before use")
            refs.add(key.event_id)
            venue, ticker, series = row["listing"]
            if venue not in ("NSE", "BSE") or not ticker or not series:
                raise ValueError("Missing listing")
            sec = data.nse_listings.get((ticker, series)) if venue == "NSE" else None
            if venue == "BSE":
                from titan.pipeline.listings import bind
                choices = [r.security for r in data.universe.get_listings_for_isin(row["isin"]) if
                           (r.security.exchange, r.security.ticker, r.security.series) == ("BSE", ticker, series)]
                sec = bind(choices[0]) if len(choices) == 1 else None
            if sec is None or sec.isin != row["isin"]:
                sec = unresolved(venue, ticker, ticker, "External listing requires dated identity reconciliation", True)
            items.append(PendingItem(pending_id="pending."+key.event_id, event_id=key.event_id,
                lineage_id=key.lineage_id, security=sec, source=f"RESEARCH_ROUTE_{route}",
                source_record_id=row["source_id"], public_time=row["published"], event_summary=row["subject"],
                provenance=Provenance(source_identity=key.source_identity, version_id=key.version_id,
                    detected_at=detected, earliest_public_at=public, retrieved_at=retrieved,
                    available_at=retrieved, source_url=stream["url"], source_sha256=stream["sha256"],
                    read_level="Headline only", locator=row["locator"]),
                exact_unanswered_question=QUESTION[route], why_it_matters="Economic impact and an independent check remain open.",
                next_checkpoint="Check the full source and its dated predecessor before a decision"))
        proofs[route] = dict(publisher=raw["publisher"], count=raw["count"], through=raw["through"],
            attempted=stream["retrieved"], prior=stream.get("prior_success_through"),
            overlap=int((prior-start).total_seconds()) if prior else 0, start=raw["from"])
    return items, proofs


def additional(data, cutoff, detected):
    data.external_streams, data.external_gap, data.external_receipt = {}, None, None
    if cutoff is None or not getattr(data, "staging_dir", None):
        return []
    path = processed(data) / FILENAME
    if not path.exists():
        return []
    try:
        obj = read(path)
        items, data.external_streams = parse(data, obj, cutoff, detected)
        data.external_receipt = obj
        return items
    except EXCEPTIONS as exc:
        data.external_gap = "External evidence withheld. " + str(exc)[:130]
        return []


def apply_receipts(data, routes):
    for route in routes:
        proof = getattr(data, "external_streams", {}).get(route.route_id)
        if proof:
            route.status = RouteStatus.PARTIAL
            route.source = (("" if route.route_id == 7 else route.source + " / ") + proof["publisher"]
                            + ". Dated supplemental records. Full coverage unverified.")
            route.window = proof["start"]+" to "+proof["through"]

