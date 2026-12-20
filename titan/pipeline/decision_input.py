"""Project a verified research record into review material. No slots or scores."""
from collections import Counter, defaultdict
from decimal import Decimal
from hashlib import sha256

from titan.pipeline.evidence_lookup import EvidenceIndex
from titan.pipeline.research_archive import pin

INDEX = "sop_v3_review_index.json"
FILENAME = "sop_v3_decision_input.json"
FIELDS = ("close_inr previous_close_inr return_1_pct return_2_pct return_3_pct return_5_pct return_20_pct "
          "volume_shares reported_turnover_inr rvol20 delivery_pct delivery_vs_prior20_ratio "
          "ma20_inr ma50_inr ma20_distance_pct ma50_distance_pct breakout20 breakdown20 breakout50 breakdown50").split()


def transactions(events, values):
    totals = defaultdict(lambda: [0, Decimal(0)])
    clients = defaultdict(set)
    rows = []
    for ref, deal in events:
        side = deal.side
        totals[side][0] += deal.quantity_shares
        totals[side][1] += Decimal(deal.value_inr)
        clients[deal.client].add(side)
        rows.append([ref, deal.trade_date, deal.type, deal.client, side, deal.quantity_shares,
                     deal.price_inr, deal.value_inr])
    volume = values.get("volume_shares")
    close = values.get("close_inr")
    return dict(trades=rows, both_sides=len(totals) == 2,
                clients_on_both_sides=sorted(k for k, sides in clients.items() if len(sides) == 2),
                totals_by_side={side: dict(shares=q, inr=str(amount),
                    volume_pct=100*q/volume if volume else None,
                    weighted_price_vs_close_pct=100*(float(amount/q)/close-1) if close else None)
                    for side, (q, amount) in totals.items()},
                ownership_change="Unverified. Side totals are gross. Free float and ownership baseline required.")


def build(root, doc, audit, report, data, recall):
    from titan.pipeline.issuer_context import benchmark, context, coverage
    from titan.pipeline.sector_context import attach, relative_context
    index = EvidenceIndex(root, doc, audit)
    ref = index.resolve
    proof = {e["evidence_id"]: e for e in doc["evidence"]}
    stock = {s["listing_id"]: s for s in doc["securities"]}
    access = {s["listing_id"]: s for s in doc["access"]}
    metrics = {r["listing_id"]: r for r in doc["metrics"]}
    events = {e["event_id"]: e for e in doc["events"]}
    pending = {p.event_id: p for p in report.pending_items}
    cases = {c.candidate_id: c for c in report.candidates}
    needed = set(doc["consequential_pending_event_ids"])
    by_listing = defaultdict(list)
    for case in doc["candidates"]:
        if any(e in needed or events[e]["triage"]["status"] == "assessed" for e in case["event_ids"]):
            by_listing[case["listing_id"]].append(case)
    from titan.pipeline.reference_identity import audit as instrument_lookup
    missing_ids = [(s["exchange"], s["ticker"] or s["scrip_code"]) for s in stock.values()
                   if s["identity_state"] != "Verified"]
    reference = instrument_lookup(data.staging_dir, data.history_health.get("signal_session"),
                                  report.scan_window.evidence_cutoff, missing_ids) if (
        missing_ids and getattr(data, "history_health", None) and report.scan_window) else {}
    handled, pages, groups, counts = set(), defaultdict(list), [], Counter()
    for lid, candidates in sorted(by_listing.items()):
        sec, permission = stock[lid], access[lid]
        metric = metrics.get(lid, {})
        values = metric.get("values", {})
        group = dict(listing=ref(lid), issuer=sec["issuer_name"], isin=sec["isin"], series=sec["series"],
            exchange=sec["exchange"], ticker=sec["ticker"] or sec["scrip_code"], gap=sec["identity_gap"],
            access=permission["label"], permission=permission["session_permission"], access_ref=ref(permission["access_id"]),
            sector=metric.get("sector"), sector_status=metric.get("sector_status","Missing"),
            peer_status=metric.get("peer_status", "Missing"), adjustment=metric.get("adjustment_status","Unknown"),
            metrics_ref=ref(metric["snapshot_id"]) if metric else None,
            metrics={k: values[k] for k in FIELDS if values.get(k) is not None},
            relative={c["name"]: {str(v["sessions"]): v["excess_pp"] for v in c["returns"]}
                      for c in metric.get("comparisons", [])}, events=[], cases=[], warnings=[])
        hint = reference.get("records", {}).get(group["exchange"]+"/"+str(group["ticker"]))
        if sec["identity_state"] != "Verified" and hint:
            group["instrument_reference_only"] = hint
            group["warnings"].append("Instrument reference only. Confirm series, eligibility and access separately.")
        info = data.classifications.get(sec["isin"]) if sec["identity_state"] == "Verified" else None
        if info:
            group.update(classification=context(info), classification_ref=ref("sector-map"),
                         sector=info["sector"], sector_status="Verified" if metric.get("sector_status")=="Verified" else "Partial", benchmark=benchmark(
                             info, getattr(data, "index_history", {}).get(metric.get("signal_session"), {})))
            if info.get("profile_notice") == "SDD Non-Compliant":
                group["warnings"].append("BSE profile displays SDD Non-Compliant. Check trading access separately.")
        attach(group, sec, info, data, proof, ref)
        relative_context(group, metric, data, proof, ref)
        packet = getattr(data, "route8_packet", None)
        if packet and packet.get("reference_additions", {}).get("rows", {}).get(sec.get("isin"), {}).get("notice"):
            group["warnings"].append("BSE profile displayed SDD Non-Compliant. Check current notice and access.")
        if packet and sec["identity_state"] == "Verified" and sec["isin"] in packet["rows"]:
            row = packet["rows"][sec["isin"]]
            if row["listing"] == [sec["exchange"], sec["ticker"] or sec["scrip_code"], sec["series"]]:
                if packet.get("retrospective_only") or sec["isin"] not in packet.get("classification_receipts", {}):
                    group["warnings"].append("Historical research comparison only. Check current classification.")
                if row.get("action_free_from"):
                    group["warnings"].append("Short price windows only. Full corporate-action review remains open.")
                if row.get("context20"):
                    group["warnings"].append("Supplementary 20-session comparison available. Primary set has short history.")
                group.update(route8_ref=ref("route8"), four_layer=row["path"], benchmark=row["sector"],
                             peer_selection=row.get("selection", {}),
                             operating_review=packet["reviews"].get(sec["isin"], {}).get("decision", "Pending"))
        isin = sec.get("isin")
        review = getattr(data, "classification_review", {}).get(isin)
        if isin in getattr(data, "classification_conflicts", set()) or review == "Conflict":
            group["warnings"].append("Conflicting industry evidence. Sector and peers withheld.")
            note = getattr(data, "industry_reviews", {}).get(isin)
            if note and sec["identity_state"] == "Verified" and "sector-map" in proof:
                group.update(industry_review=note, classification_ref=ref("sector-map"))
        elif info and info.get("classification_state") == "User-approved research":
            group["warnings"].append(
                f"User-approved {info['selected_venue']} classification. NSE and BSE disagree. Check peer fit.")
        elif review == "Provisional" and not (info or {}).get("basic_industry"):
            group["warnings"].append("Provisional industry. No peer selection from that source.")
            lead = getattr(data, "industry_observations", {}).get(isin)
            if lead and sec["identity_state"] == "Verified" and "sector-map" in proof:
                group.update(industry_observation=lead, classification_ref=ref("sector-map"))
        if metric:
            peers = [c for c in metric["comparisons"] if c["kind"] == "Peer"]
            if peers:
                group["peers"] = [dict(listing=ref(c["peer_listing_id"]), name=c["name"],
                                       results=c["peer_results_status"]) for c in peers]
        if not metric:
            group["metric_gap"] = "No verified snapshot for this listing. Do not borrow other series."
        ids, trades = set(), defaultdict(list)
        for case in candidates:
            candidate = cases[case["candidate_id"]]
            counts[case["route"]] += 1
            group["cases"].append([ref(case["candidate_id"]), case["route"], [ref(k) for k in case["event_ids"]],
                                   candidate.requires_extension_review])
            group["warnings"].extend(candidate.warnings)
            ids.update(case["event_ids"])
        group["warnings"] = sorted(set(group["warnings"]))
        for key in sorted(ids):
            event, item = events[key], pending[key]
            if key not in needed:
                raise ValueError("Nonconsequential pending entered the review input")
            handled.add(key)
            sources = [proof[k] for k in event["evidence_ids"]]
            if not sources:
                raise ValueError("Review case without evidence")
            if item.deal:
                trades[item.source.split("_")[0]].append((ref(key), item.deal))
            entry = dict(event=ref(key), source_id=item.source_record_id if not item.deal else None,
                         source=item.source, public=event["earliest_public_at"] or event["public_time_state"],
                         evidence=[ref(e["evidence_id"]) for e in sources], read_level=sources[0]["read_level"],
                         priority=item.research_priority, question=item.exact_unanswered_question,
                         why=item.why_it_matters, next=item.next_checkpoint)
            if item.provenance.version_id in data.notice_bodies:
                entry["body_status"] = "Text extracted. Verify source pages before assessment."
            if not item.deal:
                entry["change"] = event["summary"]
            if item.review_evidence:
                entry["facts"] = item.review_evidence
            group["events"].append(entry)
        if trades:
            for venue, entries in trades.items():
                key = "deals" if venue == "NSE" else "bse_deals"
                group[key] = transactions(entries, values if venue == sec["exchange"] else {})
                group[key]["venue"] = venue
        # Page by issuer hash. All issuer evidence is kept together, including conflicts.
        page = "page-%02d" % (int(sha256((sec["isin"] or lid).encode()).hexdigest()[:8], 16) % 32)
        pages[page].append(group)
        groups.append(group)
    if handled != needed or sum(counts.values()) != len(doc["candidates"]):
        raise ValueError("Missing review case or consequential pending item")
    parts = {key: pin(root, dict(digest_id=doc["digest_id"], groups=value)) for key, value in pages.items()}
    continuity = [r for r in report.evening_parent_statuses if r.decision_id or r.inherited_open_warnings]
    health = {k:v for k,v in data.history_health.items() if k not in ("sessions", "receipts")}
    page_counts = {k: dict(listings=len(v), pending=sum(len(g["events"]) for g in v),
                           candidates=sum(len(g["cases"]) for g in v)) for k, v in pages.items()}
    return dict(record_type="DecisionInput", digest_id=doc["digest_id"], sop_version=doc["sop_version"],
        sop_revision=doc["sop_revision"], prepared_at=doc["prepared_at"], run=doc["run"],
        completeness=doc["completeness"], coverage=doc["coverage"], watermarks=doc["watermarks"],
        accounting=doc["accounting"], candidate_counts={k:counts[k] for k in ("Event","Momentum","Hybrid")}, market_context=doc["market_context"],
        baseline=doc["baseline"], recall={k:v for k,v in doc["recall"].items() if k != "open_warning_ids"},
        sector_mapping=coverage(data, stock, metrics),
        recall_pin=recall, continuity=doc["continuity"], history=health,
        parent_reviews=[r.model_dump(mode="json") for r in continuity],
        parent_status_count=len(report.evening_parent_statuses),
        parent_queue=doc["archive"]["research_queue"], prior_rejected_theses=doc["prior_rejected_theses"],
        rejected=[c.model_dump(mode="json") for c in report.rejected_thesis_items],
        outstanding_pdfs=doc["outstanding_pdfs"], scheduled_checks=doc["scheduled_checks"],
        audit=audit, retrieval_map=index.save(data, parts), page_ids=sorted(parts), page_counts=page_counts,
        instrument_gaps=reference.get("gaps", {}),
        guide=dict(cases=["candidate_ref", "route", "event_refs", "extension_review"],
                   trades=["event_ref", "date", "type", "client", "side", "shares", "price_inr", "value_inr"],
                   relative="Excess in percentage points by horizon. Omitted values unavailable.",
                   index_context="Basic-industry scope is a selection rule, not membership. Observed lists are partial and dated. Additional comparisons never change the primary benchmark.",
                   peers="One to three distinct issuers. Prefer documented product and business model fit, then comparable sales, market size or turnover. Industry proxies are screens only. Check peer results and attribution.",
                   lookup="Resolve short references through the pinned retrieval map before freezing a decision.",
                   review="All groups require review. Handle all pages before qualitative comparison. No implicit permission."),
        groups=groups)
