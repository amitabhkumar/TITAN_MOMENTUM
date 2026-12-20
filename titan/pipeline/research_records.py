"""Map frozen observations and unranked cases onto the approved Phase 2 records."""
from datetime import datetime
from hashlib import sha256
from zoneinfo import ZoneInfo

from titan.common.identity import listing_id
from titan.pipeline.listings import cash_access, bind
from titan.pipeline.bse_surveillance import dated_flags
from titan.pipeline.research_metrics import metric_snapshot, reported_turnover
from titan.schemas.sop_v3_models import SecurityIdentifier


def ist(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.astimezone(ZoneInfo("Asia/Kolkata")).isoformat() if value else None


def event_record(item, route_keys, raw, price_day):
    proof = item.provenance
    pending = hasattr(item, "pending_id")
    technical = bool(proof.observed_at)
    deal = getattr(item, "deal", None)
    kind = "Deal" if deal else "Technical signal" if technical else "Release"
    keys = [route_keys[5]] if deal else [route_keys[1], route_keys[3]] if technical else [route_keys[4]]
    if getattr(item, "source", "").startswith("RESEARCH_ROUTE_"):
        keys = [route_keys[int(item.source.rsplit("_", 1)[1])-1]]
    ref = "source." + proof.version_id
    public = ist(proof.earliest_public_at)
    level = proof.read_level if proof.retrieved_at and proof.available_at else "Unavailable"
    gap = None
    if not proof.source_url or level == "Unavailable":
        gap = "Original URL or completed retrieval time unverified. See archived observation."
    evidence = dict(evidence_id=ref, watermark_id=keys[0], source_name=getattr(item, "source", "BSE_ANNOUNCEMENTS"),
        source_record_id=item.source_record_id, source_url=proof.source_url,
        source_date=deal.trade_date if deal else price_day if technical else public[:10] if public else None,
        read_level=level, locator=proof.locator, retrieved_at=ist(proof.retrieved_at),
        available_at=ist(proof.available_at), archive_ref=raw, gap=gap)
    if pending:
        triage = dict(status="pending", consequential=item.is_consequential, priority=item.research_priority,
                      exact_question=item.exact_unanswered_question, why_it_matters=item.why_it_matters,
                      next_checkpoint=item.next_checkpoint)
    else:
        triage = dict(status="routine", specific_reason=item.specific_routine_reason, evidence_ids=[ref])
    facts = []
    for name, value in getattr(item, "review_evidence", {}).items():
        if value:
            facts.append(dict(name=name, value=str(getattr(value, "value", value)), units="Source extract" if name.startswith("page ") else "Reviewer evidence",
                              period=None, entity_scope=item.security.issuer_name, evidence_ids=[ref]))
    trade = None
    if deal:
        trade = dict(deal.model_dump(), price_inr=float(deal.price_inr), value_inr=float(deal.value_inr),
                     evidence_ids=[ref])
        for name in ("price_inr", "value_inr"):
            facts.append(dict(name=name, value=getattr(deal, name), units="INR", period=deal.trade_date,
                              entity_scope=deal.client, evidence_ids=[ref]))
    event = dict(event_id=item.event_id, lineage_id=item.lineage_id, version_id=proof.version_id,
                 supersedes_version_id=proof.supersedes_version_id, kind=kind, route_keys=keys,
                 listing_ids=[item.security.listing_id], source_identity=proof.source_identity,
                 summary=item.event_summary if pending else item.headline, occurrence_at=ist(proof.occurrence_at),
                 earliest_public_at=public, public_time_state="N/A" if technical else "Known" if public else "Unknown",
                 detected_at=ist(proof.detected_at), signal_session=price_day if technical else None,
                 observed_at=ist(proof.observed_at), evidence_ids=[ref], facts=facts, deal=trade, triage=triage)
    return event, evidence


def security_record(sec, day, evidence):
    return dict(listing_id=sec.listing_id, issuer_id=sec.isin, issuer_name=sec.issuer_name, isin=sec.isin,
                exchange=sec.exchange, ticker=sec.ticker if sec.exchange == "NSE" else None,
                scrip_code=sec.scrip_code, series=sec.series, segment=sec.segment,
                identity_state=sec.identity_state, identity_as_of=day,
                identity_evidence_ids=[evidence] if sec.isin else [], identity_gap=sec.identity_gap)


def access_record(data, sec, target, checked, bse_flags=None):
    access = cash_access(data, sec)
    label = access.label.value if access.effective_date == target else "Unknown"
    permission = {"No known special constraint": "Permitted", "Unknown": "Unknown",
                  "Unavailable": "Not permitted", "Constrained": "Restricted"}[label]
    checks = data.access_gaps.get((sec.ticker, sec.series)) if (
        sec.exchange == "NSE" and access.effective_date == target and sec.identity_state == "Verified") else []
    if sec.identity_state == "Verified" and label == "Unknown":
        if sec.exchange == "NSE" and getattr(data, "next_session_index", None):
            from titan.pipeline.session_checks import review
            why, _ = review(data.next_session_index, sec.ticker, sec.isin, sec.series)
            checks = list(dict.fromkeys([*(checks or []), why]))
        elif sec.exchange == "BSE":
            checks = ["Check dated BSE scrip, series, REG1, ASM/GSM/ESM and notices",
                      "Confirm band, permitted sessions and any later changes"]
            # A group change does not erase the dated scrip+ISIN observation.
            if bse_flags and sec.isin and sec.scrip_code:
                checks.extend(bse_flags.get((sec.scrip_code, sec.isin), ()))
    return dict(access_id="access." + sec.listing_id, listing_id=sec.listing_id, target_session=target,
                instrument="Cash equity", label=label, checks_complete=access.checks_complete and label != "Unknown",
                checked_at=checked, effective_date=access.effective_date if label != "Unknown" else None,
                notice_evidence_ids=["access-index"] if label != "Unknown" else [], band=access.price_band or None,
                surveillance_stage=access.asm_gsm_esm_stage or None, session_permission=permission,
                reason=access.notes if label != "Unknown" else "Cash permissions unverified for target session",
                open_checks=(checks or ["Target-session permission"]) if label == "Unknown" else [])


def records(report, data, route_keys, pins, day, target, prepared, movers, directory):
    events, evidence, warnings, candidates = [], [], [], []
    refs, securities, metrics = {}, {}, {}
    for name, key, pin in (("listing-index", route_keys[0], pins["raw_index"]),
                           ("access-index", route_keys[8], pins["source_receipts"]),
                           ("market-history", route_keys[3], pins["universe_metrics"]["file"])):
        evidence.append(dict(evidence_id=name, watermark_id=key, source_name=name, source_record_id=name,
            source_url=None, source_date=day, read_level="Unavailable", locator=name, retrieved_at=None,
            available_at=None, archive_ref=pin, gap="Aggregate index. See individual source receipts for times."))
    from titan.pipeline.research_archive import pin
    from titan.pipeline.issuer_context import enrich_metrics
    evidence.append(dict(evidence_id="history-index", watermark_id=route_keys[7],
        source_name="Dated index closes", source_record_id="history_inventory",
        source_url=None, source_date=day, read_level="Unavailable", locator="history_inventory",
        retrieved_at=None, available_at=None, archive_ref=pins["source_receipts"],
        gap="See per-session checksums and receipt times"))
    if getattr(data, "sector_context", None):
        packet = data.sector_context
        evidence.append(dict(evidence_id="sector-context", watermark_id=route_keys[7],
            source_name="Dated NSE index context", source_record_id="sector-context",
            source_url=packet["method"], source_date=None, read_level="Report read",
            locator="scope / basic code and observations / date / ISIN / index",
            retrieved_at=packet["available"], available_at=packet["available"],
            archive_ref=pin(directory, packet),
            gap="Partial positive observations only. Scope is not membership. Review comparator fit."))
    if getattr(data, "confirmed_memberships", None):
        evidence.append(dict(evidence_id="sector-memberships", watermark_id=route_keys[7],
            source_name="Dated constituent extract", source_record_id="sector-memberships",
            source_url=None, source_date=data.session_date, read_level="Report read",
            locator="symbol_sector_map.csv / ISIN / sector_index_name",
            retrieved_at=data.membership_time, available_at=data.membership_time,
            archive_ref=pin(directory, data.membership_body), gap="Partial. Missing rows do not prove absence."))
    if data.classifications or getattr(data, "industry_observations", {}) or getattr(data, "industry_reviews", {}):
        evidence.append(dict(evidence_id="sector-map", watermark_id=route_keys[7],
            source_name="Issuer classification by ISIN", source_record_id="issuer_industry_master" if data.classification_blob else "sector_map",
            source_url=None, source_date=data.session_date,
            read_level="Report read" if data.classification_time else "Unavailable",
            locator="source_receipts / issuer_industry_master or sector_map / ISIN",
            retrieved_at=data.classification_time, available_at=data.classification_time,
            archive_ref=pins["source_receipts"],
            gap="Industry classification only. Peer results require independent review."))
    for item in report.routine_items + report.pending_items:
        event, source = event_record(item, route_keys, pins["raw_index"], day)
        if item.provenance.version_id in data.notice_bodies:
            source["archive_ref"] = pin(directory, data.notice_bodies[item.provenance.version_id][0])
        if getattr(item, "source", "").startswith("RESEARCH_ROUTE_"):
            source["archive_ref"] = pins["external"]
        events.append(event)
        evidence.append(source)
        refs[item.event_id] = source["evidence_id"]
        securities[item.security.listing_id] = item.security
    if getattr(data, "route8_packet", None):
        evidence.append(dict(evidence_id="route8", watermark_id=route_keys[7],
            source_name="Dated Route 8 price, sector and peer evidence", source_record_id="route8",
            source_url=None, source_date=data.route8_packet["day"], read_level="Report read",
            locator="rows / ISIN, reviews / ISIN and cues", retrieved_at=prepared, available_at=prepared,
            archive_ref=pins["route8"], gap=" | ".join(data.route8_packet["gaps"]) or None))
    amounts = reported_turnover(data)
    for row in report.momentum_scan.listings if report.momentum_scan else ():
        sec = bind(SecurityIdentifier(issuer_name=row.issuer_name, exchange=row.exchange, ticker=row.ticker,
                                      series=row.series, isin=row.isin))
        key = sec.listing_id
        securities.setdefault(key, sec)
        metrics[key] = metric_snapshot(row, ist(report.momentum_scan.observed_at),
            None,
            amounts.get((row.exchange, row.ticker, row.series)), "market-history")
    enrich_metrics(data, metrics, securities)
    for case in report.candidates:
        key = case.security.listing_id
        warning_ids = []
        for message in case.warnings:
            wid = sha256(f"warning.{case.candidate_id}.{message}".encode()).hexdigest()
            warning_ids.append(wid)
            warnings.append(dict(warning_id=wid, listing_id=key, event_ids=case.event_ids, raised_at=prepared,
                text=message, origin_decision=None, state="Open", closed_at=None, closure_reason=None,
                closure_evidence_ids=[]))
        candidates.append(dict(candidate_id=case.candidate_id, listing_id=key, event_ids=case.event_ids,
            route=case.route.value, what_changed=case.what_changed,
            support_evidence_ids=[refs[e] for e in case.event_ids], opposing_evidence_ids=[],
            open_questions=case.open_questions, metric_snapshot_id=metrics.get(key, {}).get("snapshot_id"),
            access_id="access." + key, warning_ids=warning_ids, scheduled_check_ids=[],
            context_event_ids=case.context_event_ids))
    signals = {}
    for category, tag in (("top_gainers", "Gainer"), ("top_losers", "Loser"),
                          ("high_delivery_movers", "Delivery"), ("high_turnover_movers", "Turnover")):
        for row in movers[category]:
            key = listing_id(row["exchange"], row["isin"] if row["exchange"] == "NSE" else row["symbol"], row["series"])
            if key in metrics:
                signals.setdefault(key, []).append(tag)
    bse_flags = dated_flags(getattr(data, 'staging_dir', None), day, report.scan_window.evidence_cutoff)
    return dict(events=events, evidence=evidence, warnings=warnings, candidates=candidates,
        securities=[security_record(s, day, "listing-index") for s in securities.values()],
        access=[access_record(data, s, target, prepared, bse_flags) for s in securities.values()],
        metrics=list(metrics.values()), market_movers=[
            dict(listing_id=k, metric_snapshot_id=metrics[k]["snapshot_id"], observations=v)
            for k, v in signals.items()])
