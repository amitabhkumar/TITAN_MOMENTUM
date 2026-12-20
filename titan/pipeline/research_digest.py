"""SOP V3.0 Rev 1 research record. A forecast ledger requires a separate reviewer."""
from datetime import datetime
import json

from titan.common.calendar_gate import previous_trading_day, next_trading_day
from titan.pipeline.research_archive import archive, baseline_link, dependency, pin, price_inputs
from titan.pipeline.research_records import ist, records
from titan.schemas.sop_v3_models import RunMode

ROUTES = ("price_movers", "unusual_volume", "delivery_behaviour", "price_structure",
          "company_events", "ownership_bulk_block", "broker_research", "sector_global_cues",
          "structural_events")
FILENAME = "sop_v3_research_evidence_digest.json"


def coverage(report, data, requested, actual, receipt):
    routes, marks, gaps = {}, [], []
    from titan.pipeline.market_coverage import screened
    scan = report.momentum_scan
    measures = screened(data, scan)
    health = data.history_health
    if health and not health["core_files_verified"]:
        gaps.append(f"60-session history incomplete. Verified core files by feed {health['counts']}.")
    if getattr(data, "external_gap", None):
        gaps.append(data.external_gap)
    if not data.nse_announcement_evidence:
        gaps.append("NSE corporate announcement index unavailable. Deal files cover separate disclosures.")
    elif data.nse_announcement_evidence.get("gap"):
        gaps.append(data.nse_announcement_evidence["gap"])
    gaps.extend(data.classification_gaps)
    mapped = {r.isin for r in scan.listings if r.isin in data.classifications} if scan else set()
    for route in report.routes_coverage:
        key = ROUTES[route.route_id - 1]
        status = route.status.value
        if route.route_id == 8 and getattr(data, "route8_summary", None):
            summary = data.route8_summary
            end = summary["verified_through"]
            missing = summary["gaps"]
            gaps.extend(missing)
            count = summary["mapped"] if status != "Unavailable" else None
            routes[key] = dict(status=status, watermark_ids=[key], scope=route.scope, screened=count,
                               window=dict(requested, through=end or requested["from"]), gaps=missing)
            marks.append(dict(watermark_id=key, source_name=route.source, scope=route.scope,
                         route_keys=[key], prior_success_through=None, overlap_seconds=0,
                         requested=requested, attempted_at=summary["as_of"], last_success_through=end,
                         status=status, receipt=getattr(data, "route8_pin", None) or receipt,
                         observations=count, gap=" | ".join(missing) or None))
            continue
        if status == "Done" and route.route_id not in getattr(data, "checked_routes", set()):
            status = "Partial"  # Ingest success alone cannot establish research scope.
        if route.route_id in measures and status == "Done" and (
                not scan or not scan.listing_count or measures[route.route_id] != scan.listing_count):
            status = "Partial"
        count = {**measures,
                 5: len(data.bse_announcements) + len(data.nse_announcements), 6: len(data.nse_deals) + len(getattr(data, "bse_deals", [])),
                 8: len(mapped), 9: len(data.ca_events)}.get(route.route_id)
        extra = getattr(data, "external_streams", {}).get(route.route_id)
        if extra:
            count = (count or 0) + extra["count"]
        if count and status == "Unavailable":
            status = "Partial"
        if status == "Unavailable":
            count = None
        gap = f"{route.route_name} — {route.source.rstrip('.')}. {route.window}"
        end = ist(report.scan_window.observed_coverage_end) if route.route_id == 5 else None
        if route.route_id in (1, 2, 3, 4, 8) and count and health:
            feeds = {1: ("NSE", "BSE"), 2: ("NSE", "BSE"), 3: ("NSE", "delivery"),
                     4: ("NSE", "BSE"), 8: ("indices",)}[route.route_id]
            proof = health["receipts"].get(health["signal_session"], {})
            if all(proof.get(f, {}).get("available_at") for f in feeds):
                end = health["signal_session"] + "T15:30:00+05:30"
        if route.route_id == 6 and count and data.deal_receipts:
            times = [data.deal_receipts.get(k, {}).get("validated_at") for k in ("bulk_deals", "block_deals")]
            if all(times) and all(datetime.fromisoformat(t) <= report.scan_window.evidence_cutoff for t in times):
                sessions = {d.deal_date for d in data.nse_deals}
                if len(sessions) == 1:
                    end = str(next(iter(sessions))) + "T15:30:00+05:30"
        if status == "Done" and end:
            gap = None
        else:
            gaps.append(gap)
        window = dict(requested, through=end or requested["from"])
        routes[key] = dict(status=status, watermark_ids=[key], window=window, scope=route.scope,
                           screened=count, gaps=[gap] if gap else [])
        attempted = None
        if route.route_id == 5:
            attempted = ist(report.scan_window.observed_coverage_end)
        marks.append(dict(watermark_id=key, source_name=route.source, scope=route.scope,
                     route_keys=[key], prior_success_through=None, overlap_seconds=0,
                     requested=requested, attempted_at=attempted, last_success_through=end,
                     status=status, receipt=receipt, observations=count, gap=gap))
        if extra and route.route_id == 7:
            marks[-1].update(prior_success_through=extra["prior"], overlap_seconds=extra["overlap"],
                             attempted_at=extra["attempted"], last_success_through=extra["through"],
                             requested=dict(requested, **{"from": extra["start"]}), receipt=data.external_pin)
            routes[key]["window"] = {"from": extra["start"], "through": extra["through"]}
    if report.scan_window.gap:
        gaps.append(report.scan_window.gap)
    gaps.extend(data.price_load_errors)
    if scan:
        gaps.extend(scan.gaps)
    eligible = data.universe.unique_issuer_count() or None
    if scan and eligible and scan.listing_count > eligible:
        gaps.append(f"Reference roster of {eligible} issuers is smaller than the measured set of "
                    f"{scan.listing_count}. Full eligible denominator unverified.")
        eligible = None
    return dict(eligible=eligible, valid=scan.listing_count if scan else None,
                screened=scan.listing_count if scan else None, routes=routes, gaps=list(dict.fromkeys(gaps))), marks


def validate_research(doc):
    counts = doc["accounting"]
    events = {e["event_id"]: e for e in doc["events"]}
    if (counts["raw"] != counts["duplicates"] + counts["unique"] or counts["duplicates"] < 0
            or counts["unique"] != len(events) or len(events) != len(doc["events"])
            or sum(counts[k] for k in ("routine", "assessed", "pending")) != len(events)):
        raise ValueError("Research accounting mismatch")
    for status in ("routine", "assessed", "pending"):
        if counts[status] != sum(e["triage"]["status"] == status for e in events.values()):
            raise ValueError("Unreconciled research dispositions")
    if (len(doc["candidates"]) != counts["candidates"] or
            len({c["candidate_id"] for c in doc["candidates"]}) != counts["candidates"]):
        raise ValueError("Missing or duplicate research case")
    if {e["event_id"] for e in events.values() if e["triage"].get("consequential")} != set(
            doc["consequential_pending_event_ids"]):
        raise ValueError("Missing consequential research")
    if len(doc["consequential_pending_event_ids"]) != counts["consequential_pending"]:
        raise ValueError("Pending reference count mismatch")
    if set(doc["coverage"]["routes"]) != set(ROUTES) or len(doc["watermarks"]) != 9:
        raise ValueError("Discovery routes or watermarks missing")
    for case in doc["candidates"]:
        if not all(case["listing_id"] in events[key]["listing_ids"] for key in case["event_ids"]):
            raise ValueError("Candidate refers to a different listing")
    for entry in doc["access"]:
        if entry["label"] == "No known special constraint" and not entry["checks_complete"]:
            raise ValueError("Incomplete permissions")
        if entry["label"] == "Unknown" and entry["session_permission"] != "Unknown":
            raise ValueError("Unknown access cannot assert permission")
    if doc["completeness"] == "COMPLETE" and doc["coverage"]["gaps"]:
        raise ValueError("Incomplete coverage")


def publish_research(processed, report, data, full, recall_path, write):
    gate, window = report.calendar_gate, report.scan_window
    morning = report.mode == RunMode.MORNING_SCAN
    target = gate.session_date if morning and gate.is_trading_day else next_trading_day(gate.session_date)
    day = previous_trading_day(gate.session_date) if morning or not gate.is_trading_day else gate.session_date
    prepared = full["generated_at_ist"]
    requested = {"from": day + "T00:00:00+05:30", "through": ist(window.scheduled_cutoff)}
    actual = dict(requested, through=ist(window.observed_coverage_end) or requested["from"])
    root = processed.parent / "research_archive"
    pins = archive(root, data, report, full, prepared)
    if getattr(data, "route8_packet", None):
        from titan.pipeline.route8_state import processed as context_root, REFERENCE, REFERENCE_SHA
        folder = context_root(data)
        data.route8_pin = pin(root, (folder / data.route8_summary["context_file"]).read_bytes())
        master = pin(root, (folder / REFERENCE).read_bytes())
        if data.route8_pin["sha256"] != data.route8_summary["sha256"] or master["sha256"] != REFERENCE_SHA:
            raise ValueError("Route 8 source changed during export")
        pins["route8"] = data.route8_pin
        pins["route8_master"] = master
    if getattr(data, "external_receipt", None):
        data.external_pin = pins["external"] = pin(root, data.external_receipt)
    scope, marks = coverage(report, data, requested, actual, pins["source_receipts"])
    body = records(report, data, ROUTES, pins, day, target, prepared, full["market_movers"], root)
    recall_bytes = recall_path.read_bytes()
    recall = json.loads(recall_bytes)
    latest = recall.get("latest_postmarket_recall") or {}
    parent = window.parent_run_id
    continuity = dict(kind="Independent", parents=[], reason=None)
    if morning:
        # A legacy frozen scan supplies continuity evidence, never a fabricated final ledger.
        reason = (f"Evening scan {parent} SHA-256 {window.parent_sha256}. "
                  "Parent reviews remain open. No verified final ledger." if parent else
                  "Verified evening decision ledger unavailable")
        continuity = dict(kind="Gap", parents=[], reason=reason)
        scope["gaps"].append(reason)
    pending = [p.event_id for p in report.pending_items if p.is_consequential]
    counts = report.accounting
    context = full["market_context"]
    observations = [dict(name=k, value=context[k], units="percent", period=day, entity_scope="Market",
                         evidence_ids=["market-history"]) for k in (
                         "nifty50_ret_1d_pct", "midcap_ret_1d_pct", "smallcap_ret_1d_pct") if context.get(k) is not None]
    policy = (f"Scheduled {ist(window.scheduled_cutoff)}. Observed BSE end "
              f"{ist(window.observed_coverage_end) or 'unknown'}. {window.coverage_basis}")
    run = dict(run_id=report.run_id, mode="MORNING" if morning else "EVENING",
        purpose="Retrospective" if datetime.fromisoformat(gate.start_time_ist) > window.scheduled_cutoff else "Prospective",
        run_date=gate.session_date, started_at=gate.start_time_ist, cutoff=ist(window.evidence_cutoff),
        window=actual, target_session=target, last_completed_session=day, price_session=day,
        session_kind="Closure" if not gate.is_trading_day else "Special" if gate.is_special_session else "Normal",
        calendar=dependency(None, None, "Gate checked. Calendar revision not pinned."),
        universe_scope="NSE and BSE ordinary equities using the existing series and group filters",
        universe_snapshot=dependency(None, None, "Individual listings retained. Full universe snapshot unverified."),
        prior_run_id=parent, price_inputs=price_inputs(root, data, day, window.evidence_cutoff), cutoff_policy=policy)
    archive_ref = pin(root, recall_bytes)
    through = latest.get("session_date")
    if not through:
        scope["gaps"].append("Recall summary has no verified through-session.")
    link = dependency(archive_ref if through else None, prepared, "No verified recall through-session")
    pdfs = [dict(run_id=r["artifact_basename"].split("_")[-1], original_file=None,
                 status="Failed" if r["pdf_state"] == "Failed" else "Pending", saved_pdf=None,
                 reason=r["reason"] or "Verified PDF pin unavailable")
            for r in full["pdf_delivery"]["carry_forward"]]
    doc = dict(record_type="ResearchEvidenceDigest", digest_id="research." + report.run_id, prepared_at=prepared,
        schema_version="1.1.0", sop_version="3.0", sop_revision=1, run=run, continuity=continuity,
        coverage=scope, accounting=dict(raw=counts.raw_items, duplicates=counts.raw_items-counts.unique_items,
        unique=counts.unique_items, routine=counts.routine_items, assessed=counts.assessed_items,
        pending=counts.pending_items, consequential_pending=len(pending), candidates=len(body["candidates"])),
        completeness=("COMPLETE" if report.completeness.value == "COMPLETE" and not pending and not scope["gaps"]
                     and all(x["status"] == "Done" for x in scope["routes"].values()) else "PRELIMINARY"),
        consequential_pending_event_ids=pending,
        recall=dict(filename=recall_path.name, summary=link,
                    source_run_id=report.run_id if through else None, through_session=through,
                    open_investigation_ids=[], open_warning_ids=[w["warning_id"] for w in body["warnings"]]),
        baseline=baseline_link(root, data, target, day, window.evidence_cutoff), scheduled_checks=[],
        outstanding_pdfs=pdfs, watermarks=marks, archive=pins,
        market_context=dict(as_of=ist(window.evidence_cutoff), observations=observations,
                            gaps=["Sector, peers, broker notes and global evidence incomplete."]),
        prior_rejected_theses=full["triage_summary"].get("prior_rejected_theses", []),
        timed_observations=[], recall_findings=[], **body)
    if getattr(data, "route8_summary", None):
        doc["market_context"].update(route8=data.route8_summary,
                                     gaps=[*scope["routes"][ROUTES[6]]["gaps"], *data.route8_summary["gaps"]])
    validate_research(doc)
    write(processed / FILENAME, doc)
    full["research_digest"] = pin(root, (processed / FILENAME).read_bytes())
    full["recall_summary"] = archive_ref
    from titan.pipeline import decision_input
    handoff = decision_input.build(root, doc, full["research_digest"], report, data, archive_ref)
    write(processed / decision_input.FILENAME, handoff)
    full["decision_input"] = pin(root, (processed / decision_input.FILENAME).read_bytes())
    review = {k:v for k,v in handoff.items() if k != "groups"}
    review.update(record_type="ReviewIndex", decision_input=full["decision_input"])
    # Re-open the pinned files before making the compact index available.
    from titan.pipeline.handoff_check import verify
    verify(root, json.loads(json.dumps(review, allow_nan=False)))
    write(processed / decision_input.INDEX, review)
    full["review_index"] = pin(root, (processed / decision_input.INDEX).read_bytes())
