"""Source coverage is independent of the run clock and the publication receipt."""
from datetime import datetime

from titan.pipeline.listings import instant
from titan.schemas.research import ScanWindow
from titan.schemas.sop_v3_models import RouteStatus


def research_window(gate, staged, routes, cutoff, prepared):
    scheduled = datetime.fromisoformat(gate.cutoff_time_ist)
    observed = instant(staged.bse_announcement_evidence.get("observed_coverage_end"))
    if observed is not None and observed > cutoff:
        observed = None
    gap = None
    if observed is None:
        gap = "Announcement coverage end cannot be verified."
    elif observed < scheduled:
        gap = f"Announcement coverage confirmed only through {observed.isoformat()}, scheduled {scheduled.isoformat()}."
    # Freeze the exact cohort for this scan. An exchange reference on a first
    # listing or after a gap cannot count as a measured one-session move.
    staged.verified_mover_isins = frozenset()
    if staged.momentum_by_listing and staged.history_health:
        staged.verified_mover_isins = frozenset(x.isin for x in staged.build_market_mover_entries())
    valid = len(staged.verified_mover_isins)
    for route in routes:
        if route.route_id == 1 and staged.momentum_by_listing:
            route.status = RouteStatus.PARTIAL
            route.source = f"Verified close comparisons for {valid} of {len(staged.momentum_by_listing)} references. Complete universe unverified."
            route.window = staged.history_health.get("signal_session", "Unverified")
        if route.route_id == 5 and (staged.nse_announcements or staged.bse_announcements):
            route.status = RouteStatus.PARTIAL
            if route.source == "UNEXECUTED_OR_MISSING_SOURCE":
                route.source = "Exchange disclosures"
        if route.route_id == 5 and gap:
            route.window = gap
            if route.status == RouteStatus.DONE:
                route.status = RouteStatus.PARTIAL
        elif route.route_id == 6 and (staged.nse_deals or getattr(staged,"bse_deals", [])):
            route.status = RouteStatus.PARTIAL
            route.source = (f"NSE transactions {len(staged.nse_deals)}, BSE transactions "
                            f"{len(getattr(staged, 'bse_deals', []))}. Other ownership coverage unverified. "
                            + getattr(staged, "bse_deal_gap", ""))
        elif route.route_id == 9 and staged.ca_events:
            route.status = RouteStatus.PARTIAL
            route.source = "Corporate actions staged. Index changes, structural events and listings unverified."
        elif route.route_id == 7:
            route.status = RouteStatus.UNAVAILABLE
            route.source = "No verified broker reports or revision feed available."
            route.window = "Unverified"
        elif route.route_id == 8:
            partial = bool(staged.indices or staged.symbol_sector_map or staged.classifications)
            route.status = RouteStatus.PARTIAL if partial else RouteStatus.UNAVAILABLE
            route.source = "Issuer and benchmark coverage incomplete. Peer results and global cues unverified."
            route.window = "Dated references and available index closes" if partial else "Unverified"
    from titan.pipeline.supplemental import apply_receipts
    apply_receipts(staged, routes)
    return ScanWindow(scheduled_cutoff=scheduled, evidence_cutoff=cutoff, observed_coverage_end=observed,
                      prepared_at=prepared, gap=gap,
                      coverage_basis="Start of reconciled BSE pagination, conservative lower bound. Other routes separate.")
