from __future__ import annotations

from dataclasses import dataclass
from titan.schemas.momentum import MomentumScan
from titan.schemas.sop_v3_models import (
    PendingItem,
    ReportCompleteness,
    RouteCoverage,
    RouteStatus,
    Workstream,
)


@dataclass(frozen=True)
class CanonicalRouteSpec:
    route_id: int
    workstream: Workstream
    route_name: str
    default_scope: str


CANONICAL_NINE_ROUTES: tuple[CanonicalRouteSpec, ...] = (
    # Workstream 1: Market Data (market-wide datasets, not just news-ticker quotes)
    CanonicalRouteSpec(
        route_id=1,
        workstream=Workstream.MARKET_DATA,
        route_name="Price movers",
        default_scope="All listed Indian ordinary equities (NSE + BSE mainboard, SME, recent listings)",
    ),
    CanonicalRouteSpec(
        route_id=2,
        workstream=Workstream.MARKET_DATA,
        route_name="Unusual volume",
        default_scope="Market-wide RVOL20 and abnormal turnover scan across valid ordinary equities",
    ),
    CanonicalRouteSpec(
        route_id=3,
        workstream=Workstream.MARKET_DATA,
        route_name="Delivery behaviour",
        default_scope="Market-wide deliverable quantity and delivery % vs 20-session mean",
    ),
    CanonicalRouteSpec(
        route_id=4,
        workstream=Workstream.MARKET_DATA,
        route_name="Price structure",
        default_scope="20D/50D/52W breakouts, MA20/MA50 structure, close location, and range setups",
    ),
    # Workstream 2: Company Evidence
    CanonicalRouteSpec(
        route_id=5,
        workstream=Workstream.COMPANY_EVIDENCE,
        route_name="Company events",
        default_scope="NSE/BSE corporate filings, earnings, guidance, orders, board/regulatory disclosures",
    ),
    CanonicalRouteSpec(
        route_id=6,
        workstream=Workstream.COMPANY_EVIDENCE,
        route_name="Ownership / bulk / block disclosures",
        default_scope="NSE/BSE bulk & block deals, insider/SAST, promoter pledge, shareholding shifts",
    ),
    CanonicalRouteSpec(
        route_id=7,
        workstream=Workstream.COMPANY_EVIDENCE,
        route_name="Broker research",
        default_scope="Institutional research notes, rating/target revisions, consensus changes",
    ),
    # Workstream 3: Sector & Structural
    CanonicalRouteSpec(
        route_id=8,
        workstream=Workstream.SECTOR_STRUCTURAL,
        route_name="Sector / global cues",
        default_scope="Nifty 50, Mid/Smallcap indices, breadth, India VIX, sector indices, global/commodity cues",
    ),
    CanonicalRouteSpec(
        route_id=9,
        workstream=Workstream.SECTOR_STRUCTURAL,
        route_name="Structural events",
        default_scope="ASM/GSM/ESM/TFT/F&O ban notices, circuit band revisions, index rebalances, corporate actions",
    ),
)


class NineRouteCoverageBuilder:
    """SOP-04: Fail-closed builder for the 9-route discovery coverage matrix."""

    def __init__(self, default_window: str) -> None:
        self.default_window = default_window
        self._recorded: dict[int, RouteCoverage] = {}

    def record_route(
        self,
        route_id: int,
        *,
        status: RouteStatus,
        source: str,
        window: str | None = None,
        scope: str | None = None,
    ) -> RouteCoverage:
        spec_map = {s.route_id: s for s in CANONICAL_NINE_ROUTES}
        if route_id not in spec_map:
            raise ValueError(f"SOP-04: Invalid route_id={route_id}. Must be between 1 and 9.")
        if not source or not source.strip():
            raise ValueError(f"SOP-04: Route {route_id} requires an explicit source description.")

        spec = spec_map[route_id]
        clean_source = source.strip()
        clean_window = (window or self.default_window).strip()
        clean_scope = (scope or spec.default_scope).strip()

        existing = self._recorded.get(route_id)
        if existing is not None:
            parts = [p.strip() for p in existing.source.split(";") if p.strip()]
            if clean_source not in parts:
                parts.append(clean_source)
            merged_source = "; ".join(parts)
            merged_status = existing.status if existing.status == status else RouteStatus.PARTIAL
            entry = RouteCoverage(
                route_id=spec.route_id,
                workstream=spec.workstream,
                route_name=spec.route_name,
                status=merged_status,
                source=merged_source,
                window=clean_window,
                scope=clean_scope,
            )
        else:
            entry = RouteCoverage(
                route_id=spec.route_id,
                workstream=spec.workstream,
                route_name=spec.route_name,
                status=status,
                source=clean_source,
                window=clean_window,
                scope=clean_scope,
            )
        self._recorded[route_id] = entry
        return entry

    def build_matrix(self) -> list[RouteCoverage]:
        """Return all 9 routes in order 1..9; unrecorded routes fail-closed as Unavailable."""
        matrix: list[RouteCoverage] = []
        for spec in CANONICAL_NINE_ROUTES:
            if spec.route_id in self._recorded:
                matrix.append(self._recorded[spec.route_id])
            else:
                matrix.append(
                    RouteCoverage(
                        route_id=spec.route_id,
                        workstream=spec.workstream,
                        route_name=spec.route_name,
                        status=RouteStatus.UNAVAILABLE,
                        source="UNEXECUTED_OR_MISSING_SOURCE",
                        window=self.default_window,
                        scope=spec.default_scope,
                    )
                )
        return matrix


def momentum_route_coverage(routes: list[RouteCoverage], scan: MomentumScan) -> list[RouteCoverage]:
    """Replace ingest-only status with what the independent technical scan measured."""
    metrics = {
        1: ((), "Same-listing close comparison incomplete."),
        2: (("rvol20", "volume20_high"), "Abnormal turnover coverage unverified."),
        3: (("delivery_pct", "delivery_vs_20d_mean_ratio"), "Deliverable-quantity history coverage unverified."),
        4: (("ma50", "ma50_cross", "range20", "range50"), "52-week structure coverage unverified."),
    }
    from titan.pipeline.route_audit import ready
    try:
        price = [r for r in routes if r.route_id == 1]
        verified = (len(price) == 1 and price[0].status == RouteStatus.DONE
                    and all(y.strip() for y in (price[0].source, price[0].window, price[0].scope))
                    and not price[0].scope.startswith("Planned scope:")
                    and price[0].window != "Source coverage window unverified")
        eligible = ready(scan, prior_price_verified=verified)
    except (ArithmeticError, LookupError, TypeError, ValueError, AttributeError):
        eligible = set()
    output = []
    for route in routes:
        if route.route_id not in metrics:
            output.append(route)
            continue
        keys, remaining = metrics[route.route_id]
        checked = (scan.validation.get("route_checks") or {}).get("checked", {})
        count = checked.get(str(route.route_id), 0)
        complete = (route.route_id in eligible and count == scan.listing_count
                    and all(scan.metric_counts.get(k) == scan.listing_count
                            and not scan.provisional_metric_counts.get(k) for k in keys))
        if complete:
            remaining = "All primary listings independently checked for this route."
        remaining += f" Full checks {count}/{scan.listing_count}."
        if scan.validation:
            remaining += (f" Validation {scan.validation['status']}. "
                          f"Held identities {len(scan.validation['held'])}. "
                          f"Coverage comparison {scan.validation.get('comparison', 'Unavailable')}.")
        measured = any(scan.metric_counts.get(k, 0) or scan.provisional_metric_counts.get(k, 0) for k in keys)
        if route.route_id == 1:
            measured = count > 0 or route.status in (RouteStatus.PARTIAL, RouteStatus.DONE)
            complete = (complete and route.status != RouteStatus.UNAVAILABLE
                        and bool(route.source.strip()) and bool(route.window.strip()))
            if not complete:
                remaining = f"Same-listing checks {count}/{scan.listing_count}. Universe or baseline unverified."
        counts = ", ".join(
            f"{k}={scan.metric_counts.get(k, 0)}/{scan.provisional_metric_counts.get(k, 0)}"
            for k in keys
        )
        if route.route_id == 1:
            counts = f"comparable closes={count}"
        output.append(route.model_copy(update={
            "status": RouteStatus.DONE if complete else (
                RouteStatus.PARTIAL if measured else RouteStatus.UNAVAILABLE),
            "source": f"{route.source}; quantitative scan (see momentum_scan.sources and gaps)",
            "window": (f"Signal session {scan.signal_session or 'unavailable'}, cutoff {scan.cutoff.isoformat()}, "
                       f"observed {scan.observed_at.isoformat()}"),
            "scope": (f"{scan.listing_count} listings scanned, up to {scan.max_history} prior sessions. "
                      f"Verified/provisional counts: {counts}. {remaining}"),
        }))
    return output


def determine_report_completeness(
    routes: list[RouteCoverage],
    pending_items: list[PendingItem],
) -> ReportCompleteness:
    """
    SOP-04: COMPLETE requires all 9 routes == Done AND zero consequential pending assessments.
    Any Partial/Unavailable route or consequential pending item forces PRELIMINARY.
    """
    if (len(routes) != 9 or {r.route_id for r in routes} != set(range(1, 10))
            or any(r.status != RouteStatus.DONE or not (r.source.strip() and r.window.strip() and r.scope.strip())
                   or r.window == "Source coverage window unverified" or r.scope.startswith("Planned scope:")
                   for r in routes)):
        return ReportCompleteness.PRELIMINARY
    if any(p.is_consequential for p in pending_items):
        return ReportCompleteness.PRELIMINARY
    return ReportCompleteness.COMPLETE
