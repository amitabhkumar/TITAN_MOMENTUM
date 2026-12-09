import json

import pytest

from titan.cli import _load_staged_route_coverage, _serialize_route_matrix
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.schemas.sop_v3_models import RouteStatus


CUTOFF = "2026-12-09T22:00:00+05:30"


def load(tmp_path, rows):
    dest = tmp_path / "ingest-eod" / "2026-12-09"
    dest.mkdir(parents=True)
    (dest / "routes_coverage.json").write_text(json.dumps(rows))
    builder = NineRouteCoverageBuilder(default_window=CUTOFF)
    loaded = _load_staged_route_coverage(
        builder, staging_dir=tmp_path, ingest_job="ingest-eod", session_date="2026-12-09",
    )
    return loaded, builder.build_matrix()


def test_preserves_measured_window_and_scope_through_staging(tmp_path):
    builder = NineRouteCoverageBuilder(default_window=CUTOFF)
    builder.record_route(
        9, status=RouteStatus.PARTIAL, source="BSE actions",
        window="First response at 20:49 IST", scope="BSE corporate-action records",
    )
    ok, routes = load(tmp_path, _serialize_route_matrix(builder, {}))
    assert ok
    assert routes[8] == builder.build_matrix()[8]
    assert routes[0].status == RouteStatus.UNAVAILABLE
    assert CUTOFF not in routes[0].window


@pytest.mark.parametrize("received", ["2026-12-09T20:56:32+05:30", "2026-12-10T09:00:00+05:30"])
def test_bse_receipt_describes_observation_without_certifying_cutoff(tmp_path, received):
    builder = NineRouteCoverageBuilder(default_window=CUTOFF)
    builder.record_route(5, status=RouteStatus.DONE, source="BSE (announcements=OK)")
    record = {
        "dataset": "announcements", "status": "VALIDATED_DATED_RECORDS",
        "requested_from_date": "2026-12-08", "requested_report_date": "2026-12-09",
        "requests": [{"retrieved_at": received, "http_status": 200}],
    }
    manifest = {"datasets": [record], "date_plan": {"announcement_window_truncated": True}}
    summary = {"steps": {"bse_data": {"manifest": manifest}}}
    ok, routes = load(tmp_path, _serialize_route_matrix(builder, summary))
    route = routes[4]
    assert ok and route.status == RouteStatus.PARTIAL
    assert "2026-12-08 through 2026-12-09" in route.window
    assert received in route.window and CUTOFF not in route.window
    assert "cutoff unverified" in route.window
    assert "Earlier dates" in route.window
    assert route.scope.startswith("BSE")


def test_legacy_receipt_without_evidence_cannot_claim_scheduled_window(tmp_path):
    ok, routes = load(tmp_path, [{"route_id": 5, "status": "Done", "source": "BSE"}])
    assert ok and routes[4].status == RouteStatus.PARTIAL
    assert "unverified" in routes[4].window and "unverified" in routes[4].scope


def test_invalid_later_row_does_not_publish_partial_receipt(tmp_path):
    row = {"route_id": 5, "status": "Done", "source": "BSE", "scope": "BSE", "window": "20:30 IST"}
    ok, routes = load(tmp_path, [row, row])
    assert not ok
    assert all(route.status == RouteStatus.UNAVAILABLE for route in routes)
