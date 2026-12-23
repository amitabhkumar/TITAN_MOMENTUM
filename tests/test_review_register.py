"""Synthetic, isolated review indexing."""
from copy import deepcopy

import pytest

from titan.pipeline.review_register import register
from test_parent_research import case  # noqa: F401


def row(case):
    return case.current.pending_items[0]


def filing(case, key="f", isin="INE000000001"):
    r = row(case).model_copy(deep=True, update=dict(
        source="BSE_ANNOUNCEMENTS", source_record_id="notice-"+key, event_id="event-"+key,
        pending_id=key, attachment="example.pdf", lineage_id="line-"+key))
    r.security.isin = isin
    case.current.pending_items.append(r)
    return r


@pytest.mark.parametrize("args", [{"count": 0}, {"count": 2}, {"corrupt": True}])
def test_missing_or_rejected_carries_only_verified_parent(case, args):
    before = deepcopy(case.parent)
    review = case.check(**args)
    assert review["retain_all_pending"] and review["carried_open"] == [case.pending.model_dump(mode="json")]
    case.current.pending_items.clear()
    result = register(case.current, review, {})
    assert result["prior_open"] == result["review_count"] == 1
    assert result["records"][0]["group"] == "Parent only"
    assert not result["access_clearance"] and not result["forecast_credit"] and not result["decisions_issued"]
    assert case.parent == before


def test_corrupt_parent_cannot_carry(case):
    res = case.check(count=0, original=b"different")
    assert res["status"] == "REJECTED" and "carried_open" not in res


def test_wrong_session_cannot_carry(case):
    case.parent.calendar_gate.session_date = "2025-12-19"
    assert "carried_open" not in case.check(count=0)


def test_unchanged_signals_share_only_one_question(case):
    row(case).event_summary = case.pending.event_summary
    out = register(case.current, case.check(count=0), None)
    assert out["review_count"] == 1 and out["records"][0]["parent"] == "p"
    case.current.momentum_scan.observations[0].evidence.close += 1
    changed = register(case.current, case.check(count=0), None)
    assert changed["review_count"] == 2


@pytest.mark.parametrize("key", ["source_record_id", "attachment", "public_time", "event_summary", "lineage_id"])
def test_same_pending_number_changed_source_stays_distinct(case, key):
    item = filing(case)
    parent = item.model_dump(mode="json")
    parent[key] = "changed"
    res = register(case.current, {"carried_open": [parent]}, None)
    assert {r["id"] for r in res["records"]} == {"f", "parent/f", "p"}


def test_link_does_not_erase_or_merge_events(case):
    filing(case, "one")
    filing(case, "two")
    filing(case, "three", "INE000000002")
    filing(case, "four", "UNRESOLVED:OTHER")
    result = register(case.current, None, None)
    assert result["review_count"] == 5 and result["records"][0]["related"] == ["one", "two"]
    assert result["records"][-1]["identity_hold"]


def test_unresolved_label_does_not_link(case):
    row(case).security.isin = "UNRESOLVED:OTHER"
    filing(case, "f", "UNRESOLVED:OTHER")
    assert register(case.current, None, None)["related_count"] == 0


@pytest.mark.parametrize("change", ["unknown", "different", "ok"])
def test_unchanged_snapshot_is_never_permission(case, change):
    review = {"status": "INTEGRATED", "current_worklist": {
        "access_only_ids": ["p"], "review_required": {"p": ["check access"]}}}
    audit = {"status": "COMPARED" if change != "unknown" else "PRIOR_UNVERIFIED",
             "access_only": {"p": {"unchanged": change != "different", "sha": "b"*64}}}
    result = register(case.current, review, audit)
    assert (result["records"][0]["state"] == "UNCHANGED_SNAPSHOT_ONLY") == (change == "ok")
    assert result["access_clearance"] is False


def test_missing_or_duplicate_holds_register(case):
    assert register(case.current, {"status": "INTEGRATED", "current_worklist": {
        "review_required": {}}}, {})["status"] == "HELD"
    case.current.pending_items.append(row(case))
    assert register(case.current, None, None)["retain_all_pending"]


def test_unresolved_deal_requires_exact_dated_reference(case):
    r = filing(case, "deal", "UNRESOLVED:SAMPLE")
    r.source = "NSE_BULK_BLOCK_DEALS"
    r.source_record_id = "2026-01-05/bulk_deals/1"
    r.security.series = "UNKNOWN"
    res = register(case.current, {"carried_open": [r.model_dump(mode="json")]}, None)
    assert res["review_count"] == 2 and res["records"][1]["identity_hold"]
    r.source_record_id = "invalid"
    assert register(case.current, {"carried_open": [r.model_dump(mode="json")]}, None)["review_count"] == 3


def test_alias_cannot_suppress_another_notice(case):
    item = filing(case)
    before = item.model_dump(mode="json")
    before["pending_id"] = "prior"
    review = {"status": "INTEGRATED", "carried_open": [before], "current_worklist": {
        "review_required": {"p": [], "f": []}, "deal_review_aliases": {"f": "prior"}}}
    assert register(case.current, review, None)["status"] == "HELD"


def test_only_generated_observation_time_may_differ(case):
    case.pending.event_summary = "A. Observed 2026-01-05T20:00:00+05:30."
    row(case).event_summary = "A. Observed 2026-01-06T07:15:46.234+05:30."
    review = case.check(count=0)
    assert register(case.current, review, None)["review_count"] == 1
    row(case).event_summary = "A. Observed revised price."
    assert register(case.current, review, None)["review_count"] == 2
