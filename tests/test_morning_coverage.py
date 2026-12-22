"""Synthetic, local-only checks for the morning publication window."""
import hashlib
import json

import pytest

from titan.pipeline.morning_coverage import ANCHOR, record_window, snapshot

DAY = "2025-03-04"
AM, PM = "ingest-morning", "ingest-eod"


def moment(clock):
    return f"{DAY}T{clock}+05:30"


def notice(key, clock="07:00:00", title="Example"):
    return dict(NEWSID=key, SCRIP_CD=123456, DissemDT=moment(clock), NEWSSUB=title)


def stage(root, job, rows, *, bad=None):
    folder = root / job / DAY
    path = folder / "bse_data" / "announcements"
    path.mkdir(parents=True, exist_ok=True)
    blob = json.dumps(rows).encode()
    (path / "announcements.json").write_bytes(blob)
    instant = moment("07:25:00" if job == AM else "20:00:00")
    request = dict(http_status=200, retrieved_at=instant)
    base = dict(status="VALIDATED_DATED_RECORDS", expected_rows=len(rows), captured_unique_rows=len(rows))
    daily = dict(**base, date=DAY, requests=[request], pagination_stable=True,
                 unique_ids=True, record_dates_match=True, duplicate_records=0)
    daily.update(bad or {})
    item = dict(file="announcements.json", sha256=hashlib.sha256(blob).hexdigest())
    record = dict(**base, dataset="announcements", requested_report_date=DAY,
                  daily_reconciliation=[daily], exports=[dict(files=[item])], finished_at=instant)
    step = dict(manifest=dict(datasets=[record]))
    summary = dict(job=job, date_tag=DAY, steps=dict(bse_data=step))
    (folder / "ingest_summary.json").write_text(json.dumps(summary))
    return path / "announcements.json"


def check(root, job):
    record_window(root, job, DAY)
    report = json.loads((root / job / DAY / "bse_morning_coverage.json").read_bytes())
    assert report["forecast_credit"] is False and report["route_complete"] is False
    return report


def test_cutoff_inclusive_and_immutable(tmp_path):
    root = tmp_path / "staging"
    original = notice("a")
    first = stage(root, AM, [original])
    before = first.read_bytes()
    early = check(root, AM)
    assert early["status"] == "EARLY_CAPTURE" and early["count"] == 1
    morning = (root / AM / DAY / "bse_morning_coverage.json").read_bytes()
    stage(root, PM, [original, notice("b", "08:30:00"), notice("c", "08:30:00.001")])
    result = check(root, PM)
    assert result["status"] == "RETROSPECTIVE_METADATA"
    assert result["excluded_later"] == 1
    assert [x["news_id"] for x in result["pending_review"]] == ["b"]
    assert check(root, PM) == result
    assert before == first.read_bytes()
    assert morning == (root / AM / DAY / "bse_morning_coverage.json").read_bytes()


def test_conflict_and_disappearing_notices(tmp_path):
    root = tmp_path / "staging"
    stage(root, AM, [notice("a"), notice("b")])
    check(root, AM)
    stage(root, PM, [notice("A", title="Amendment")])
    review = check(root, PM)
    assert review["status"] == "CONFLICT_REVIEW" and review["absent_ids"] == ["b"]
    assert len(review["revisions"]) == 1 and not review["pending_review"]


def test_missing_morning_is_unpaired(tmp_path):
    root = tmp_path / "staging"
    stage(root, PM, [notice("a")])
    result = check(root, PM)
    assert result["status"] == "MORNING_RECEIPT_MISSING" and len(result["unpaired"]) == 1


@pytest.mark.parametrize("bad", [
    dict(duplicate_records=1), dict(expected_rows=99), dict(pagination_stable=False),
    dict(date="2025-01-01"), dict(requests=[]), dict(record_dates_match=False),
    dict(requests=[dict(http_status=200, retrieved_at="2025-03-04T07:30:00")]),
    dict(requests=[dict(http_status=403, retrieved_at=moment("07:00:00"))]),
])
def test_bad_daily_receipt(tmp_path, bad):
    root = tmp_path / "staging"
    stage(root, AM, [notice("id")], bad=bad)
    assert check(root, AM)["status"] == "UNAVAILABLE"


@pytest.mark.parametrize("data", [
    [notice("X"), notice("x")], [notice("")], [notice("x", "13:00:00")],
    [dict(NEWSID="x", SCRIP_CD=123456)], [dict(NEWSID="x", DissemDT=moment("06:00:00"))],
])
def test_no_silent_gaps(tmp_path, data):
    root = tmp_path / "staging"
    stage(root, AM, data)
    assert check(root, AM)["status"] == "UNAVAILABLE"


def test_no_guessing_across_days_or_formats(tmp_path):
    root = tmp_path / "staging"
    path = stage(root, AM, [notice("a")])
    check(root, AM)
    anchor = tmp_path / "processed" / ANCHOR
    assert anchor.is_file()
    stage(root, PM, [notice("a")])
    anchor.write_text('{"run_metadata":{"mode":"MARKET_DATA_PREP"}}')
    assert check(root, PM)["status"] == "UNAVAILABLE"
    check(root, AM)
    anchor.write_text(anchor.read_text().replace(DAY, "2025-03-03"))
    assert check(root, PM)["status"] == "UNAVAILABLE"
    path.write_text("[]")
    assert check(root, AM)["status"] == "UNAVAILABLE"
    assert check(root, PM)["status"] == "UNAVAILABLE"


def test_scope(tmp_path):
    root = tmp_path / "staging"
    record_window(root, "ingest-weekly", DAY)
    assert not root.exists()
    stage(root, AM, [])
    assert check(root, AM)["status"] == "EARLY_CAPTURE"
    with pytest.raises(ValueError):
        snapshot(root / AM / DAY, PM, DAY)


@pytest.mark.parametrize("error,expected", [
    ("ValueError: Announcement ROWCNT changed from 125 to 126 on page 2",
     "Announcement ROWCNT changed from 125 to 126 on page 2"),
    ("miscellaneous exception", "Incomplete dated announcement receipt"),
])
def test_failed_page_has_clear_reason_without_exposing_raw_error(tmp_path, error, expected):
    root = tmp_path / "staging"
    stage(root, PM, [notice("a")])
    source = root / PM / DAY / "ingest_summary.json"
    summary = json.loads(source.read_text())
    entry = summary["steps"]["bse_data"]["manifest"]["datasets"][0]
    entry["error"] = error
    entry["daily_reconciliation"][0].pop("status")
    source.write_text(json.dumps(summary))
    result = check(root, PM)
    assert result["status"] == "UNAVAILABLE"
    assert result["reason"] == expected


def test_late_prefix_never_backdates_the_cutoff(tmp_path):
    root = tmp_path / "staging"
    stage(root, PM, [notice("a")], bad={"return_increase_at": 2, "pagination_stable": False})
    result = check(root, PM)
    assert result["status"] == "UNAVAILABLE"
    assert "original cutoff cannot be certified" in result["reason"]
