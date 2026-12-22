"""Synthetic forward/return snapshots. No external requests."""
import json
from copy import deepcopy
from datetime import datetime, timedelta

import pytest

from titan.ingest.bse_data import verify_announcement_growth
from tests.test_bse_download_reconciliation import capture  # noqa: F401


def rows(n):
    return [dict(NEWSID=f"event-{i}", SCRIP_CD="500001", NEWS_DT="2026-12-06",
                 DissemDT=(datetime(2026, 12, 6, 12) + timedelta(seconds=i)).isoformat())
            for i in range(n, 0, -1)]


def packet(items, page):
    return (page, {"Table1": [{"ROWCNT": len(items)}], "Table": items[50*(page-1):50*page]})


def test_only_newer_prefix_exported_once(capture, tmp_path):
    a, b, c = rows(126), rows(127), rows(130)
    result = capture([packet(a, 1), packet(b, 2), packet(c, 3), packet(c, 2), packet(c, 1)])
    assert json.loads((tmp_path / "announcements.json").read_text()) == c
    daily, = result["daily_reconciliation"]
    assert daily["initial_rows"] == 126 and daily["expected_rows"] == 130
    assert daily["boundary_overlaps"] == 4 and daily["duplicate_records"] == 0
    assert len(daily["requests"]) == 5 and result["captured_unique_rows"] == 130


@pytest.mark.parametrize("failure", ["edit", "reorder", "elapsed", "date", "duplicate", "size",
                                      "unparseable", "decrease", "return_change", "new_page", "ambiguous"])
def test_corrupt_or_unbounded_never_exports(capture, tmp_path, failure):
    old, new = rows(125), rows(126)
    back = deepcopy(new)
    second = deepcopy(new)
    if failure == "edit":
        back[40]["HEADLINE"] = "changed"
    if failure == "reorder":
        back[10], back[11] = back[11], back[10]
    if failure == "elapsed":
        back[0]["DissemDT"] = "2026-12-06T00:00:00"
    if failure == "date":
        back[0]["NEWS_DT"] = "2026-12-05"
    if failure == "duplicate":
        back[0]["NEWSID"] = back[1]["NEWSID"].upper()
    if failure == "unparseable":
        back[0]["DissemDT"] = ""
    if failure == "decrease":
        second = rows(124)
    if failure == "new_page":
        second = rows(151)
    if failure == "return_change":
        back = rows(127)
    if failure == "ambiguous":
        back[0]["DissemDT"] = back[1]["DissemDT"]
    pages = [packet(old, 1), packet(second, 2), packet(new, 3), packet(back, 2), packet(back, 1)]
    if failure == "size":
        pages[3][1]["Table"].pop()
    with pytest.raises(ValueError):
        capture(pages)
    assert not (tmp_path / "announcements.json").exists()
    assert not (tmp_path / "announcements.csv").exists()


def test_partial_return_does_not_verify():
    with pytest.raises(ValueError):
        verify_announcement_growth([(61, rows(61)[:50]), (62, rows(62)[50:])], [], "2026-12-06")
