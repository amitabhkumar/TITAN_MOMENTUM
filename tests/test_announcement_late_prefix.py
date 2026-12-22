"""Synthetic observations only. Never contact the exchange."""
import json
from copy import deepcopy

import pytest

from tests.test_announcement_growth import rows, packet
from tests.test_bse_download_reconciliation import capture  # noqa: F401
from titan.ingest.bse_data import reconcile_late_prefix


def sequence(n=172, change_at=2, added=1):
    old, new = rows(n), rows(n + added)
    count = (n + 49) // 50
    front = [packet(old, p) for p in range(1, count + 1)]
    back = [packet(new if p <= change_at else old, p) for p in range(count - 1, 0, -1)]
    return deepcopy(front) + deepcopy(back), new


@pytest.mark.parametrize("n,change_at,added", [(772, 2, 1), (172, 3, 7), (101, 2, 49), (149, 2, 1)])
def test_late_prefix_uses_normal_navigation(capture, tmp_path, n, change_at, added):
    readings, final = sequence(n, change_at, added)
    report = capture(readings)
    assert report["captured_unique_rows"] == n + added
    assert not report["pagination_stable"]
    assert len(report["requests"]) == 2 * ((n + 49) // 50) - 1
    assert report["daily_reconciliation"][0]["return_increase_at"] == change_at
    assert json.loads((tmp_path / "announcements.json").read_text()) == final


@pytest.mark.parametrize("case", ["missing", "edit", "edited_earlier_page", "duplicate", "wrong_date",
                                  "wrong_order", "tie", "double", "shrink", "extra_page", "first_only"])
def test_late_invalid(capture, tmp_path, case):
    readings, _ = sequence()
    one = readings[-1][1]["Table"]
    if case == "missing":
        readings[-2][1]["Table"].pop()
    if case == "edit":
        readings[-2][1]["Table"][5]["NEWSSUB"] = "changed"
    if case == "edited_earlier_page":
        readings[-3][1]["Table"][4] = dict(readings[-3][1]["Table"][4], HEADLINE="changed")
    if case == "duplicate":
        one[0]["NEWSID"] = one[2]["NEWSID"].upper()
    if case == "wrong_date":
        one[0]["NEWS_DT"] = "2026-11-20"
    if case == "wrong_order":
        one[0]["DissemDT"] = one[4]["DissemDT"]
    if case == "tie":
        one[0]["DissemDT"] = one[1]["DissemDT"]
    if case == "double":
        readings[-1] = packet(rows(174), 1)
    if case == "shrink":
        readings[-2] = packet(rows(171), 2)
    if case == "extra_page":
        readings[-2] = packet(rows(201), 2)
    if case == "first_only":
        readings[-2] = packet(rows(172), 2)
    with pytest.raises(ValueError):
        capture(readings)
    assert not (tmp_path / "announcements.json").exists()


def test_page_one_is_required():
    with pytest.raises(ValueError):
        reconcile_late_prefix([(101, [])] * 3, [(101, []), (102, [])], "2026-12-06")
