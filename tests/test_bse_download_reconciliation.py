import json
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from titan.ingest import bse_data


def page_body(count, *ids):
    return {
        "Table": [{"NEWSID": news_id, "SCRIP_CD": "539195", "NEWS_DT": "2026-12-06"} for news_id in ids],
        "Table1": [{"ROWCNT": count}],
    }


@pytest.fixture
def capture(monkeypatch, tmp_path):
    monkeypatch.delenv("BSE_DIAGNOSTIC_SINGLE_PASS", raising=False)
    monkeypatch.setattr(bse_data, "snapshot_page", lambda page: {})

    def run(pages):
        page = MagicMock()
        controls = {key: MagicMock() for key in ("#corporates-ann-from-date", "#corporates-ann-to-date", "#idnext")}
        page.locator.side_effect = controls.__getitem__
        responses = iter(pages)

        def expect_response(matches, timeout):
            number, body = next(responses)
            url = (
                "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                f"?pageno={number}&strPrevDate=20261204&strToDate=20261207"
                "&strCat=-1&strScrip=&strSearch=P&strType=C&subcategory=-1"
            )
            response = SimpleNamespace(url=url, status=200, body=lambda: json.dumps(body).encode())
            assert matches(response)
            for other_url in (
                url.replace("20261204", "20261207"), url.replace("strCat=-1", "strCat=1"),
                url.replace("strScrip=&", "strScrip=500123&"),
            ):
                assert not matches(SimpleNamespace(url=other_url))
            return nullcontext(SimpleNamespace(value=response))

        page.expect_response.side_effect = expect_response
        result = {"requested_from_date": "2026-12-04"}
        bse_data.adapt(None, page, "announcements", "2026-12-07", tmp_path, [], result)
        assert next(responses, None) is None
        controls["#corporates-ann-from-date"].fill.assert_called_once_with("04/12/2026")
        controls["#corporates-ann-to-date"].fill.assert_called_once_with("07/12/2026")
        if all(number == 1 for number, body in pages):
            assert page.get_by_role.return_value.first.click.call_count == 2
            page.get_by_text.assert_not_called()
        return result

    return run


def test_scheduled_window_uses_ui_and_rechecks_first_page(capture, tmp_path):
    first = page_body(3, "a", "b")
    result = capture([(1, first), (2, page_body(3, "c")), (1, first)])
    assert result["pagination_stable"] and result["captured_unique_rows"] == result["expected_rows"] == 3
    assert result["exports"][0]["rows"] == 3
    assert [row["NEWSID"] for row in json.loads((tmp_path / "announcements.json").read_text())] == ["a", "b", "c"]


def test_zero_requires_a_second_explicit_empty_response(capture):
    result = capture([(1, page_body(0)), (1, page_body("0"))])
    assert result["status"] == "VALIDATED_DATED_RECORDS"
    assert result["pagination_stable"] and result["expected_rows"] == result["captured_unique_rows"] == 0
    assert result["exports"] == []


def test_single_page_with_no_pagination_controls(capture):
    single = page_body(1, "a")
    result = capture([(1, single), (1, single)])
    assert result["captured_unique_rows"] == 1 and result["pagination_stable"]


@pytest.mark.parametrize(("pages", "error"), [
    ([(1, {})], "missing Table"),
    ([(1, {"Table": []})], "Missing official announcement ROWCNT"),
    ([(1, page_body(2))], "inconsistent"),
    ([(1, page_body(0, "a"))], "inconsistent"),
    ([(1, page_body(0)), (1, page_body(1, "a"))], "ROWCNT changed"),
    ([(1, page_body(3, "a", "b")), (2, page_body(4, "b", "c"))], "ROWCNT changed"),
    ([(1, page_body(3, "a", "b")), (2, page_body(3, "b")), (1, page_body(3, "a", "b"))], "count mismatch"),
    ([(1, page_body(2, "a", "b")), (1, page_body(2, "b", "a"))], "stability"),
])
def test_unreconciled_pages_never_produce_final_exports(capture, tmp_path, pages, error):
    with pytest.raises(ValueError, match=error):
        capture(pages)
    assert not (tmp_path / "announcements.json").exists()
    assert not (tmp_path / "announcements.csv").exists()
