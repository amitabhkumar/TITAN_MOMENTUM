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

    def run(pages, days=("2026-12-06",)):
        page = MagicMock()
        controls = {key: MagicMock() for key in ("#corporates-ann-from-date", "#corporates-ann-to-date", "#idnext")}
        page.locator.side_effect = controls.__getitem__
        responses = iter(pages)

        def expect_response(matches, timeout):
            item = next(responses)
            number, body = item[:2]
            day = item[2] if len(item) > 2 else days[0]
            tag = day.replace("-", "")
            url = (
                "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                f"?pageno={number}&strPrevDate={tag}&strToDate={tag}"
                "&strCat=-1&strScrip=&strSearch=P&strType=C&subcategory=-1"
            )
            response = SimpleNamespace(url=url, status=200, body=lambda: json.dumps(body).encode())
            assert matches(response)
            for other_url in (
                url.replace("strPrevDate=" + tag, "strPrevDate=20261201"), url.replace("strCat=-1", "strCat=1"),
                url.replace("strScrip=&", "strScrip=500123&"),
            ):
                assert not matches(SimpleNamespace(url=other_url))
            return nullcontext(SimpleNamespace(value=response))

        page.expect_response.side_effect = expect_response
        result = {"requested_from_date": days[0]}
        bse_data.adapt(None, page, "announcements", days[-1], tmp_path, [], result)
        assert next(responses, None) is None
        expected_dates = [bse_data.date.fromisoformat(day).strftime("%d/%m/%Y") for day in days]
        for control in ("from", "to"):
            calls = controls[f"#corporates-ann-{control}-date"].fill.call_args_list
            assert [call.args[0] for call in calls] == expected_dates
        if all(item[0] == 1 for item in pages):
            assert page.get_by_role.return_value.first.click.call_count == 2 * len(days)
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


def test_multiday_reconciles_each_day_including_a_closed_day(capture, tmp_path):
    days = ("2026-12-05", "2026-12-06", "2026-12-07")
    pages = []
    for day, ids in zip(days, [("a",), (), ("b",)]):
        body = page_body(len(ids), *ids)
        for row in body["Table"]:
            row["NEWS_DT"] = day
        pages.extend([(1, body, day), (1, body, day)])
    result = capture(pages, days)
    assert result["expected_rows"] == result["captured_unique_rows"] == 2
    assert [r["expected_rows"] for r in result["daily_reconciliation"]] == [1, 0, 1]
    assert result["requests"][0] == result["daily_reconciliation"][0]["requests"][0]
    assert all((tmp_path / f"{day}_ann_page_001.json").is_file() for day in days)


def test_failed_second_day_does_not_publish_first_day(capture, tmp_path):
    first = page_body(1, "a")
    with pytest.raises(ValueError, match="missing Table"):
        capture([(1, first), (1, first), (1, {}, "2026-12-07")], ("2026-12-06", "2026-12-07"))
    assert not (tmp_path / "announcements.json").exists()


@pytest.mark.parametrize("stale", [False, True])
def test_asm_uses_dated_browser_links_and_checks_saved_bytes(monkeypatch, tmp_path, stale):
    page = MagicMock()
    page.url = bse_data.ROOT + "/markets/asm"
    data = b"Scrip Code,ISIN,Stage\n500001,INE000A01001,1\n"
    tmp = tmp_path / "browser.csv"
    tmp.write_bytes(data)

    def link(role, *, name, exact):
        control = MagicMock()
        term = "Short" if "Short" in name else "Long"
        control.get_attribute.return_value = f"/downloads1/List_of_{term}_Term_ASM_Securities_{'08122026' if stale else '09122026'}.CSV"
        control.is_visible.return_value = False
        return control

    page.get_by_role.side_effect = link

    def download(term):
        url = f"{bse_data.ROOT}/downloads1/List_of_{term}_Term_ASM_Securities_09122026.CSV"
        item = SimpleNamespace(url=url, failure=lambda: None, path=lambda: tmp)
        return nullcontext(SimpleNamespace(value=item))
    page.expect_download.side_effect = [download("Short"), download("Long")]
    # BSE serves unrelated page assets marked JSON that contain JavaScript.
    monkeypatch.setattr(bse_data, "snapshot_page", lambda page: {"links": []})
    (tmp_path / "page_asset.json").write_bytes(b"(function () {})()")
    responses = [{"url": bse_data.ROOT + "/page-asset", "file": "page_asset.json"}]
    result = {}
    bse_data.adapt(None, page, "asm", "2026-12-09", tmp_path, responses, result)
    files, errors = result["downloads"], result["download_errors"]
    assert result["status"] == ("PARTIAL" if stale else "VALIDATED_DATED_RECORDS")
    if stale:
        assert errors and not files
        page.expect_download.assert_not_called()
    else:
        assert not errors and len(files) == 2
        assert all((tmp_path / f["file"]).read_bytes() == data for f in files)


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
