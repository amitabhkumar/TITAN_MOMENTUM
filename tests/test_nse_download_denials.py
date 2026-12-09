from datetime import date
from unittest.mock import patch

import pytest

from titan.ingest import nse_deals, nse_reports


@pytest.fixture
def page(monkeypatch):
    def select_test_date(now, explicit):
        return date(2026, 12, 7), "ELIGIBLE_FOR_SINGLE_ATTEMPT"

    monkeypatch.setattr(nse_reports, "select_date", select_test_date)
    monkeypatch.setattr(nse_deals, "select_date", select_test_date)
    with patch("playwright.sync_api.sync_playwright") as playwright:
        browser = playwright.return_value.__enter__.return_value.chromium.launch.return_value
        page = browser.new_context.return_value.new_page.return_value
        page.url = "https://www.nseindia.com/all-reports"
        page.title.return_value = "All Reports"
        page.goto.return_value.status = 200
        yield page


@pytest.mark.parametrize("status,title", [(403, "Forbidden"), (200, "Access Denied")])
def test_reg1_recognizes_denial_before_waiting_for_card(page, tmp_path, status, title):
    page.goto.return_value.status = status
    page.title.return_value = title
    result = nse_reports.fetch_nse_all_reports(output_dir=tmp_path)

    assert result["status"] == "FAILED"
    assert "NSE access denied" in result["error"]
    assert result["reports_page"] == {"url": page.url, "status": status, "title": title}
    page.locator.assert_not_called()


def test_deals_recognizes_denied_page_with_zero_controls(page, tmp_path):
    state = {"title": "Access Denied", "ready": "complete", "matches": 0}
    page.evaluate.return_value = state
    result = nse_deals.run_nse_deals_ingest(output_dir=tmp_path)

    assert result["status"] == "PARTIAL_OR_BLOCKED"
    assert result["datasets"] == []
    assert "Access Denied" in result["navigation_error"]
    assert result["download_control_wait"]["before"] == state
    page.locator.assert_not_called()


def mock_deal_responses(page, responses):
    responses = iter(responses)
    requests = []

    def evaluate(script, argument):
        if "document.readyState" in script:
            return {"title": "Bulk Deals", "matches": 1}
        requests.append(argument)
        status, text = next(responses)
        return {"status": status, "text": text, "content_type": "text/plain"}

    page.evaluate.side_effect = evaluate
    return requests


@pytest.mark.parametrize("status", [401, 403, 429])
def test_deal_csv_denial_is_terminal(page, tmp_path, status):
    requests = mock_deal_responses(page, [(200, "official script"), (status, "Access Denied")])
    result = nse_deals.run_nse_deals_ingest(output_dir=tmp_path)

    assert len(requests) == 2
    assert len(result["datasets"]) == 1
    assert result["datasets"][0]["status"] == "BLOCKED"
    assert f"HTTP {status}" in result["navigation_error"]
    assert "NSE access denied" in result["navigation_error"]
    assert not list(tmp_path.glob("*.csv"))


def test_only_publish_deal_csv_after_validation(page, tmp_path):
    path = tmp_path / "bulk_deals_07122026.csv"
    header = "Date,Symbol,Security Name,Client Name,Buy / Sell,Quantity Traded,Trade Price / Wght. Avg. Price\n"
    original = header + "07-DEC-2026,X,X Ltd,Client,BUY,1,10\n"
    path.write_text(original)
    mock_deal_responses(page, [
        (200, "official script"), (200, "<html>error</html>"),
        (200, header), (200, '{"data": []}'),
    ])
    result = nse_deals.run_nse_deals_ingest(output_dir=tmp_path)

    assert path.read_text() == original
    assert [r["status"] for r in result["datasets"]] == ["BLOCKED", "CONFIRMED_EMPTY_DATE_EXPORT"]
    assert (tmp_path / "block_deals_07122026.csv").read_text() == header
