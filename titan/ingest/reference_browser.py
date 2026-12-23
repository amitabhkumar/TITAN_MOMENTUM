"""Consume only the response to the visible NSE page or the explicit equity date filter."""
from datetime import datetime
from urllib.parse import parse_qs, urlsplit

from titan.common.nse_sources import WEB_ORIGIN, CA_PATH


def _match(actual, expected):
    try:
        url = urlsplit(actual)
        wanted = urlsplit(expected)
        if (url.scheme != "https" or url.netloc != urlsplit(WEB_ORIGIN).netloc
                or url.path != wanted.path or url.fragment or url.path not in (CA_PATH, "/api/etf")):
            return False
        query = parse_qs(url.query, keep_blank_values=True, strict_parsing=True)
        target = parse_qs(wanted.query, keep_blank_values=True, strict_parsing=True)
        return query == target and (target == {} if url.path == "/api/etf" else
                                    set(target) == {"from_date", "to_date", "index"}
                                    and target["index"] == ["equities"]
                                    and all(len(v) == 1 for v in target.values()))
    except (TypeError, ValueError):
        return False


def _choose(page, label, value):
    target = datetime.strptime(value, "%d-%m-%Y").date()
    date_box = page.locator(f'input[aria-labelledby="{label}"]:visible')
    date_box.locator("xpath=following-sibling::span[1]").click(timeout=5000)
    calendar = page.locator('.gj-picker[data-role="calendar"]:visible')
    calendar.wait_for(state="visible", timeout=5000)
    initial = int(calendar.get_attribute("year")) * 12 + int(calendar.get_attribute("month"))
    offset = target.year * 12 + target.month - 1 - initial
    if abs(offset) > 6:
        raise ValueError("Unexpected calendar range")
    arrow = "left" if offset < 0 else "right"
    for _ in range(abs(offset)):
        calendar.locator(f'[data-role="navigator"] i.fa-chevron-{arrow}').click(timeout=3000)
    calendar.locator(f'td[day="{target.day}"][month="{target.month - 1}"]'
                     f'[year="{target.year}"]:not(.other-month) div').click(timeout=4000)
    if date_box.input_value().strip() not in {target.strftime(fmt)
                                             for fmt in ("%d-%m-%Y", "%d-%b-%Y", "%d/%m/%Y")}:
        raise ValueError("Selected dates differ from the requested range")


def _page(page, path):
    doc = page.goto(WEB_ORIGIN + path, wait_until="domcontentloaded", timeout=45000)
    if doc is None or doc.status != 200 or not page.url.startswith(WEB_ORIGIN + "/"):
        raise PermissionError("NSE reference page unavailable")


def visible_response(context, expected):
    if not _match(expected, expected):
        raise ValueError("Unexpected NSE source")
    page = context.new_page()
    try:
        if urlsplit(expected).path == CA_PATH:
            _page(page, "/companies-listing/corporate-filings-actions")
            page.get_by_text("Custom", exact=True).filter(visible=True).click(timeout=12000)
            dates = parse_qs(urlsplit(expected).query)
            _choose(page, "EQfromCA", dates["from_date"][0])
            _choose(page, "EQtoCA", dates["to_date"][0])
            with page.expect_response(lambda r: _match(r.url, expected), timeout=30000) as event:
                page.locator("#btn-go-equity-date:visible").click(timeout=5000)
        else:
            with page.expect_response(lambda r: _match(r.url, expected), timeout=30000) as event:
                _page(page, "/market-data/exchange-traded-funds-etf")
        reply = event.value
        if reply.status != 200 or reply.request.method != "GET" or reply.request.redirected_from:
            raise PermissionError(f"NSE refused the dated page response ({reply.status})")
        body = reply.body()
        if not body or len(body) > 32_000_000 or body.lstrip().startswith(b"<"):
            raise ValueError("Unexpected NSE reference content")
        return reply.url, body
    finally:
        page.close()
