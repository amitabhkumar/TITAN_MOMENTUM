"""Consume only the response to the visible NSE page or the explicit equity date filter."""
from datetime import datetime
import json
import re
from urllib.parse import parse_qs, urlsplit

from titan.common.nse_sources import WEB_ORIGIN, CA_PATH
from titan.ingest.nse_reports import check_nse_access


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


def _tap(page, element):
    """Use the rendered control's centre. Scrolling after opening dismisses this picker."""
    element.wait_for(state="visible", timeout=6500)
    area = element.bounding_box(timeout=3000)
    if not area or min(area["height"], area["width"]) <= 0:
        raise ValueError("Missing calendar target")
    x = area["x"] + area["width"] / 2
    y = area["y"] + area["height"] / 2
    if not (0 < x < page.viewport_size["width"] and 0 < y < page.viewport_size["height"]):
        raise ValueError("Calendar target outside viewport")
    page.mouse.click(x, y)


def _choose(page, label, value):
    target = datetime.strptime(value, "%d-%m-%Y").date()
    date_box = page.locator(f'input[aria-labelledby="{label}"]:visible')
    guid = date_box.get_attribute("data-guid", timeout=6000)
    if not guid or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", guid):
        raise ValueError("Missing calendar identity")
    selector = f'.gj-picker[data-role="calendar"][guid="{guid}"]:visible'
    calendar = page.locator(selector)
    if not calendar.is_visible():
        _tap(page, date_box.locator("xpath=following-sibling::span[1]/button"))
    calendar.wait_for(state="visible", timeout=6500)
    initial = int(calendar.get_attribute("year")) * 12 + int(calendar.get_attribute("month"))
    offset = target.year * 12 + target.month - 1 - initial
    if abs(offset) > 6:
        raise ValueError("Unexpected calendar range")
    arrow = "left" if offset < 0 else "right"
    for step in range(1, abs(offset) + 1):
        _tap(page, calendar.locator(f'[data-role="navigator"] i.fa-chevron-{arrow}'))
        year, month = divmod(initial + (step if offset > 0 else -step), 12)
        page.locator(selector + f'[year="{year}"][month="{month}"]').wait_for(timeout=3500)
    _tap(page, calendar.locator(f'td[day="{target.day}"][month="{target.month - 1}"]'
                                f'[year="{target.year}"].current-month div'))
    if date_box.input_value().strip() != value:
        raise ValueError("Selected dates differ from the requested range")


ETF_PAGE = "/market-data/exchange-traded-funds-etf"
ETF_PANEL = "#market-data-tabs-tabpane-exchange-traded-funds-etf"


def _prior_edition(asof, observed, morning_session):
    from titan.common.calendar_gate import (IST, _load_calendar_year_metadata,
                                            load_exchange_calendar, previous_trading_day)
    local, stamp = observed.astimezone(IST), asof.astimezone(IST)
    if (morning_session != local.date().isoformat() or local.hour >= 9 or
            (stamp.hour, stamp.minute) < (15, 30)):
        return False
    covered, provisional = _load_calendar_year_metadata()
    holidays, special, files = load_exchange_calendar()
    return bool(files and {local.year, stamp.year} <= covered - provisional
                and local.weekday() < 5 and stamp.weekday() < 5
                and not {morning_session, stamp.date().isoformat()} & (set(holidays) | special)
                and stamp.date().isoformat() == previous_trading_day(morning_session))


def _weekly_close(asof, observed, weekly_session):
    """Saturday reference refresh only. Preserve the exact edition and its watermark."""
    from titan.common.calendar_gate import (IST, DEFAULT_CALENDAR_DIR, _load_calendar_year_metadata,
                                            load_exchange_calendar, previous_trading_day)
    local, stamp = observed.astimezone(IST), asof.astimezone(IST)
    day = stamp.date().isoformat()
    if (local.weekday() != 5 or local.hour >= 8 or weekly_session != local.date().isoformat()
            or stamp.weekday() >= 5 or (stamp.hour, stamp.minute) < (15, 30)):
        return False
    covered, provisional = _load_calendar_year_metadata()
    holidays, special, files = load_exchange_calendar()
    if not (files and {local.year, stamp.year} <= covered - provisional
            and day not in holidays and not any(day <= d <= weekly_session for d in special)
            and day == previous_trading_day(weekly_session)):
        return False
    for path in DEFAULT_CALENDAR_DIR.glob("*.json"):
        calendar = json.loads(path.read_bytes())
        if isinstance(calendar, dict) and any(day <= d <= weekly_session
                                             for d in calendar.get("pending_special_sessions", {})):
            return False
    return True


def _table(header, lines, asof, observed, *, morning_session=None, weekly_session=None):
    """Read the unfiltered table, including inactive rows. No category or fund guessing."""
    columns = [" ".join(c.split()).upper() for c in header]
    if len(columns) < 4 or columns[:4] != ["SYMBOL", "UNDERLYING ASSET", "CATEGORY", "SUB-CATEGORY"]:
        raise ValueError("Unknown ETF table schema")
    if not asof or asof.utcoffset() is None or observed.utcoffset() is None or asof > observed:
        raise ValueError("Invalid ETF timestamp")
    from titan.common.calendar_gate import IST
    asof, observed = asof.astimezone(IST), observed.astimezone(IST)
    prior = asof.date() != observed.date()
    if weekly_session is not None and (morning_session or not _weekly_close(asof, observed, weekly_session)):
        raise ValueError("Unconfirmed prior close for Saturday ETF review")
    if prior and weekly_session is None and not _prior_edition(asof, observed, morning_session):
        raise ValueError(f"Unexpected ETF edition {asof.isoformat()} at {observed.isoformat()}")
    rows = []
    totals = 0
    seen = set()
    for line in lines:
        cells = [c.strip() for c in line.split("\t")]
        if len(cells) != len(columns):
            raise ValueError("Incomplete ETF row")
        symbol = cells[0].strip().upper()
        if symbol == "TOTAL":
            totals += 1
            continue
        if symbol in seen or not re.fullmatch(r"[A-Z0-9][A-Z0-9_.&-]{0,39}", symbol):
            raise ValueError("Invalid or duplicate ETF symbol")
        seen.add(symbol)
        rows.append({"symbol":symbol, "assets":cells[1], "category":cells[2], "subcategory":cells[3]})
    if totals != 1 or not rows:
        raise ValueError("ETF totals or constituents missing")
    return {"data":rows, "as_of":asof.isoformat(), "raw_count":len(lines),
            "edition_scope":"PRIOR_CLOSE_EXCLUSIONS_ONLY" if prior else "SAME_DAY"}


def _funds(page, *, morning_session=None, weekly_session=None):
    from zoneinfo import ZoneInfo
    zone = ZoneInfo("Asia/Kolkata")
    _page(page, ETF_PAGE)
    panel = page.locator(ETF_PANEL + ":visible")
    panel.get_by_text("All Exchange Traded Fund", exact=True).first.wait_for(timeout=20000)
    table = panel.locator("table.marketTable:visible")
    table.locator("tbody tr").nth(1).wait_for(state="attached", timeout=20000)
    label = panel.inner_text(timeout=5000)
    stamps = re.findall(r"As\s+on\s+(\d{2}-[A-Za-z]{3}-\d{4}\s+\d{2}:\d{2}:\d{2})\s+IST", label, re.I)
    if len(stamps) != 1:
        raise ValueError("Ambiguous ETF edition")
    asof = datetime.strptime(stamps[0], "%d-%b-%Y %H:%M:%S").replace(tzinfo=zone)
    header = table.locator("thead th").all_inner_texts()
    body = table.locator("tbody tr")
    lines = body.all_inner_texts()
    if body.count() != len(lines) or not all(lines) or panel.locator('[aria-label="Next"]:visible').count():
        raise ValueError("Incomplete or paginated ETF table")
    payload = _table(header, lines, asof, datetime.now(zone), morning_session=morning_session, **({"weekly_session": weekly_session} if weekly_session else {}))
    counts = re.findall(r"(?:Advances|Declines|Unchanged)\s+([0-9,]+)", label, re.I)
    if len(counts) != 3 or sum(int(n.replace(",", "")) for n in counts) != len(payload["data"]):
        raise ValueError("ETF market breadth differs from visible constituents")
    return WEB_ORIGIN + ETF_PAGE, json.dumps(payload, ensure_ascii=False).encode()


def _page(page, path):
    doc = page.goto(WEB_ORIGIN + path, wait_until="domcontentloaded", timeout=45000)
    check_nse_access(WEB_ORIGIN + path, doc.status if doc is not None else None)
    if doc is None or doc.status != 200 or not page.url.startswith(WEB_ORIGIN + "/"):
        raise PermissionError("NSE reference page unavailable")


def visible_response(context, expected, *, morning_session=None, weekly_session=None):
    if not _match(expected, expected):
        raise ValueError("Unexpected NSE source")
    page = context.new_page()
    try:
        page.set_viewport_size({"width": 1600, "height": 1680})
        if urlsplit(expected).path == CA_PATH:
            _page(page, "/companies-listing/corporate-filings-actions")
            custom = page.get_by_role("link", name="Custom", exact=True).filter(visible=True)
            custom.scroll_into_view_if_needed(timeout=12000)
            _tap(page, custom)
            dates = parse_qs(urlsplit(expected).query)
            _choose(page, "EQfromCA", dates["from_date"][0])
            _choose(page, "EQtoCA", dates["to_date"][0])
            with page.expect_response(lambda r: _match(r.url, expected), timeout=30000) as event:
                page.locator("#btn-go-equity-date:visible").click(timeout=5000)
        else:
            return _funds(page, morning_session=morning_session, **({"weekly_session": weekly_session} if weekly_session else {}))
        reply = event.value
        check_nse_access(expected, reply.status)
        if reply.status != 200 or reply.request.method != "GET" or reply.request.redirected_from:
            raise PermissionError(f"NSE refused the dated page response ({reply.status})")
        body = reply.body()
        if not body or len(body) > 32_000_000 or body.lstrip().startswith(b"<"):
            raise ValueError("Unexpected NSE reference content")
        items = json.loads(body)
        if not isinstance(items, list) or not items:
            raise ValueError("Missing action rows")
        total = re.compile(r"Displaying\s+1\s*[-–]\s*\d+\s+of\s+" + f"{len(items):,}".replace(",", ",?") + r"\s+records", re.I)
        tally = page.locator("#displayTotalRecordTextCFcorpactionsEquity:visible")
        tally.filter(has_text=total).wait_for(timeout=12000)
        return reply.url, body
    finally:
        page.close()
