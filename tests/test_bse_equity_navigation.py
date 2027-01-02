"""Offline controls for the two additional BSE navigation clicks. No network or browser."""
from datetime import date
import os
from pathlib import Path
import sys
import tempfile
from types import ModuleType, SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch
from urllib.parse import urljoin

from test_bse_markets_navigation import HOME, DEST, Page, StrictMatchError, bse, link

# Every Equity success case is synthetic. The saved announcements UI did not have an Equity menu.
EQUITY = DEST + "/Equity"
BHAV = DEST + "/MarketInfo/BhavCopy"
QIP = link("QIP Equity", "/corporates/qip")
WATCH = link("Equity Market Watch", "/eqstreamer/StreamerMarketwatch?flag=1")
DAILY = link("Daily Bhav Copy", BHAV)
MENU = link("Equity", "/markets/Equity")
BANNER = link("Research Conference for Securities Markets", "https://www.nism.ac.in/")


def fake(url, *links, replacement=None):
    page = Page(*links, replacement=replacement)
    page.url = url
    return page


class TestEquity(TestCase):
    def reject(self, *links, url=DEST, replacement=None):
        page = fake(url, *links, replacement=replacement)
        with self.assertRaises((StrictMatchError, RuntimeError)):
            bse._click_equity(page)
        self.assertEqual(page.clicks, [])

    def test_exact_visible_menu_wins_among_decoys(self):
        page = fake(DEST, QIP, WATCH, MENU, DAILY)
        self.assertEqual(bse._click_equity(page), EQUITY)
        self.assertEqual(page.clicks, [MENU])

    def test_same_page_tab(self):
        tab = link("Equity", "#equity", base=DEST)
        page = fake(DEST, tab)
        self.assertEqual(bse._click_equity(page), DEST + "#equity")
        self.assertEqual(page.clicks, [tab])

    def test_absolute_lowercase_segment(self):
        entry = link("  Equity\n", DEST + "/equity/")
        page = fake(DEST + "/", entry)
        self.assertEqual(bse._click_equity(page), DEST + "/equity/")
        self.assertEqual(page.clicks, [entry])

    def test_no_exact_label(self):
        self.reject(QIP, WATCH, DAILY)
        self.reject(link("QIP Equity", EQUITY), link("Equity Market Watch", EQUITY))

    def test_ambiguous_labels(self):
        self.reject(MENU, link("Equity", EQUITY))
        self.reject(MENU, link("Equity", "https://outside.invalid"))

    def test_invisible(self):
        self.reject(link("Equity", EQUITY, visible=False), WATCH)

    def test_only_visible_wins(self):
        p = fake(DEST, link("Equity", EQUITY, visible=False), MENU)
        bse._click_equity(p)
        self.assertEqual(p.clicks, [MENU])

    def test_untrusted_markets_context(self):
        for url in (HOME, HOME + "corporates/ann", DEST + "?ad=1", "https://outside.invalid/markets",
                    "https://www.bseindia.com.outside.invalid/markets", "http://www.bseindia.com/markets"):
            with self.subTest(url=url):
                self.reject(MENU, url=url)

    def test_untrusted_base(self):
        self.reject(link("Equity", "/markets/Equity", base="https://outside.invalid"))

    def test_untrusted_or_unverified_target(self):
        for href in ("https://outside.invalid/markets/Equity", "https://www.bseindia.com@outside.invalid/markets/Equity",
                     "http://www.bseindia.com/markets/Equity", "javascript:void(0)", "#", "#other", "",
                     "/corporates/qip", "/markets/EquityWatch", "/eqstreamer/StreamerMarketwatch?flag=1",
                     "/markets/Equity?redirect=bad", "/markets/Equity/%2e%2e", "/markets/Equity/'x", BHAV, None):
            with self.subTest(href=href):
                self.reject(link("Equity", href, base=DEST))

    def test_drift_between_verify_and_click(self):
        for replacement in ([QIP], [WATCH], [MENU, MENU], [link("Equity", "https://outside.invalid")],
                            [link("Equity", "/markets/Equity/another")], [link("Equity", EQUITY, False)]):
            with self.subTest(replacement=replacement):
                self.reject(MENU, replacement=replacement)


class TestBhav(TestCase):
    def reject(self, *links, url=EQUITY, replacement=None):
        p = fake(url, *links, replacement=replacement)
        with self.assertRaises((StrictMatchError, RuntimeError)):
            bse._click_bhav_copy(p, EQUITY)
        self.assertEqual(p.clicks, [])

    def test_daily_and_short_label(self):
        for choice in (DAILY, link("Bhav Copy", "/markets/MarketInfo/BhavCopy"), link(" Daily  Bhav\nCopy ", BHAV)):
            p = fake(EQUITY, WATCH, link("Historical Bhav Copy", BHAV), choice)
            bse._click_bhav_copy(p, EQUITY)
            self.assertEqual(p.clicks, [choice])

    def test_invisible(self):
        self.reject(link("Bhav Copy", BHAV, False))

    def test_duplicate_supported_labels(self):
        self.reject(DAILY, link("Bhav Copy", BHAV))
        self.reject(DAILY, link("Daily Bhav Copy", "/wrong"))

    def test_mismatching_landing_url(self):
        self.reject(DAILY, url=DEST)
        self.reject(DAILY, url="https://outside.invalid/markets/Equity")

    def test_inexact_label(self):
        self.reject(link("Bhav Copy Archive", BHAV), link("Monthly Bhav Copy", BHAV))

    def test_destination_guard(self):
        for href in ("https://outside.invalid/markets/MarketInfo/BhavCopy", BHAV + "/archive",
                     BHAV + "?ad=1", BHAV + "#news", BHAV.lower(), None, "javascript:void(0)"):
            with self.subTest(href=href):
                self.reject(link("Daily Bhav Copy", href))

    def test_replacement(self):
        self.reject(DAILY, replacement=[link("Daily Bhav Copy", "/wrong")])
        self.reject(DAILY, replacement=[DAILY, DAILY])


class MenuFlow(Page):
    """Synthetic navigation states. Expose only the links of the current menu."""
    def __init__(self, blocked_at=None, status=None, redirect_at=None):
        super().__init__(BANNER, link())
        self.url = HOME
        self.blocked_at = blocked_at
        self.status = status
        self.redirect_at = redirect_at
        self.goto = Mock()
        self.set_default_timeout = Mock()
        self.on = Mock()
        self.checked = []

    def locator(self, selector):
        if selector == "body":
            count = len(self.clicks)
            self.checked.append(count)
            if count == self.blocked_at and self.status:
                self.on.call_args.args[1](SimpleNamespace(url=self.url, status=self.status))
            denied = count == self.blocked_at and not self.status
            return SimpleNamespace(inner_text=lambda: "Verify you are human" if denied else "Ready")
        item = super().locator(selector)
        # The prior locator model records clicks through append(), here intercepted below.
        return item


class Clicks(list):
    def __init__(self, page):
        super().__init__()
        self.page = page

    def append(self, choice):
        super().append(choice)
        p = self.page
        p.url = ("https://outside.invalid/" if p.redirect_at == len(self) else
                 urljoin(choice["base"], choice["href"]))
        p.links = {1: [QIP, WATCH, MENU], 2: [link("Previous Bhav Copy", BHAV), DAILY], 3: []}[len(self)]


class DateFormReached(Exception):
    pass


class TestCollector(TestCase):
    def run_flow(self, expected, count, **kwargs):
        page = MenuFlow(**kwargs)
        page.clicks = Clicks(page)
        fake_api = ModuleType("playwright.sync_api")
        fake_api.TimeoutError = TimeoutError
        fake_api.sync_playwright = Mock()
        mgr = fake_api.sync_playwright.return_value
        mgr.__enter__ = Mock()
        mgr.__exit__ = Mock(return_value=False)
        launch = mgr.__enter__.return_value.chromium.launch
        browser = launch.return_value
        browser.new_context.return_value.new_page.return_value = page
        with patch.dict(sys.modules, {"playwright": ModuleType("playwright"), "playwright.sync_api": fake_api}), \
                patch.dict(os.environ, {"PLAYWRIGHT_HEADLESS": "false"}), \
                patch.object(bse, "wait_for_date_form", side_effect=DateFormReached) as date_form, \
                tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(expected):
                bse.collect([date(2027, 1, 1)], Path(tmp))
            if expected == DateFormReached:
                date_form.assert_called_once_with(page, date(2027, 1, 1), Path(tmp))
            else:
                date_form.assert_not_called()
            self.assertEqual(list(Path(tmp).iterdir()), [])
        page.goto.assert_called_once_with("https://www.bseindia.com", wait_until="domcontentloaded")
        self.assertEqual(page.checked, list(range(count + 1)))
        self.assertEqual(list(page.clicks), [link(), MENU, DAILY][:count])
        self.assertIs(launch.call_args.kwargs["headless"], False)
        browser.close.assert_called_once_with()

    def test_only_valid_chain_reaches_date_form(self):
        self.run_flow(DateFormReached, 3)

    def test_http_restriction_after_each_click(self):
        for count in (1, 2, 3):
            for status in (401, 403, 429):
                with self.subTest(count=count, status=status):
                    self.run_flow(bse.Blocked, count, blocked_at=count, status=status)

    def test_verification_page_after_each_click(self):
        for count in (1, 2, 3):
            with self.subTest(count=count):
                self.run_flow(bse.Blocked, count, blocked_at=count)

    def test_redirect_after_each_click(self):
        for count in (1, 2, 3):
            with self.subTest(count=count):
                self.run_flow(RuntimeError, count, redirect_at=count)
