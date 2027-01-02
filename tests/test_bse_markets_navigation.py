"""Offline tests. No browser or external requests. See verify_navigation.py for snapshot checks."""
from datetime import date
from pathlib import Path
import re
import sys
import tempfile
from types import ModuleType, SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch
from urllib.parse import urljoin

from titan.ingest import bse_bhavcopy as bse


HOME = "https://www.bseindia.com/"
DEST = HOME + "markets"


def link(text="Markets", href=DEST, visible=True, base=HOME):
    return dict(text=text, href=href, visible=visible, base=base)


class StrictMatchError(LookupError):
    pass


class Locator:
    """Model strict resolution of the selector subset used by _click_markets."""
    def __init__(self, page, match):
        self.page = page
        self.match = match

    def filter(self, *, has_text):
        return Locator(self.page, lambda x: self.match(x) and has_text.search(x["text"]))

    def and_(self, other):
        return Locator(self.page, lambda x: self.match(x) and other.match(x))

    def one(self):
        selected = [x for x in self.page.links if self.match(x)]
        if len(selected) != 1:
            raise StrictMatchError(len(selected))
        return selected[0]

    def evaluate(self, js):
        assert js == "(a) => a.href"
        obj = self.one()
        result = urljoin(obj["base"], obj["href"])
        if self.page.replacement is not None:
            self.page.links = self.page.replacement
        return result

    def click(self):
        self.page.clicks.append(self.one())


class Page:
    def __init__(self, *links, replacement=None):
        self.links = links
        self.clicks = []
        self.replacement = replacement

    def locator(self, query):
        if query == "a[href]:visible":
            return Locator(self, lambda x: x["href"] is not None and x["visible"])
        options = [re.fullmatch(r'a\[href="([^"]+)"\]', s) for s in query.split(", ")]
        if not all(options):
            raise AssertionError("unexpected selector " + query)
        hrefs = {s[1] for s in options}
        return Locator(self, lambda x: x["href"] in hrefs)


class TestMarkets(TestCase):
    def reject(self, *links, replacement=None):
        page = Page(*links, replacement=replacement)
        with self.assertRaises((StrictMatchError, RuntimeError)):
            bse._click_markets(page)
        self.assertEqual(page.clicks, [])

    def test_conference_and_statistics_do_not_win_by_position(self):
        winner = link()
        page = Page(link("Research Conference – Securities Markets", "https://www.nism.ac.in/"),
                    link("Markets Statistics", "/markets/keystatics"), winner)
        bse._click_markets(page)
        self.assertEqual(page.clicks, [winner])

    def test_relative_link_surrounded_by_whitespace(self):
        winner = link("  Markets\n", "/markets")
        page = Page(winner)
        bse._click_markets(page)
        self.assertEqual(page.clicks, [winner])

    def test_hidden_duplicate_is_not_clicked(self):
        winner = link()
        page = Page(link(visible=False), winner)
        bse._click_markets(page)
        self.assertEqual(page.clicks, [winner])

    def test_no_candidate(self):
        self.reject()

    def test_hidden_only(self):
        self.reject(link(visible=False))

    def test_duplicate_visible(self):
        self.reject(link(), link(href="/markets"))

    def test_conflicting_visible_exact_labels(self):
        self.reject(link(), link(href="https://outside.example/markets"))

    def test_partial_text_even_on_correct_destination(self):
        self.reject(link("Securities Markets"), link("Markets Statistics"))

    def test_expected_label_on_external_site(self):
        self.reject(link(href="https://www.nism.ac.in/"))

    def test_relative_link_with_foreign_base(self):
        self.reject(link(href="/markets", base="https://outside.example"))

    def test_wrong_scheme_authority_or_path(self):
        for url in ("http://www.bseindia.com/markets", "https://www.bseindia.com.example/markets",
                    "https://www.bseindia.com@outside.example/markets", DEST + "/news",
                    DEST + "?ad=1", DEST + "#conference", "javascript:void(0)", None):
            with self.subTest(url=url):
                self.reject(link(href=url))

    def test_anchor_updated_between_identity_check_and_click(self):
        self.reject(link(), replacement=[link(href="https://outside.example/markets")])

    def test_duplicate_added_between_identity_check_and_click(self):
        self.reject(link(), replacement=[link(), link(href="/markets")])

    def test_text_changed_before_click(self):
        self.reject(link(), replacement=[link("Conference – Securities Markets")])


class TestCollectorGuard(TestCase):
    def simulate(self, before=False, status=None):
        page = Page(link())
        page.goto = Mock()
        page.on = Mock()
        page.set_default_timeout = Mock()
        menu = page.locator

        def lookup(selector):
            if selector == "body":
                body = Mock()
                if status is not None and page.clicks:
                    page.on.call_args.args[1](SimpleNamespace(url=DEST, status=status))
                body.inner_text.return_value = "Access denied" if (before or page.clicks and status is None) else "Ready"
                return body
            return menu(selector)

        page.locator = lookup
        fake = ModuleType("playwright.sync_api")
        fake.TimeoutError = TimeoutError
        fake.sync_playwright = Mock()
        cm = fake.sync_playwright.return_value
        cm.__enter__ = Mock()
        cm.__exit__ = Mock(return_value=False)
        chrome = cm.__enter__.return_value.chromium
        browser = chrome.launch.return_value
        browser.new_context.return_value.new_page.return_value = page
        with patch.dict(sys.modules, {"playwright": ModuleType("playwright"), "playwright.sync_api": fake}), \
                tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(bse.Blocked):
                bse.collect([date(2027, 1, 1)], Path(tmp))
        page.goto.assert_called_once_with("https://www.bseindia.com", wait_until="domcontentloaded")
        page.set_default_timeout.assert_called_once_with(30_000)
        browser.close.assert_called_once_with()
        self.assertEqual(len(page.clicks), 0 if before else 1)

    def test_denial_before_menu_prevents_click(self):
        self.simulate(before=True)

    def test_denial_after_menu_stops_before_equity(self):
        self.simulate()

    def test_restricted_response_after_menu_prevents_equity(self):
        for status in (401, 403, 429):
            with self.subTest(status=status):
                self.simulate(status=status)
