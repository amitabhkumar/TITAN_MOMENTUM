"""Synthetic. Does not open a browser or contact any provider."""
import unittest
from pathlib import Path
from types import SimpleNamespace
from contextlib import nullcontext
from tempfile import TemporaryDirectory
from titan.ingest.nse_market_data import _market_clicks

E = 'sec_bhavdata_full_12032025.csv'
I = 'ind_close_all_12032025.csv'
U = 'https://nsearchives.nseindia.com/'
items = [('equity_delivery', E, U+'products/content/'+E), ('indices', I, U+'content/indices/'+I)]


class Selection:
    def __init__(self, ui, kind, name=None):
        self.ui, self.kind, self.name = ui, kind, name
    def filter(self, **options):
        if "has" in options:
            self.name = options["has"]
        return self
    def count(self):
        if self.kind == 'tab':
            return self.ui.tabs
        if self.kind == 'button':
            return self.ui.buttons
        return self.ui.cards.get(self.name, 0)
    def inner_text(self):
        return self.ui.body
    def get_attribute(self, key):
        return 'false'
    def click(self):
        if self.kind == 'tab':
            self.ui.cards[I] = 1
            self.ui.selected += 1
        else:
            self.ui.clicks.append(self.name)
            self.ui.file = self.name
    def get_by_label(self, name, exact):
        assert name == 'Download File' and exact
        return Selection(self.ui, 'button', self.name)
    @property
    def first(self):
        return self
    def wait_for(self, **kwargs):
        return None


class Page:
    def __init__(self, path):
        self.path, self.status, self.body = path, 200, 'Reports'
        self.cards, self.clicks, self.selected, self.tabs, self.buttons = {E:1}, [], 0, 1, 1
        self.link = self.override = self.problem = None
        self.url = 'https://www.nseindia.com/all-reports'
    def goto(self, *args, **kwargs):
        return SimpleNamespace(status=self.status)
    def title(self):
        return 'All Reports'
    def locator(self, kind):
        return Selection(self, kind)
    def get_by_text(self, name, exact):
        assert exact
        return name
    def get_by_role(self, role, name):
        assert role == 'tab' and name.fullmatch("Indices")
        return Selection(self, role)
    def expect_download(self, timeout):
        return nullcontext(self)
    @property
    def value(self):
        return SimpleNamespace(url=self.link or next(u for k,n,u in items if n==self.file),
            suggested_filename=self.override or self.file, failure=lambda:self.problem, path=lambda:self.path)


class VisibleMarketTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.p = Page(Path(tmp.name, 'fixture.csv'))
        self.p.path.write_bytes(b'fixture,columns')
    def deny(self):
        self.assertTrue(all(v[0] is None and v[1] for v in _market_clicks(self.p,items).values()))
    def test_exact_visible(self):
        self.assertTrue(all(x[0] == b'fixture,columns' for x in _market_clicks(self.p,items).values()))
        self.assertEqual((self.p.clicks,self.p.selected),([E,I],1))
    def test_page_denied(self):
        for self.p.status in (403,401,429,503,None):
            self.deny()
        self.assertEqual(self.p.clicks,[])
    def test_interstitial(self):
        self.p.body='Verify you are human'
        self.deny()
        self.assertFalse(self.p.clicks)
    def test_ambiguous_card(self):
        self.p.cards[E]=2
        self.p.tabs=2
        self.deny()
        self.assertFalse(self.p.clicks)
    def test_hidden_and_missing(self):
        self.p.cards={'previous.csv':1}
        self.p.tabs=0
        self.deny()
        self.assertFalse(self.p.clicks)
    def test_ambiguous_download(self):
        self.p.buttons=2
        self.deny()
        self.assertFalse(self.p.clicks)
    def test_redirect(self):
        self.p.link='https://example.org/'+E
        self.deny()
        self.assertEqual(self.p.clicks,[E])
    def test_old_filename(self):
        self.p.override='previous.csv'
        self.deny()
        self.assertEqual(self.p.clicks,[E])
    def test_html(self):
        self.p.path.write_bytes(b'  <html>denied</html>')
        self.deny()
        self.assertEqual(self.p.clicks,[E])
    def test_transport(self):
        self.p.problem='failed'
        self.deny()
        self.assertEqual(self.p.clicks,[E])
    def test_partial(self):
        self.p.tabs=0
        res=_market_clicks(self.p,items)
        self.assertIsNone(res['equity_delivery'][1])
        self.assertIsNone(res['indices'][0])
        self.assertEqual(self.p.clicks,[E])
    def test_same_filename_wrong_page(self):
        self.p.url='https://example.org/all-reports'
        self.deny()
        self.assertFalse(self.p.clicks)
    def test_stale_inside_file(self):
        from titan.ingest.nse_market_data import validate
        from datetime import date
        with self.assertRaisesRegex(ValueError, 'Wrong or mixed'):
            validate(b'Index Name,Index Date,Closing Index Value\nTest,11-03-2025,1\n','indices',date(2025,3,12))
    def test_invalid_equity_schema(self):
        from titan.ingest.nse_market_data import validate
        from datetime import date
        with self.assertRaisesRegex(ValueError,'Required columns'):
            validate(b'SYMBOL,DATE1\nEXAMPLE,12-Mar-2025\n','equity_delivery',date(2025,3,12))
    def test_no_tab_switch_when_visible(self):
        self.p.cards[I]=1
        result=_market_clicks(self.p,items)
        self.assertEqual((self.p.clicks,self.p.selected),([E,I],0))
        self.assertIsNone(result['indices'][1])
