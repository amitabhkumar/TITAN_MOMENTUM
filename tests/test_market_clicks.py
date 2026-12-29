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


class ArchiveReceiptTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.p = Page(Path(tmp.name, 'test.csv'))
        self.p.path.write_bytes(b'synthetic,columns')
        self.india = items[0][2].replace('.com/', '.in/')

    def test_visible_in_exact_host(self):
        self.p.url = 'https://www.nseindia.in/all-reports'
        self.p.link = self.india
        res = _market_clicks(self.p, items[:1])
        self.assertEqual(res['equity_delivery'], (b'synthetic,columns', None))
        obs = res.observations['equity_delivery']
        self.assertEqual(obs['download_url'], self.india)
        self.assertEqual(obs['file_http_statuses'], [])
        self.assertEqual(self.p.clicks, [E])

    def test_index_archive_in(self):
        self.p.link = items[1][2].replace('.com/', '.in/')
        res = _market_clicks(self.p, items[1:])
        self.assertIsNone(res['indices'][1])
        self.assertEqual(self.p.clicks, [I])

    def test_domain_path_and_query_variants_denied(self):
        for link in [self.india + '?key=private', self.india+'#ref', self.india.replace('https:', 'http:'),
                     self.india.replace('.in/', '.in.test/'), self.india.replace('.in/', '.in:8443/'),
                     self.india.replace('products/', ''), self.india.replace('://', '://private@'),
                     self.india.replace('/content/', '/content/../content/'), self.india.replace('12', '13')]:
            self.p.link = link
            self.p.clicks.clear()
            result = _market_clicks(self.p, items)
            self.assertEqual(self.p.clicks, [E])
            self.assertIsInstance(result['equity_delivery'][1], PermissionError)
            self.assertNotIn('private', str(result.observations))
            self.assertEqual(result.observations['indices']['state'], 'NOT_ATTEMPTED')

    def test_wrong_suggested_name_held(self):
        self.p.link, self.p.override = self.india, 'previous.csv'
        result = _market_clicks(self.p, items)
        obs = result.observations['equity_delivery']
        self.assertTrue(obs['exact_url'])
        self.assertFalse(obs['exact_filename'])
        self.assertIsNone(result['equity_delivery'][0])

    def test_http_denials_distinct_from_navigation(self):
        for status in [401, 403, 404, 429, 503]:
            self.p.on = lambda event, fn: fn(SimpleNamespace(url=self.india, status=status))
            self.p.remove_listener = lambda *args: None
            result = _market_clicks(self.p, items)
            obs = result.observations['equity_delivery']
            self.assertEqual(obs['page_http_status'], 200)
            self.assertEqual(obs['file_http_statuses'], [status])
            self.assertIn(str(status), str(result['equity_delivery'][1]))
            self.assertIsNone(result['indices'][0])

    def test_page_status_no_claim_of_file_request(self):
        self.p.status = 403
        result = _market_clicks(self.p, items)
        self.assertEqual(result.observations['indices'], dict(page_http_status=403, state="PAGE_FAILED"))
        self.assertFalse(self.p.clicks)

    def test_alternate_host_date_checked_and_receipted(self):
        from unittest.mock import patch
        from datetime import datetime
        from titan.ingest import nse_market_data as nse
        self.p.link = items[1][2].replace('.com/', '.in/')
        self.p.path.write_bytes(b'Index Name,Index Date,Closing Index Value\nExample,12-03-2025,1\n')
        with patch.object(nse, 'plan', return_value=(datetime(2025, 3, 12).date(), 'READY', items[1:])), \
             patch.object(nse, '_fetch_all_playwright', side_effect=lambda plan: _market_clicks(self.p, plan)):
            row = nse.collect(datetime(2025, 3, 12), self.p.path.parent)['datasets'][0]
            self.assertEqual(row['status'], 'VALIDATED_DATED_CSV')
            self.assertEqual(row['source'], self.p.link)
            self.assertEqual(row['retrieval_utc'], row['observation']['received_at_utc'])
            self.p.path.write_bytes(b'Index Name,Index Date,Closing Index Value\nExample,11-03-2025,1\n')
            row = nse.collect(datetime(2025, 3, 12), self.p.path.parent)['datasets'][0]
            self.assertEqual(row['status'], 'UNAVAILABLE_REQUIRED_DATE')
