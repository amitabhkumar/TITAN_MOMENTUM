from copy import deepcopy
from unittest import TestCase
from unittest.mock import MagicMock
from pathlib import Path
from tempfile import TemporaryDirectory

from titan.pipeline.peer_results import change,common_basis
from titan.ingest.bse_data import _check_pledge_rows, pledge_csv


class PeerDefinitionTests(TestCase):
    def setUp(self):
        self.rows = {i:dict(isin=i,quarter_start="2026-07-01",quarter_end="2026-09-30",
                           basis="Consolidated",currency_unit="INR crore",income_measure="operating_revenue",
                           profit_measure="period_total",sales=1,net=-2) for i in ("INE001A01001","INE002A01001")}

    def test_attribution_or_income_mismatch(self):
        self.assertTrue(common_basis(self.rows))
        for k,v in dict(profit_measure="attributable_to_owners",basis="Standalone",
                        income_measure="total_income",currency_unit="INR lakh",
                        isin="INE002A01001",net=float('inf'),sales=True).items():
            t=deepcopy(self.rows)
            t["INE001A01001"][k]=v
            self.assertFalse(common_basis(t),k)

    def test_exact_quarter_and_missing_fields(self):
        for item in self.rows.values():
            item['quarter_start']='2026-04-01'
        self.assertFalse(common_basis(self.rows))
        for item in self.rows.values():
            item.update(quarter_start="2025-12-01",quarter_end="2026-02-28")
        self.assertTrue(common_basis(self.rows))
        del self.rows["INE001A01001"]["profit_measure"]
        self.assertFalse(common_basis(self.rows))

    def test_no_growth_percent_on_negative_or_zero_base(self):
        self.assertEqual(change(12,-3)["delta"],15)
        for x in (0,-3,None,False):
            self.assertIsNone(change(12,x)["pct"])
        self.assertEqual(change(12,10)["pct"],20)

    def test_pledge_parsing(self):
        rows=[dict(code="530943",pledge="0"), dict(code="500530",pledge="5,000")]
        _check_pledge_rows(rows,"code",["pledge"])
        for bad in (rows[0],dict(code="500001",pledge=""),dict(code="500001",pledge="n/a"),
                    dict(code="500001",pledge="1",third=None),dict(code="5000009",pledge="1")):
            with self.assertRaises(ValueError):
                _check_pledge_rows(rows+[bad],"code",["pledge"])

    def test_consolidated_download_clicks_once(self):
        with TemporaryDirectory() as folder:
            page=MagicMock(url="https://www.bseindia.com/corporates/pledge_new")
            control=page.locator.return_value.filter.return_value
            control.count.return_value=1
            download=page.expect_download.return_value.__enter__.return_value.value
            download.failure.return_value=None
            download.suggested_filename="consolidated.csv"
            download.url=page.url
            download.save_as.side_effect=lambda path:path.write_text(
                'Name of the Company (1),Promoter shares pledged\nIssuer(500001),100\n')
            result={}
            pledge_csv(page,"2026-12-19",Path(folder),result)
            self.assertIn('aria-label="download file" i',page.locator.call_args_list[0].args[0])
            control.click.assert_called_once()
            self.assertEqual(result["exports"][0]["rows"],1)
            self.assertFalse(result["historical_asof_verified"])

    def test_grid_preserved_but_never_proves_full_export(self):
        from titan.ingest.bse_data import pledge_json_fallback
        with TemporaryDirectory() as folder:
            page=MagicMock()
            p=Path(folder)/"pledges_official.csv"
            p.write_bytes(b"saved evidence")
            page.evaluate.side_effect=[
                {"status":200,"text":"{}"},
                {"status":200,"text":'{"Table":[{"CompanyName":"Example","ScripCode":"500001","Noofsharespledged":10}]}'}
            ]
            result={}
            pledge_json_fallback(page,Path(folder),[],result)
            self.assertEqual(result["status"],"PARTIAL")
            self.assertEqual(result["exports"][0]["rows"],1)
            self.assertEqual(p.read_bytes(),b"saved evidence")
