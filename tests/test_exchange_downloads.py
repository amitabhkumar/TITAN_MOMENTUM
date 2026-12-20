"""Website provenance, dated reports and one-shot collection."""
from copy import deepcopy
from datetime import date
import gzip
import io
import zipfile
from unittest import TestCase
from unittest.mock import MagicMock
from titan.ingest.exchange_downloads import master_source,nse_payload,nse_archive_download,bse_pledge_control

DAY=date(2026,11,30)
NAME="NSE_CM_security_30112026.csv.gz"
ROOT="https://www.nseindia.in/all-reports"
LABEL="CM - MII - Security File (.gz) (NSE Listed securities)"
STAMP="2026-12-20T15:18:08+05:30"
DATA=gzip.compress(b'header\n')
def record():
    b=dict(filename=NAME,host="www.nseindia.in",origin="https",selected_date="30-Nov-2026",
           card=LABEL,source_page=ROOT,sha256="a"*64,received=STAMP)
    return dict(source_url=ROOT,filename=NAME,file_date=str(DAY),sha256="a"*64,retrieved_at=STAMP,browser_receipt=b)

class WebsiteTests(TestCase):
    def test_bind_every_receipt_field(self):
        r=record()
        self.assertTrue(master_source(r,DAY))
        for f in r["browser_receipt"]:
            x=deepcopy(r)
            x["browser_receipt"][f]="invalid"
            self.assertFalse(master_source(x,DAY),f)
        for f in r:
            x=deepcopy(r)
            del x[f]
            self.assertFalse(master_source(x,DAY),f)

    def test_preserve_legacy_without_mixing(self):
        r=record()
        r["source_url"]="https://nsearchives.nseindia.com/content/cm/"+NAME
        self.assertFalse(master_source(r,DAY))
        del r["browser_receipt"]
        self.assertTrue(master_source(r,str(DAY)))
        self.assertFalse(master_source(r,date(2026,12,1)))

    def test_exact_dated_report(self):
        self.assertEqual(nse_payload(NAME,DATA,DAY),DATA)
        for key,body in [(NAME,b"<html>"),("../"+NAME,DATA),(NAME.replace("3011","2911"),DATA)]:
            with self.assertRaises(ValueError):
                nse_payload(key,body,DAY)

    def test_reject_ambiguous_members(self):
        for files in [[NAME],["../"+NAME],[NAME,'other']]:
            stream=io.BytesIO()
            with zipfile.ZipFile(stream,'w') as z:
                for f in files:
                    z.writestr(f,DATA)
            if files==[NAME]:
                self.assertEqual(nse_payload("reports.zip",stream.getvalue(),DAY),DATA)
            else:
                with self.assertRaises(ValueError):
                    nse_payload("reports.zip",stream.getvalue(),DAY)

    def test_wrong_page_before_click(self):
        p=MagicMock(url=ROOT+".invalid")
        with self.assertRaises(ValueError):
            nse_archive_download(p,DAY,{})
        p.expect_download.assert_not_called()

    def test_calendar_before_click(self):
        p=MagicMock(url=ROOT,viewport_size={"width":1366,"height":768})
        n=p.locator.return_value
        n.get_attribute.side_effect=["2026","11"]
        n.locator.return_value.inner_text.return_value="November 2026"
        n.locator.return_value.count.return_value=1
        n.locator.return_value.bounding_box.return_value={"x":50,"y":50,"width":80,"height":20}
        n.input_value.return_value="30-Nov-2026"
        n.locator.return_value.inner_text.side_effect=["November 2026",LABEL]
        audit={}
        self.assertIs(nse_archive_download(p,DAY,audit),p.expect_download.return_value.__enter__.return_value.value)
        self.assertEqual(audit["selected_date"],"30-Nov-2026")
        self.assertEqual(p.mouse.click.call_count,2)
        self.assertEqual(p.expect_download.call_count,1)
        p.request.get.assert_not_called()

    def test_pledge_dated_totals(self):
        p=MagicMock()
        p.locator.return_value.inner_text.return_value=("As on, 18 Dec 2026 Download All Records. "
            "No. of Companies that have reported promoter pledge = 201 "
            "Value of promoters' pledged holding = 85,899.12 Crore")
        control=p.locator.return_value.filter.return_value
        control.count.return_value=1
        audit={}
        self.assertIs(bse_pledge_control(p,audit),control)
        self.assertEqual([audit[k]for k in ["scope","as_of","reported_count","reported_crore"]],
                         ["All","2026-12-18",201,"85,899.12"])
        p.locator.return_value.select_option.assert_not_called()

    def test_missing_data_is_not_an_access_denial(self):
        p=MagicMock()
        p.locator.return_value.inner_text.return_value="No Records Found"
        audit={}
        with self.assertRaises(ValueError):
            bse_pledge_control(p,audit)
        self.assertEqual(audit["scope"],"Upto 100")
        p.locator.return_value.select_option.assert_called_once_with(label="Upto 100")
        p.request.get.assert_not_called()
        p.reload.assert_not_called()

    def test_no_filter_on_denial(self):
        p=MagicMock()
        p.locator.return_value.inner_text.return_value="Access denied"
        with self.assertRaises(PermissionError):
            bse_pledge_control(p,{})
        p.locator.return_value.select_option.assert_not_called()
        p.expect_download.assert_not_called()
