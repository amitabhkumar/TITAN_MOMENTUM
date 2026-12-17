"""Offline collector regression checks. No browser, exchange or Drive calls."""
import json
import tempfile
import unittest
import zipfile
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from pathlib import Path
from titan.ingest import bse_data as b

D = "2026-12-16"
G = "https://www.bseindia.com/downloads1/List_of_GSM_Securities_16122026.CSV"
B = "https://www.bseindia.com/BSEDATA/gross/2026/SCBSEALL1612.zip"
API = "https://api.bseindia.com/BseIndiaAPI/api/"
GSM = API + "Mkt_eqt_eq_report_graded_serveil_GSM_ng/w"
REPORT = API + "GrossPosNS/w"
BAD = dict(url=b.ROOT+"/other", http_status=200, file="bad.json", capture_error="Not JSON")
CSV = b"Scrip Code,ISIN,GSM Stage\r\n500001,INE000A01011,I\r\n"

def snap(*urls):
    return {"links":[{"url":u,"text":""} for u in urls]}

def deliveryzip(date="16 Dec 2026"):
    mem=BytesIO()
    with zipfile.ZipFile(mem,"w") as z:
        z.writestr("SCBSEALL1612.TXT","DATE|SCRIP CODE|DELIVERY QTY|DAY'S VOLUME|DELV. PER.\n"+date+"|500001|15|60|25")
    return mem.getvalue()

class Reports(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.p = Path(folder.name)
        (self.p/"bad.json").write_bytes(b"(function example(){})()")
        self.r={}
        self.ctx=MagicMock()
        self.pg=MagicMock()
        self.pg.locator.return_value.count.return_value=0

    def run_report(self, key, urls, body, captures=None, http=200):
        if key != "asm":
            self.pg.url = b.ROOT + "/report"
            self.pg.goto.return_value = None if http == 200 else SimpleNamespace(status=http)
            temp = self.p / "browser"
            temp.write_bytes(body)
            download = self.pg.expect_download.return_value.__enter__.return_value.value
            download.url = B if key == "delivery" else G
            download.failure.return_value = None
            download.path.return_value = temp
        with patch.object(b,"snapshot_page",return_value=snap(*urls)), patch.object(b,"fill_dates",return_value=[]),patch.object(b,"submit"):
            b.adapt(self.ctx,self.pg,key,D,self.p,[BAD] if captures is None else captures,self.r)

    def test_delivery_ancillary_script(self):
        self.run_report("delivery",[B],deliveryzip())
        self.assertEqual(self.r["status"],"VALIDATED_DATED_RECORDS")
        self.assertEqual(self.r["excluded_capture_files"],["bad.json"])
        self.pg.goto.assert_called_once_with(B, referer=self.pg.url, wait_until="commit", timeout=30000)

    def test_gsm_ancillary_script(self):
        self.run_report("gsm",[G,G],CSV)
        self.assertEqual(self.r["status"],"VALIDATED_DATED_RECORDS")
        self.pg.goto.assert_called_once_with(G, referer=self.pg.url, wait_until="commit", timeout=30000)

    def test_gsm_api_only(self):
        (self.p/"api.json").write_text(json.dumps({"Table":[{"Url":G.replace(b.ROOT,"")}]}))
        self.run_report("gsm",[],CSV,[dict(url=GSM,file="api.json",http_status=200),BAD])
        self.assertEqual(self.r["download_candidates"],[G])

    def test_wrong_day(self):
        self.run_report("gsm",[G.replace("1612","1512")],CSV)
        self.pg.goto.assert_not_called()
        self.assertEqual(self.r["status"],"PARTIAL")
        self.assertIn(D,self.r["publication_gap"])

    def test_no_synthesized_file(self):
        self.run_report("delivery",[],b"")
        self.pg.goto.assert_not_called()
        self.assertEqual(self.r["status"],"PARTIAL")

    def test_wrong_host_or_path(self):
        self.run_report("delivery",[B.replace("www.","unlisted."),B.replace("/2026/","/2025/"),B+"?x=1"],b"")
        self.pg.goto.assert_not_called()

    def test_invalid_report_raises(self):
        for key,u,t in [("delivery",REPORT,B),("gsm",GSM,G)]:
            with self.assertRaisesRegex(ValueError,"report capture"):
                self.run_report(key,[t],b"",[dict(BAD,url=u)])
        self.pg.goto.assert_not_called()

    def test_invalid_report_body(self):
        with self.assertRaises(json.JSONDecodeError):
            self.run_report("delivery",[B],b"",[dict(url=REPORT,http_status=200,file="bad.json")])
        self.pg.goto.assert_not_called()

    def test_blocked_single_request(self):
        self.run_report("delivery",[B,B],b"",http=403)
        self.pg.goto.assert_called_once()
        self.assertEqual(self.r["status"],"PARTIAL")
        self.assertIn("403",str(self.r["download_errors"]))

    def test_unrelated_download_redirect(self):
        self.run_report("gsm",[G],CSV)
        self.pg.goto.assert_called_once()
        self.ctx.request.get.assert_not_called()
        event = self.pg.expect_download.return_value.__enter__.return_value
        event.value.url = "https://example.org/wrong.csv"
        with self.assertRaisesRegex(ValueError, "unexpected source"):
            b.download_dated_report(self.pg,self.p,G,"gsm",D)

    def test_gsm_rejects_duplicate_codes(self):
        self.run_report("gsm",[G],CSV + CSV.splitlines(keepends=True)[1])
        self.assertEqual(self.r["status"],"PARTIAL")
        self.assertFalse(self.r["exports"])

    def test_missing_stage_is_not_valid_gsm(self):
        self.run_report("gsm",[G],CSV.replace(b"GSM Stage",b"Unknown"))
        self.assertEqual(self.r["status"],"PARTIAL")

    def test_native_download_aborts_normal_navigation(self):
        from playwright.sync_api import Error
        self.pg.goto.side_effect = Error("Download is starting")
        self.run_report("delivery",[B],deliveryzip())
        self.pg.goto.assert_called_once()
        self.assertEqual(self.r["status"],"VALIDATED_DATED_RECORDS")

    def test_invalid_zip_member(self):
        f=BytesIO()
        with zipfile.ZipFile(f,"w") as z:
            z.writestr("SCBSEALL1512.TXT","old file")
        self.run_report("delivery",[B],f.getvalue())
        self.assertEqual(self.r["status"],"PARTIAL")
        self.assertFalse(self.r["exports"])

    def test_wrong_delivery_content_date(self):
        with self.assertRaisesRegex(ValueError,"record date"):
            self.run_report("delivery",[B],deliveryzip("15 Dec 2026"))

    def test_html_instead_of_zip(self):
        self.run_report("delivery",[B],b"<html>blocked")
        self.assertEqual(self.r["status"],"PARTIAL")
        self.assertFalse(self.r["exports"])

    def test_asm_one_stale_list_keeps_other_partial(self):
        page=self.pg
        page.url=b.ROOT+"/"
        short,long=MagicMock(),MagicMock()
        link=b.ROOT+"/downloads1/List_of_Long_Term_ASM_Securities_16122026.CSV"
        short.get_attribute.return_value=link.replace("Long","Short").replace("1612","1512")
        long.get_attribute.return_value=link
        page.get_by_role.side_effect=[short,long]
        tmp=self.p/"source"
        tmp.write_bytes(CSV)
        down=page.expect_download.return_value.__enter__.return_value.value
        down.path.return_value=tmp
        down.url=link
        down.failure.return_value=None
        self.run_report("asm",[],b"",[])
        short.click.assert_not_called()
        long.click.assert_called_once()
        self.assertEqual(self.r["status"],"PARTIAL")
        self.assertEqual(len(self.r["downloads"]),1)
        self.assertFalse(self.r["record_dates_match"])

if __name__ == "__main__":
    unittest.main()
