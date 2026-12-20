import hashlib
import io
import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import MagicMock

from titan.ingest import bse_data as bse, var_margin as vm

TARGET = "2026-12-19"
ROOT = "https://www.bseindia.com/bsedata/varmargin/december2026"
PACKET = dict(Table=[dict(dt_tm="2026-12-01", File_Path=ROOT+".zip", File_Path_CSV=ROOT+"csv.zip")],
              Table1=[dict(scrip_cd=500001)])
PAGE = json.dumps(PACKET).encode()
SNAP = dict(links=[dict(text="Download Var Margin Group I for Dec 2026."+label, url=ROOT+ext)
                   for label, ext in [("csv", "csv.zip"), ("xls", ".zip")]])
API = "https://api.bseindia.com/BseIndiaAPI/api/VarMarginData_ng/w?groups=1&scrip="


def sample(g2="500002", include=True, extra=False, stamp="30112026"):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(f"gr1_{stamp}.csv", "Scrip Code,COMPANY_NAME,SERIES,ISIN\n500001,One,A,INE011H01014\n")
        if include:
            z.writestr(f"gr2_{stamp}.csv", f"SCRIP_CODE,COMPANY_NAME,SERIES,ISIN\n{g2},Two,B,INE081B01028\n")
        if extra:
            z.writestr("unrelated.csv", "invalid")
    return buf.getvalue()


class VarTests(unittest.TestCase):
    def test_edition(self):
        groups, audit = vm.reconcile(sample(), PAGE, TARGET)
        self.assertTrue(audit["aligned"])
        self.assertEqual(audit["group1"], 1)
        self.assertEqual(groups[2][0]["SCRIP_CODE"], "500002")
        self.assertEqual(vm.source_links(SNAP, PACKET, TARGET), [ROOT+"csv.zip", ROOT+".zip"])

    def test_snapshot_drift(self):
        alt = dict(PACKET, Table1=[dict(scrip_cd=500002)])
        _, proof = vm.reconcile(sample(), json.dumps(alt).encode(), TARGET)
        self.assertFalse(proof["aligned"])
        self.assertEqual(proof["cross_group"], ["500002"])
        self.assertEqual(proof["archive_only"], ["500001"])

    def test_bad_csv(self):
        for kw in [dict(g2="500001"), dict(g2="X"), dict(include=False), dict(extra=True), dict(stamp="31102026")]:
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                vm.archive(sample(**kw), TARGET)

    def test_stale(self):
        with self.assertRaises(ValueError):
            vm.reconcile(sample(), PAGE, "2027-01-02")

    def test_source_and_scope(self):
        self.assertTrue(vm.official_group_one(API))
        for url in (API+"500001", API.replace("groups=1", "groups=2"), API.replace("https", "http")):
            self.assertFalse(vm.official_group_one(url))
        for links in [[], SNAP["links"]*2, [dict(text="Download", url="https://www.bseindia.com/")]]:
            with self.assertRaises(ValueError):
                vm.source_links(dict(links=links), PACKET, TARGET)

    def test_single_wait(self):
        page = MagicMock()
        vm.wait_for_link(page)
        page.locator.return_value.first.wait_for.assert_called_once()
        page.reload.assert_not_called()

    def test_no_request_without_receipt(self):
        out = {}
        download = MagicMock()
        vm.capture(None, None, SNAP, [], TARGET, out, download, None, None)
        self.assertEqual(out["status"], "NO_DOWNLOAD_FOUND")
        download.assert_not_called()

    def test_collection_and_quarantine(self):
        for page_code, ok in ((500001, True), (500003, False)):
            with tempfile.TemporaryDirectory() as d:
                dest = Path(d)
                page = json.dumps(dict(PACKET, Table1=[dict(scrip_cd=page_code)])).encode()
                r = dict(url=API, http_status=200, method="GET", **bse.write_blob(dest, "response.json", page))
                def dl(ctx, path, urls):
                    return [dict(source_url=url, http_status=200, validation=dict(format="zip"),
                                 **bse.write_blob(path, str(i)+".zip", sample()))
                            for i, url in enumerate(urls)], []
                result = {}
                vm.capture(None, dest, SNAP, [r], TARGET, result, dl, bse.extract_reference_files, bse.export_rows)
                self.assertEqual(result["status"], "VALIDATED_SNAPSHOT" if ok else "PARTIAL")
                self.assertEqual(len(result["exports"]), 2)
                self.assertEqual(result["var_review"]["archive_sha256"], hashlib.sha256((dest / "0.zip").read_bytes()).hexdigest())

    def test_gap_and_no_leak(self):
        summary = dict(steps={"bse_weekly":dict(ok=False, status="PARTIAL", manifest=dict(datasets=[
            dict(dataset="var_margin", page_http_status=200, downloads=[], status="PARTIAL"),
            dict(dataset="other", status="FAILED", error="ValueError: sensitive details")]))})
        issues = vm.weekly_issues(summary)
        self.assertEqual(issues[1]["issue"], "NO_DATED_LINK_OR_RESPONSE")
        self.assertNotIn("sensitive", str(issues))

    def test_restore_checks_both_manifests(self):
        from copy import deepcopy
        _, proof = vm.reconcile(sample(), PAGE, TARGET)
        rec = dict(var_review=proof, downloads=[
            dict(http_status=200, source_url=ROOT+"csv.zip", sha256=proof["archive_sha256"]),
            dict(http_status=200, source_url=ROOT+".zip")],
            responses=[dict(url=API, method="GET", http_status=200, sha256=proof["response_sha256"])],
            exports=[dict(rows=1, source_url=ROOT+"csv.zip", files=[dict(file=f"var_group_{i}.csv")])
                     for i in [1,2]])
        vm.verify_receipt(rec, deepcopy(rec), TARGET)
        for key in ["var_review", "downloads", "responses"]:
            local = deepcopy(rec)
            del local[key]
            with self.assertRaises(ValueError):
                vm.verify_receipt(rec, local, TARGET)
        with self.assertRaises(ValueError):
            vm.verify_receipt(rec, rec, "2027-01-01")
        rec["exports"].pop()
        with self.assertRaises(ValueError):
            vm.verify_receipt(rec, rec, TARGET)
