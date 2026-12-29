import io
import tempfile
import unittest
import zipfile
from datetime import datetime
from pathlib import Path

from titan.ingest import bse_data as bse


class WeeklyVarTest(unittest.TestCase):
    target = "2026-12-18"

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def reports(self, *groups):
        downloads = []
        for i, (group, stamp, code) in enumerate(groups):
            name = f"archive_{i}.zip"
            body = io.BytesIO()
            with zipfile.ZipFile(body, "w") as z:
                z.writestr(f"gr{group}_{stamp}.csv", f"Scrip Code,ISIN\n{code},INE00000100{i}\n")
            downloads.append(dict(source_url=bse.ROOT + "/" + name, http_status=200,
                                  validation=bse.inspect_download(body.getvalue(), name),
                                  **bse.write_blob(self.root, name, body.getvalue())))
        return dict(downloads=downloads, archive_members=bse.extract_reference_files(self.root, downloads),
                    download_errors=[])

    def test_weekend_uses_last_session_and_tracks_each_original_archive(self):
        self.assertIn("var_margin", bse.EOD_DATASETS)
        clock = datetime.fromisoformat("2026-12-19T06:50:00+05:30")
        self.assertEqual(bse.dataset_dates(clock)["eod_date"], self.target)
        result = self.reports((1, "18122026", "500001"), (2, "20261218", "500002"))
        bse._var_groups(self.root, self.target, result)
        self.assertEqual(result["status"], "VALIDATED_SNAPSHOT")
        self.assertIn("unverified", result["coverage"])
        self.assertEqual(len(result["exports"]), 2)
        for export, item in zip(result["exports"], result["downloads"]):
            self.assertEqual(export["source_url"], item["source_url"])
            self.assertEqual(export["archive_sha256"], item["sha256"])

    def test_partial_stale_future_mixed_duplicate_or_invalid_groups_cannot_pass(self):
        g = (1, "18122026", "500001")
        for pair in [(), (g,), (g, g), (g, (2, "17122026", "500002")), (g, (2, "21122026", "500002")),
                     (g, (2, "18122026", "500001")), (g, (2, "18122026", "BAD")),
                     ((1, "17122026", "500001"), (2, "17122026", "500002"))]:
            with self.subTest(pair=pair):
                result = self.reports(*pair)
                bse._var_groups(self.root, self.target, result)
                self.assertEqual((result["status"], result["exports"]), ("PARTIAL", []))
                self.assertTrue(result["group_hold"])

    def test_corrupted_member_untrusted_origin_and_failed_download_cannot_advance(self):
        for cause in ("hash", "file", "host", "error"):
            with self.subTest(cause=cause):
                result = self.reports((1, "18122026", "500001"), (2, "18122026", "500002"))
                if cause == "hash":
                    result["downloads"][0]["sha256"] = "0" * 64
                elif cause == "file":
                    (self.root / result["archive_members"][0]["file"]).write_bytes(b"corrupt")
                elif cause == "host":
                    result["downloads"][0]["source_url"] = "https://bseindia.com.invalid/sample.zip"
                else:
                    result["download_errors"] = [{"error": "HTTP 403"}]
                bse._var_groups(self.root, self.target, result)
                self.assertNotIn(result["status"], bse.VALIDATED_STATUSES)
                self.assertEqual(result["exports"], [])
