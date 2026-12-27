"""Synthetic archives and an in-memory Drive double only."""
from datetime import date, datetime, timedelta
from hashlib import sha256
import gzip
import json
from pathlib import Path
from types import SimpleNamespace
from tempfile import TemporaryDirectory
import unittest

from titan.pipeline.sme_history import History
from titan.pipeline.sme_identity import extend


DAY = date(2026, 1, 6)
CUTOFF = datetime.fromisoformat("2026-01-06T23:00:00+05:30")
BAND = "sme_bands_complete_06012026.csv"
MASTER = "NSE_CM_security_06012026.csv.gz"


class Source:
    root_folder_id = "root"

    def __init__(self, root, deleted="N"):
        self.folder = root / "NSE" / str(DAY)
        self.folder.mkdir(parents=True)
        rows = b"TckrSymb,SctySrs,ISIN,DelFlg\nSMETEST,SM,INE123401001," + deleted.encode() + b"\n"
        self.files = {BAND: b"Symbol,Series,Name,Band\nSMETEST,SM,Synthetic Plc,5\n", MASTER: gzip.compress(rows)}
        domains = ("sme/content/price_band/archieves/", "content/cm/")
        self.items = [dict(filename=n, sha256=sha256(b).hexdigest(), bytes=len(b), rows=1,
                           report_date=str(DAY), file_date=str(DAY), status="VALIDATED_DOWNLOAD",
                           retrieved_at="2026-01-06T19:00:00+05:30",
                           source_url="https://nsearchives.nseindia.com/" + sub + n)
                      for (n, b), sub in zip(self.files.items(), domains)]
        self.items[1].update(csv_bytes=len(rows), csv_sha256=sha256(rows).hexdigest())
        self.reads = []
        self.save()

    def save(self):
        meta = dict(date_tag=str(DAY), job="ingest-eod", finished_at_ist="2026-01-06T20:00:00+05:30",
                    steps={"nse_reports": {"manifest": dict(report_date=str(DAY), datasets=self.items)}})
        (self.folder / "ingest_summary.json").write_text(json.dumps(meta))

    def list_folders(self, parent):
        child = {"root": "staging", "staging": "ingest-eod", "ingest-eod": str(DAY), str(DAY): "nse_reports"}[parent]
        return [dict(name=child, id=child)]

    def list_files(self, folder):
        assert folder == "nse_reports"
        return [dict(name=n, id=n) for n in self.files]

    def download_bytes(self, key):
        self.reads.append(key)
        return self.files[key]


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = Source(self.root)
        self.history = History(self.source)
        self.gaps = []

    def get(self, day=DAY, cutoff=CUTOFF):
        return self.history.get(self.root, day, cutoff, self.gaps)

    def test_exact_day_only_once_and_no_staging_writes(self):
        a = self.get()
        self.assertIs(self.get(), a)
        self.assertEqual(self.source.reads, [BAND, MASTER])
        self.assertEqual(a[0], {("SMETEST", "SM"): ("INE123401001", "Synthetic Plc")})
        self.assertIsNone(self.get(DAY - timedelta(days=1)))
        self.assertEqual(self.gaps, [])
        self.assertEqual([p.name for p in self.root.rglob("*") if p.is_file()], ["ingest_summary.json"])
        self.assertIsNone(self.get(cutoff=CUTOFF - timedelta(hours=4)))
        self.assertEqual(len(self.gaps), 1)

    def test_price_exactly_once_and_no_series_join(self):
        extra = self.get()
        row = SimpleNamespace(symbol="SMETEST", series="SM")
        for prices, count in (([], 0), ([row, row], 0), ([SimpleNamespace(symbol="SMETEST", series="ST")], 0),
                              ([row], 1)):
            symbols = {}
            extend(symbols, prices, extra, SimpleNamespace(sources=[], hashes={}), DAY)
            self.assertEqual(len(symbols), count)

    def test_bad_hash_is_held_once(self):
        self.source.files[MASTER] += b"!"
        self.assertIsNone(self.get())
        self.assertIsNone(self.get())
        self.assertEqual(len(self.source.reads), 2)
        self.assertTrue(self.gaps)

    def test_ambiguous_file_and_receipt(self):
        self.source.list_files = lambda _: [dict(name=n, id=n) for n in (BAND, MASTER, MASTER)]
        self.assertIsNone(self.get())
        self.assertFalse(self.source.reads)
        self.source.items.append(self.source.items[0])
        self.source.save()
        self.assertIsNone(self.get(cutoff=CUTOFF + timedelta(minutes=1)))
        self.assertFalse(self.source.reads)

    def test_deleted_is_not_evidence(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(History(Source(root, "Y")).get(root, DAY, CUTOFF, [])[0], {})

    def test_provider_failure_budget(self):
        def error(key):
            self.source.reads.append(key)
            raise OSError("private URL")
        self.source.download_bytes = error
        for n in range(3):
            self.assertIsNone(self.get(cutoff=CUTOFF + timedelta(minutes=n)))
        self.assertEqual(self.source.reads, [BAND, BAND])
        self.assertNotIn("private URL", str(self.gaps))
