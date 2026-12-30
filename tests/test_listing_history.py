"""Synthetic two-session proof. No network, real issuers or private evidence."""
from copy import deepcopy
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as Row
from unittest import TestCase
from uuid import UUID

from titan.storage.listing_history import bridges

DAY = date(2025, 1, 7)
ISIN = "INEZZZZ01019"
NOW = "2025-01-08T07:43:00+05:30"
EMPTY = ({}, None, None)


def digest(s):
    return sha256(s.encode()).hexdigest()


def fixture():
    evidence = []

    def add(kind, **fields):
        evidence.append(dict(kind=kind, sha256=digest(kind), retrieved_at=NOW, **fields))

    for prefix, day, sym, price in (("nse_previous_", 6, "BEFORE", "15"), ("nse_", 7, "AFTER", "16")):
        url = "https://nsearchives.nseindia."
        common = dict(day=f"2025-01-0{day}", series="EQ", pack_sha256=digest(prefix))
        add(prefix + "master", **common, symbol=sym, isin=ISIN, instrument="77",
            marker="SYMBOL CHANGE" if day == 7 else "",
            source=url + f"com/content/cm/NSE_CM_security_0{day}012025.csv.gz")
        add(prefix + "price", **common, symbol="BEFORE", close=price, previous_close="15.00",
            source=url + f"in/products/content/sec_bhavdata_full_0{day}012025.csv")
    for i, key in enumerate(("nse_notice", "bse_notice"), 1):
        add(key, venue="BSE", code="999999", news_id=str(UUID(int=i)), manifest_sha256=digest("news"),
            public_at="2025-01-06T12:15:00+05:30",
            source="https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w?"
                   f"pageno={i}&strCat=-1&strPrevDate=20250106&strScrip=&strSearch=P&strToDate=20250106&strType=C&subcategory=-1")
        evidence[-1]["retrieved_at"] = "2025-01-07T07:00:00+05:30"
    bse = dict(day=str(DAY), code="999999", series="A")
    add("bse_price", **bse, symbol="BEFORE", isin=ISIN, manifest_sha256=digest("news"),
        source="https://www.bseindia.com/download/BhavCopy/Equity/BhavCopy_BSE_CM_0_0_0_20250107_F_0000.CSV")
    bse.update(source="https://www.bseindia.com/downloads/Help/file/scrip.zip", pack_sha256=digest("scrip"))
    add("bse_scrip", **bse, symbol="AFTER", member="SCRIP/BSE_EQ_SCRIP_07012025.csv")
    add("bse_reg1", **bse, symbol="BEFORE", member="SCRIP/REG1_IND070125.csv")
    change = dict(venue="NSE", series="EQ", old="BEFORE", new="AFTER", instrument="77", isin=ISIN,
                  known_at=NOW, price_day=str(DAY), master_day=str(DAY), observed_from="2025-01-06",
                  effective="2025-01-08", price_sha256=digest("nse_price"), master_sha256=digest("nse_master"),
                  evidence=evidence)
    return dict(version=1, changes=[change], prepared_at="2025-01-08T10:10:00+05:30")


class TestListingHistory(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "listings" / "symbol_history.json"
        self.path.parent.mkdir()
        self.pin = self.path.with_suffix(".sha256")
        self.doc = fixture()
        self.at = datetime.fromisoformat(self.doc["prepared_at"])
        self.ids = {("AFTER", "EQ"): ISIN, ("AFTER", "BE"): ISIN}
        self.prices = [Row(symbol="BEFORE", series="EQ", session_date=str(DAY), prev_close=15,
                           bar=Row(session_date=str(DAY), close=16),
                           validation=Row(is_valid=True, is_quarantined=False))]
        self.save()

    def save(self):
        self.path.write_text(json.dumps(self.doc))
        self.pin.write_text(sha256(self.path.read_bytes()).hexdigest() + "\n")

    def read(self, at=None, day=DAY):
        return bridges(self.root, day, at or self.at, digest("nse_price"), digest("nse_master"), self.ids, self.prices)

    def test_exact_match_and_unchanged_inputs(self):
        original = deepcopy((self.ids, self.prices, self.path.read_bytes()))
        expected = {("BEFORE", "EQ"): ("AFTER", "EQ", "77")}
        self.assertEqual(self.read(), (expected, self.at, self.pin.read_text().strip()))
        self.assertEqual(original, (self.ids, self.prices, self.path.read_bytes()))

    def test_as_of_date(self):
        self.assertEqual(self.read(at=self.at - timedelta(microseconds=1)), EMPTY)
        self.assertEqual(self.read(at=self.at.replace(tzinfo=None)), EMPTY)
        self.assertEqual(self.read(day=DAY + timedelta(days=1)), EMPTY)

    def test_optional_or_changed(self):
        self.pin.unlink()
        self.assertEqual(self.read(), EMPTY)
        self.save()
        self.path.write_bytes(self.path.read_bytes() + b" ")
        self.assertEqual(self.read(), EMPTY)
        self.path.unlink()
        self.assertEqual(self.read(), EMPTY)

    def test_invalid_or_duplicate_key(self):
        for bad in (b"{", b"[]", self.path.read_bytes().replace(b"{", b'{"version":1,', 1)):
            self.path.write_bytes(bad)
            self.pin.write_text(sha256(bad).hexdigest() + "\n")
            self.assertEqual(self.read(), EMPTY)

    def test_no_mapped_or_reused_symbol(self):
        for key in (("BEFORE", "EQ"), ("OTHER", "EQ")):
            self.ids[key] = ISIN
            self.assertEqual(self.read(), EMPTY)
            del self.ids[key]
        self.ids["AFTER", "EQ"] = "INEAAAA01019"
        self.assertEqual(self.read(), EMPTY)

    def test_ambiguous_price(self):
        for name in ("BEFORE", "AFTER"):
            self.prices.append(Row(symbol=name))
            self.assertEqual(self.read(), EMPTY)
            self.prices.pop()
        self.prices[0].prev_close = 1
        self.assertEqual(self.read(), EMPTY)

    def test_inconsistent_receipt(self):
        for key, bad in (("master_sha256", digest("other")), ("price_sha256", digest("other")),
                         ("instrument", "88"), ("series", "BE"), ("venue", "BSE"),
                         ("effective", str(DAY)), ("known_at", self.doc["prepared_at"])):
            self.doc = fixture()
            self.doc["changes"][0][key] = bad
            self.save()
            self.assertEqual(self.read(), EMPTY, key)

    def test_each_record_required(self):
        for i in range(9):
            self.doc = fixture()
            self.doc["changes"][0]["evidence"].pop(i)
            self.save()
            self.assertEqual(self.read(), EMPTY)

    def test_invalid_evidence_even_when_repinned(self):
        for i, field, bad in ((0, "isin", "INEAAAA01019"), (1, "close", "17"), (2, "marker", ""),
                              (3, "retrieved_at", "2025-01-07T09:00:00+05:30"), (4, "public_at", NOW),
                              (5, "source", "https://invalid.example/"), (6, "code", "999998"),
                              (7, "pack_sha256", digest("other")), (8, "member", "other")):
            self.doc = fixture()
            self.doc["changes"][0]["evidence"][i][field] = bad
            self.save()
            self.assertEqual(self.read(), EMPTY, field)
