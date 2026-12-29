"""Synthetic response bytes from a fake page, no network access."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.ingest import bse_data as bse


DAY = "2025-01-14"
DATE = "14/01/2025"
API = "https://api.bseindia.com/BseIndiaAPI/api/BulkDealData_ng/w"
EMPTY = b'{"Table":[]}'
DATA = b'{"Table":[{"DEAL_DATE":"2025-01-14T00:00:00","SCRIP_CODE":123456,"PRICE":11,"QUANTITY":30.0,"CLIENT_NAME":"Example","scripname":"ABC","TRANSACTION_TYPE":"P"}]}'


class BoundDeals(TestCase):
    def collect(self, raw, *, url=None, adjust=None, add=None, deny=False, market=True):
        self.state = dict(access_errors=[])
        page, events = Mock(), []
        controls = {s: Mock() for s in ("#SelectDeal","#checkId","#from","#to")}
        page.locator.side_effect = controls.__getitem__
        controls["#SelectDeal"].input_value.side_effect = ["1", "2"]
        controls["#checkId"].count.return_value = int(market)
        controls["#checkId"].is_checked.return_value = True
        controls["#from"].input_value.return_value = DATE
        controls["#to"].input_value.return_value = DATE
        self.clicks = 0

        def submit(tab):
            self.clicks += 1
            n = self.clicks
            if deny:
                self.state["access_errors"].append({"status":403})
                return
            # Undated helper is part of ordinary UI operation and never qualifies.
            events.append(dict(url=API.replace("BulkDeal", "BlockDeal")+"?Scode=", http_status=200))
            source = API+f"?DealType={n}&sc_code=&FDate={DATE}&TDate={DATE}"
            body = DATA if n == 1 else raw
            item = dict(url=(url(source) if url and n == 2 else source), method="GET",
                        http_status=200,response_observed_at=bse.now(), retrieved_at=bse.now(),
                        **bse.write_blob(folder, f"response_{n:03d}.json", body))
            if n == 2 and adjust:
                adjust(item)
            events.append(item)
            if n == 2 and add:
                add(events, item)

        with TemporaryDirectory() as work, patch.object(bse, "submit", side_effect=submit), \
              patch.object(bse,"fill_dates",return_value=["from","to"]), \
              patch.object(bse,"snapshot_page",return_value={"links":[]}):
            folder = Path(work)
            bse.adapt(None,page,"bulk_block",DAY,folder,events,self.state)
        self.assertEqual(self.clicks,2)
        return self.state["deal_types"][1]["status"]

    def test_bound_original_either_explicit_empty_or_records(self):
        self.assertEqual(self.collect(EMPTY), "EMPTY_RESPONSE")
        self.assertEqual(self.state["status"],"VALIDATED_DATED_RECORDS")
        self.assertEqual(self.collect(DATA), "VALIDATED_DATED_RECORDS")
        self.assertEqual(len(self.state["exports"]),2)

    def test_each_row_requires_a_valid_party_side_quantity_and_price(self):
        valid = json.loads(DATA)["Table"][0]
        for key, bad in (("QUANTITY", -1), ("QUANTITY", 0.4), ("PRICE", None),
                         ("PRICE", True), ("PRICE", "NaN"), ("PRICE", 0),
                         ("CLIENT_NAME", " "), ("scripname", None),
                         ("SCRIP_CODE", None), ("SCRIP_CODE", 12345), ("TRANSACTION_TYPE", "?")):
            with self.subTest(key=key, bad=bad):
                raw = json.dumps({"Table": [valid, {**valid, key: bad}]}).encode()
                self.assertEqual(self.collect(raw), "FAILED")
                self.assertEqual(self.state["status"], "PARTIAL")

    def test_unscoped_or_ambiguous_response_cannot_establish_zero(self):
        for change in (lambda u:u.replace("api.bseindia.com","example.org"),
                       lambda u:u.replace("sc_code=","sc_code=123456"),
                       lambda u:u.replace("sc_code=&",""),
                       lambda u:u.replace("DealType=2","DealType=1"),
                       lambda u:u.replace("FDate=14","FDate=13"),
                       lambda u:u.replace("TDate=14","TDate=13"),
                       lambda u:u+"&DealType=2", lambda u:u+"&extra=all",
                       lambda u:u+"#bad"):
            with self.subTest(change=change):
                self.assertEqual(self.collect(EMPTY,url=change),"FAILED")
                self.assertEqual(self.state["status"],"PARTIAL")
        self.assertEqual(self.collect(EMPTY, add=lambda a,x:a.append(x.copy())),"FAILED")

    def test_null_missing_altered_stale_or_denied_data(self):
        for raw in (b'{}', b'{"Table":null}', b'{"Table":[],"Table":[]}', b'{"Table":[],"Error":true}',
                    b'{"Table":false}', DATA.replace(b"01-14",b"01-13")):
            with self.subTest(raw=raw):
                self.assertEqual(self.collect(raw),"FAILED")
        for update in (dict(method="POST"),dict(http_status=403),dict(sha256="0"*64),
                       dict(bytes=5),dict(response_observed_at=DAY+"T00:00:00+05:30"),
                       dict(retrieved_at="2099-01-01T00:00:00+05:30")):
            with self.subTest(update=update):
                self.assertEqual(self.collect(EMPTY,adjust=lambda x:x.update(update)),"FAILED")
        with self.assertRaises(PermissionError):
            self.collect(EMPTY,deny=True)
        self.assertEqual(self.clicks,1)
        with self.assertRaises(ValueError):
            self.collect(EMPTY,market=False)
        self.assertEqual(self.clicks,0)
