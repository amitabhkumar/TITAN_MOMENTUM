"""Offline regression tests for archived source selection and previous-close continuity."""
import hashlib
import json
import unittest
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as Obj

from titan.common.calendar_gate import IST
from titan.storage.eod_history import build_eod_bundle
from titan.storage.eod_support import hydrate_support
from titan.storage.eod_sync import restore_nse_twins
from titan.pipeline.momentum_history import _bridge_matches
from titan.pipeline.route8 import check_cues, current_paths
from titan.pipeline.route8_state import WINDOWS


class ArchiveChecks(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.day = date(2026, 12, 17)
        self.src = self.base/"source"/str(self.day)
        self.target = self.base/"out"/"NSE"/str(self.day)
        self.stamp = "2026-12-17T20:00:00+05:30"
        self.ca = "reference_data/ca_feed_17122026.csv"

    def package(self, include, issuer="ONE", time=None):
        def put(name, value):
            path = self.src/name
            path.parent.mkdir(parents=True,exist_ok=True)
            path.write_text(value if isinstance(value,str) else json.dumps(value))
            return dict(file=path.name,sha256=hashlib.sha256(path.read_bytes()).hexdigest(),status="ok")
        quote = put("nse_market_data/sec_bhavdata_full_17122026.csv",
                    "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY\n"
                    "ONE,EQ,17-Dec-2026,101,101,106,99,104,400,200\n")
        quote.update(status="VALIDATED_DATED_CSV")
        put("nse_market_data/manifest.json",dict(report_date=str(self.day),finished_at=self.stamp,datasets=[quote]))
        equity = put("reference_data/EQUITY_L.csv",f"SYMBOL,SERIES,ISIN NUMBER\n{issuer},EQ,INE001A01001\n")
        ca = put(self.ca,"symbol,isin,ex_date,price_factor,ca_type,needs_manual_review\n")
        ca["source_url"]="https://www.nseindia.com/api/corporates-corporateActions?index=equities"
        put("reference_data/fetch_reference_data_summary.json",dict(generated_at_ist=self.stamp,
            fetches=dict(equity_l=equity,ca_feed=ca)))
        put("ingest_summary.json",dict(job="ingest-eod",date_tag=str(self.day),finished_at_ist=time or self.stamp))
        if not include:
            (self.src/self.ca).unlink()
        item=build_eod_bundle(self.src,"NSE")
        self.assertIsNotNone(item)
        return item

    def test_identical_required_members(self):
        rich,thin=self.package(True),self.package(False)
        for order in [[rich,thin],[thin,rich]]:
            self.assertEqual(restore_nse_twins(dict(order),self.target),rich[0])
            self.assertTrue((self.target/self.ca).is_file())

    def test_different_master_blocked(self):
        with self.assertRaises(ValueError):
            restore_nse_twins(dict([self.package(True),self.package(False,"TWO")]),self.target)
        self.assertFalse(self.target.exists())

    def test_different_timestamps_blocked(self):
        with self.assertRaises(ValueError):
            restore_nse_twins(dict([self.package(True),self.package(False,time="2026-12-17T21:00:00+05:30")]),self.target)

    def test_tampered_archive_blocked(self):
        rich,thin=self.package(True),self.package(False)
        with self.assertRaises(ValueError):
            restore_nse_twins({rich[0]:rich[1],thin[0]:thin[1]+b"x"},self.target)
        self.assertFalse(self.target.exists())

    def test_special_session_needs_both_legs(self):
        day, special, end = date(2026,11,6),date(2026,11,8),date(2026,11,9)
        evidence = {special:{"k":(None,Obj(close=105),100)}}
        for before,after,expected in [(100,105,True),(99,105,False),(100,106,False)]:
            self.assertIs(_bridge_matches(evidence,day,end,"k",before,after),expected)
        self.assertFalse(_bridge_matches(evidence,day,end,"unknown",100,105))

    def test_support_no_future_reads(self):
        files=[dict(name="core-v1_2026-12-17_20261218T143000000000Z_"+"f"*64+".zip",id="future")]
        clock=datetime(2026,12,18,8,30,tzinfo=IST)
        self.assertEqual(hydrate_support(Obj(),files,[self.day],self.base,clock),"Unavailable")

    def test_conflicting_support_no_download(self):
        files=[dict(name="core-v1_2026-12-17_20261217T143000000000Z_"+x*64+".zip",id=x) for x in "ab"]
        clock=datetime(2026,12,18,8,30,tzinfo=IST)
        self.assertEqual(hydrate_support(Obj(),files,[self.day],self.base,clock),"Conflicting supplements")


    def browser_receipt(self):
        from zipfile import ZipFile
        folder = self.src / "bse_data/delivery"
        folder.mkdir(parents=True)
        archive = folder / "00_SCBSEALL1712.zip"
        with ZipFile(archive, "w") as z:
            z.writestr("SCBSEALL1712.TXT", "data")
        body = archive.read_bytes()
        rec = dict(file=archive.name, sha256=hashlib.sha256(body).hexdigest(), method="browser_download",
                   source_url="https://www.bseindia.com/BSEDATA/gross/2026/SCBSEALL1712.zip",
                   retrieved_at=self.stamp, bytes=len(body),
                   validation=dict(format="zip",members=[dict(name="SCBSEALL1712.TXT",bytes=4)]))
        dataset = dict(dataset="delivery", status="VALIDATED_DATED_RECORDS", requested_report_date=str(self.day),
                       finished_at=self.stamp, downloads=[rec])
        run = dict(job="ingest-eod", date_tag=str(self.day), steps=dict(bse_data=dict(manifest=dict(datasets=[dataset]))))
        return run, rec, archive

    def test_browser_only_with_exact_receipt(self):
        from titan.storage.eod_support import staged_supplement
        run, rec, archive = self.browser_receipt()
        cutoff = datetime.fromisoformat(self.stamp)
        path = self.src / "ingest_summary.json"
        path.write_text(json.dumps(run))
        self.assertEqual(staged_supplement(self.src, cutoff)["SCBSEALL1712.zip"], archive.read_bytes())
        for override in [dict(http_status=403),dict(bytes=0),dict(retrieved_at="2026-12-17T21:00:00+05:30"),
                         dict(method="unverified"),dict(sha256="0"*64),dict(source_url="https://example.org/")]:
            old = dict(rec)
            rec.update(override)
            path.write_text(json.dumps(run))
            with self.assertRaises(ValueError):
                staged_supplement(self.src, cutoff)
            rec.clear()
            rec.update(old)

    def test_browser_changed_member(self):
        from titan.storage.eod_support import staged_supplement
        run, rec, _ = self.browser_receipt()
        rec["validation"]["members"][0]["name"] = "SCBSEALL1612.TXT"
        (self.src / "ingest_summary.json").write_text(json.dumps(run))
        with self.assertRaises(ValueError):
            staged_supplement(self.src,datetime.fromisoformat(self.stamp))

    def test_classification_timestamp(self):
        from titan.pipeline.route8 import current_paths
        v = dict(macro="a",sector="b",industry="c",basic_industry="d",classification_state="Verified")
        data = Obj(route8_ref={"id":["1","a","2","b","3","c","4","d"]}, classifications={"id":v},
                   classification_time=self.stamp,classification_blob=b"receipt")
        for observed, present in [("2026-12-16T20:00:00+05:30", False), (self.stamp, True),
                                  ("2026-12-17T21:00:00+05:30", False)]:
            v["observed"]=observed
            self.assertEqual("id" in current_paths(data,str(self.day),{},datetime.fromisoformat(self.stamp),[]),present)


    def test_recovery_requires_approved_receipt_and_time(self):
        import base64
        from unittest.mock import patch
        from titan.storage.eod_support import reviewed_delivery, REVIEWED_DELIVERY
        path = self.base / f"sop_v3_route8_delivery_{self.day}.json"
        record = dict(session=str(self.day),received_at=self.stamp,
                      url="https://www.bseindia.com/BSEDATA/gross/2026/SCBSEALL1712.zip",
                      content=base64.b64encode(b"body").decode(),sha256=hashlib.sha256(b"body").hexdigest())
        path.write_text(json.dumps(record))
        later = datetime.fromisoformat(self.stamp)
        self.assertIsNone(reviewed_delivery(self.base,self.day,later))
        with patch.dict(REVIEWED_DELIVERY, {str(self.day):hashlib.sha256(path.read_bytes()).hexdigest()}):
            self.assertEqual(reviewed_delivery(self.base,self.day,later),b"body")
            with self.assertRaises(ValueError):
                reviewed_delivery(self.base,self.day,later.replace(hour=19))
            path.write_text(json.dumps({**record,"received_at":self.stamp.replace("20:00","18:00")}))
            with self.assertRaises(ValueError):
                reviewed_delivery(self.base,self.day,later)

