"""Synthetic cases only. No network, credentials or production records."""
from datetime import date,datetime
from types import SimpleNamespace as Obj
from unittest import TestCase
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import gzip
from hashlib import sha256

from titan.ingest import filing_archive as ar
from titan.pipeline.evidence_intake import collect, watch_rows, Watch, carried
from titan.pipeline.sme_identity import extend, read

ISIN = "INE0ABC01011"
KEY = "123456"
DATE = "2030-06-03"
TIME = DATE + "T12:00:00+05:30"
CUT = datetime.fromisoformat(DATE+"T14:00:00+05:30")
ROW = dict(news="doc-a",code=KEY,attachment="a.pdf",public=TIME,subject="Example",
           page_hash="c"*64,url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/a.pdf",
           collected=TIME,state="Listed")
NAME = "plan-20300603120000000000.json"
Q = dict(id="q1",kind="Settlement",isin=ISIN,source="earlier")
ARCHIVE = ar.request_key(ROW)+".zip"


class Files:
    def __init__(self, records):
        self.plan = ar.pack(dict(schema=ar.VERSION, case_sources=records, as_of=TIME))
        self.index = {NAME: [dict(name=NAME,id="plan",modifiedTime=TIME,
                                  description=ar.description(self.plan,NAME))],
                      ARCHIVE: [dict(name=ARCHIVE,id="archive",modifiedTime=TIME,
                          version="1",description=ar.description(b"example",ARCHIVE),
                          md5Checksum=ar.description(b"example",ARCHIVE).split(":")[-1])]}
        self.root_folder_id="root"
    def download_bytes(self, key):
        assert key=="plan"
        return self.plan
    def list_folders(self,key):
        return [dict(name="filing_evidence" if key=="root" else "bse_v1",id="folder")]
    def list_files(self,key):
        return [v for copies in self.index.values() for v in copies]


class Intake(TestCase):
    def setUp(self):
        self.entries=watch_rows([], [ROW], {KEY:ISIN}, True)
        self.f=Files(self.entries)
        self.ledger=dict(recorded_at=DATE+"T09:00:00+05:30",questions=[Q],primary={"resolved":{}})
        self.calls=0
    def inspect(self,c,item,x,q,cutoff,leads):
        self.calls+=1
        leads.append(dict(news=x["news"],isin=q["isin"]))
    def run_case(self):
        return collect(self.f,self.ledger,[],CUT,{},self.inspect)
    def test_expired_notice_is_still_a_lead(self):
        self.assertEqual(self.run_case(),([],set()))
        self.assertEqual(self.calls,1)
        self.assertFalse(self.ledger["primary"]["resolved"])
    def test_no_trust_without_capture(self):
        self.assertEqual(watch_rows([], [ROW], {KEY:ISIN},False),[])
        self.assertEqual(watch_rows([], [ROW], {},True),[])
    def test_later_document(self):
        self.f.index[ARCHIVE][0]["modifiedTime"]=DATE+"T16:00:00+05:30"
        self.assertEqual(self.run_case(),([],{"q1"}))
        self.assertEqual(self.calls,0)
    def test_no_duplicate_copy(self):
        self.f.index[ARCHIVE]*=2
        self.assertEqual(self.run_case(),([],{"q1"}))
    def test_corrupt_manifest(self):
        self.f.plan+=b" "
        with self.assertRaises(ValueError):
            self.run_case()
    def test_mapped_isin_changed(self):
        rows,held=carried(self.f,self.f.index,CUT,[Q],{KEY:"INE0DEF01022"})
        self.assertEqual((rows,held),([], {ISIN}))
    def test_changed_attachment(self):
        item=dict(ROW,attachment="b.pdf",url=ROW["url"].replace("a.pdf","b.pdf"))
        amended=watch_rows(self.entries,[item],{KEY:ISIN},True)
        self.assertTrue(amended[0]["conflict"])
    def test_reuse_only_identical_receipt(self):
        self.run_case()
        cache=Watch({},self.ledger)
        self.f=Files(watch_rows(self.entries,[],cache,True))
        self.run_case()
        self.assertEqual(self.calls,1)
        self.f.index[ARCHIVE][0]["version"]="2"
        self.run_case()
        self.assertEqual(self.calls,2)
    def test_versioned_question(self):
        self.run_case()
        self.f=Files(watch_rows(self.entries,[],Watch({},self.ledger),True))
        self.ledger["questions"]=[dict(Q,question="different")]
        self.run_case()
        self.assertEqual(self.calls,2)
    def test_legacy_plan(self):
        self.f=Files([])
        self.assertEqual(self.run_case(),([],set()))
        self.assertEqual(self.calls,0)


class Supplement(TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"ingest-eod"/DATE
        folder=self.path/"nse_reports"
        folder.mkdir(parents=True)
        self.fn="sme_bands_complete_03062030.csv"
        master="NSE_CM_security_03062030.csv.gz"
        raw=("TckrSymb,SctySrs,ISIN\nEXAMPLE,SM,"+ISIN+"\nTEST-RE,ST,INE0TST20011\n").encode()
        body=gzip.compress(raw)
        csv=b"Symbol,Series,Name,Band,Remarks\nEXAMPLE,SM,Synthetic,5,-\nTEST-RE,ST,Entitlement,2,-\n"
        datasets=[]
        for name,content,base in [(master,body,"content/cm/"),(self.fn,csv,"sme/content/price_band/archieves/")]:
            (folder/name).write_bytes(content)
            datasets.append(dict(filename=name,file_date=DATE,report_date=DATE,status="VALIDATED_DOWNLOAD",
                sha256=sha256(content).hexdigest(),bytes=len(content),retrieved_at=TIME,
                source_url="https://nsearchives.nseindia.com/"+base+name,rows=2,
                csv_bytes=len(raw),csv_sha256=sha256(raw).hexdigest()))
        manifest=dict(report_date=DATE,datasets=datasets)
        meta=dict(steps={"nse_reports":{"manifest":manifest}},job="ingest-eod",date_tag=DATE,finished_at_ist=TIME)
        (self.path/"ingest_summary.json").write_text(json.dumps(meta))
    def overlay(self):return read(self.path,date.fromisoformat(DATE),CUT)
    def test_exact_sme(self):
        proof=self.overlay()
        self.assertEqual(list(proof[0]),[("EXAMPLE","SM")])
        symbols={}
        extend(symbols,[Obj(symbol="EXAMPLE",series="SM")],proof,Obj(sources=[],hashes={}),DATE)
        self.assertEqual(symbols["EXAMPLE","SM"][0].isin,ISIN)
    def test_no_splicing(self):
        for rows in ([],[Obj(symbol="EXAMPLE",series="ST")],[Obj(symbol="EXAMPLE",series="SM")]*2):
            symbols={}
            extend(symbols,rows,self.overlay(),Obj(sources=[],hashes={}),DATE)
            self.assertFalse(symbols)
    def test_protect_existing(self):
        symbols={("EXAMPLE","EQ"):[Obj(isin="INE0DEF01022")]}
        extend(symbols,[Obj(symbol="EXAMPLE",series="SM")],self.overlay(),Obj(sources=[],hashes={}),DATE)
        self.assertNotIn(("EXAMPLE","SM"),symbols)
    def test_early_cutoff(self):
        with self.assertRaises(ValueError):
            read(self.path,date.fromisoformat(DATE),CUT.replace(hour=10))
    def test_wrong_contents(self):
        (self.path/"nse_reports"/self.fn).write_bytes(b"changed")
        with self.assertRaises(ValueError):
            self.overlay()
