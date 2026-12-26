"""Synthetic reference checks with no Drive or exchange access."""
from datetime import date, datetime
from types import SimpleNamespace as Obj
from unittest import TestCase
import gzip
import json

from titan.pipeline.reference_refresh import (
    _weekly, active_snapshot, bind_notices, digest, encoded, hierarchy, prepare, refresh,
    resolve, valid_isin, version, POLICY,
)

DAY = "2026-11-24"
AT = DAY + "T20:00:00+05:30"
CUTOFF = datetime.fromisoformat(AT)
CODE = "100001"
ISIN = "INE000A01011"


def checked(value):
    return next(value + str(n) for n in range(10) if valid_isin(value + str(n)))


ISIN = checked(ISIN[:-1])
OTHER = checked("INE000B0101")


def ctx():
    return Obj(signal=DAY, conflicts={}, events={}, bse=Obj(day=date.fromisoformat(DAY), sha256="a"*64),
               register_sha="f"*64, regulatory_rows={})


def active():
    return {CODE: dict(issuer="Demo", group="X", segment="Equity", flag="A", isin=ISIN)}


def taxonomy():
    row=dict(bse=CODE, macro_code="IN01", sector_code="IN0101", industry_code="IN010101",
             basic_code="IN010101001", macro_economic_sector="Example", sector="Metal",
             industry="Manufacturing", basic_industry="Steel")
    return dict(status="HISTORICAL_ONLY", reference_sha256="1"*64, by_isin={ISIN:row})


def index():
    return [dict(FLD_ScripCode=CODE, industry_name="STEEL")]


class Saved:
    def __init__(self):
        self.files = {}
        self.rows = []
        self.raw = {}
        csv = ("SCRIP_CD,Issuer_Name,Segment,GROUP,Status,ISIN_NUMBER\n"
               + CODE + ",Demo,Equity,X,Active," + ISIN + "\n").encode()
        self.raw["security_master.csv"] = csv
        self.meta = dict(dataset="security_master", started_at=AT, finished_at=AT,
            requested_report_date=DAY, status="VALIDATED_SNAPSHOT",
            exports=[dict(source_url="https://api.bseindia.com/BseIndiaAPI/api/ListofScripData_new/w?",
            rows=1, files=[dict(file="security_master.csv", bytes=len(csv), sha256=digest(csv))])])
        b=encoded(dict(Table=index()))
        self.key="recovery_index_"+DAY+"_"+digest(b)+".json"
        self.raw[self.key]=b

    def get(self, path, name, cutoff):
        if name=="manifest.json":
            return encoded(self.meta)
        return self.raw[name]

    def index(self, path, folders):
        if path==("processed",):
            return self.rows
        if path==("weekly_ownership",):
            return [dict(name=self.key,modifiedTime=AT)]
        if path==():
            return [dict(name="processed",id="p")]
        return []

    def create_bytes(self, folder, key, raw, **kw):
        assert folder=="p" and key not in self.files
        self.files[key]=raw
        self.rows.append(dict(name=key,id=key,modifiedTime=AT))
        return key, "private"

    def _call(self, method, uid):
        return method(uid)

    def download_bytes(self, uid):
        return self.files[uid]


class TestDatedReference(TestCase):
    def test_dated_list_validation(self):
        s=Saved()
        self.assertEqual(active_snapshot(s,DAY,CUTOFF)[0],active())
        for k,v in [("requested_report_date","2026-11-23"),("status","FAILED"),
                    ("finished_at",DAY+"T20:01:00+05:30")]:
            s=Saved()
            s.meta[k]=v
            with self.assertRaises(ValueError):
                active_snapshot(s,DAY,CUTOFF)
        s=Saved()
        s.raw["security_master.csv"] += b" "
        with self.assertRaises(ValueError):
            active_snapshot(s,DAY,CUTOFF)

    def test_disclosure_does_not_grant_a_price_or_permission(self):
        st=Obj(bse_announcements=[dict(SCRIP_CD=CODE)]*2,bse_announcement_listings={})
        out=bind_notices(st,ctx(),active(),{},set())
        self.assertEqual(len(out),1)
        sec=st.bse_announcement_listings[CODE]
        self.assertEqual((sec.isin,sec.exchange,sec.segment),(ISIN,"BSE","Restricted"))
        self.assertFalse(out[CODE]["access_clearance"])

    def test_no_substitution_for_suspension_and_group_switch(self):
        st=Obj(bse_announcements=[dict(SCRIP_CD=CODE)], bse_announcement_listings={})
        c=ctx()
        s=active()
        s[CODE].update(flag="S")
        r=bind_notices(st,c,{},s,set())
        self.assertIn("suspended_at_snapshot",r[CODE]["holds"])
        self.assertIsNone(st.bse_announcement_listings[CODE])
        self.assertIn("master_disagreement",resolve(CODE,active(),s,c,set())["holds"])
        c.events[CODE]={}
        self.assertIn("review_lifecycle",resolve(CODE,active(),{},c,set())["holds"])

    def test_invalid_isin_and_other_instruments(self):
        self.assertTrue(valid_isin(ISIN))
        for i in ("","NA","ZZZ999Z99999",ISIN[:-1]+str((int(ISIN[-1])+1)%10)):
            self.assertFalse(valid_isin(i))
        for field,value in (("group","IF"),("isin",""),("segment","Preference Shares"),("group","TS")):
            a=active()
            a[CODE][field]=value
            self.assertTrue(resolve(CODE,a,{},ctx(),set())["holds"])
        self.assertTrue(resolve(CODE,active(),{},ctx(),{CODE})["holds"])

    def test_exact_hierarchy_and_unmapped_leaf(self):
        old=taxonomy()
        before=encoded(old)
        a=hierarchy(old,index(),{},active(),{},ctx(),set())
        self.assertEqual(a["counts"],{"RECONFIRMED_OBSERVATION":1})
        self.assertFalse(a["effective_date_proven"])
        rows=index()+[dict(FLD_ScripCode=CODE,industry_name="Other")]
        self.assertEqual(hierarchy(old,rows,{},active(),{},ctx(),set())["counts"],{"LABEL_HOLD":1})
        self.assertEqual(encoded(old),before)

    def test_changed_leaf_never_overwrites_reference(self):
        d=taxonomy()
        d["by_isin"][OTHER]=dict(d["by_isin"][ISIN],bse="100002",basic_code="IN010101002",
                                 basic_industry="Iron")
        before=encoded(d)
        a=hierarchy(d,[dict(FLD_ScripCode=CODE,industry_name="Iron")],{},active(),{},ctx(),set())
        self.assertEqual(a["counts"],{"CHANGE_REVIEW":1})
        self.assertEqual(before,encoded(d))
        self.assertEqual(hierarchy(d,index(),{},active(),{},ctx(),{CODE})["counts"],{"IDENTITY_HOLD":1})

    def test_single_written_version_and_immutable_readback(self):
        s=Saved()
        doc={"policy":POLICY}
        x=version(s,s,"identity",doc)
        y=version(s,s,"identity",doc)
        self.assertFalse(x["reused"])
        self.assertTrue(y["reused"])
        self.assertEqual(len(s.files),1)
        self.assertEqual(json.loads(gzip.decompress(s.files[y["name"]])),doc)
        s.files[y["name"]]=gzip.compress(b"changed")
        with self.assertRaises(ValueError):
            version(s,s,"identity",doc)

    def test_weekly_revision_tamper_and_cutoff(self):
        s=Saved()
        self.assertEqual(_weekly(s,CUTOFF)[0],index())
        with self.assertRaises(ValueError):
            _weekly(s,CUTOFF.replace(day=23))
        s.raw[s.key]+=b" "
        with self.assertRaises(ValueError):
            _weekly(s,CUTOFF)

    def test_automatic_both_receipts_and_duplicate_elimination(self):
        s=Saved()
        for i in range(2):
            st=Obj(bse_announcements=[dict(NEWSID="id",SCRIP_CD=CODE)],
                   bse_announcement_evidence=dict(status="VERIFIED_EXPORT"),
                   bse_announcement_listings={}, four_levels=taxonomy())
            prepare(st,s,s,ctx(),CUTOFF)
            refresh(st,s,CUTOFF)
            a=st.reference_refresh
            self.assertEqual(a["issues"],[])
            self.assertEqual(a["receipt"]["reused"],bool(i))
            self.assertEqual(a["classification"]["receipt"]["reused"],bool(i))
        self.assertEqual(len(s.files),2)

    def test_route_gaps_survive_a_complete_looking_label(self):
        from titan.pipeline.reference_refresh import route_controls
        doc = dict(routes_coverage=[dict(route_id=k,status="Done",window="day",source="exchange",scope="all")
                                    for k in range(1,10)])
        result = route_controls(doc)
        self.assertEqual(len(result["routes"]),9)
        self.assertIn("broker_originals_incomplete",result["routes"]["7"]["gaps"])
        self.assertIn("global_context_incomplete",result["routes"]["8"]["gaps"])
        self.assertFalse(result["trade_clearance"])
