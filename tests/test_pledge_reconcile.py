"""A partial preview cannot pass as a complete pledge file."""
import csv
import io
import json
from unittest import TestCase
from titan.ingest.pledge_reconcile import FIELDS,KEYS,reconcile_pledge


class Comparison(TestCase):
    def setUp(self):
        self.audit=dict(scope="All",controls=1,export_requested=True,as_of="2026-12-18",
                        reported_count=1,reported_crore="10.00")
        self.rows=[["ABC(500001)",200,100,50,100,20,20,10,10,"-",10,200,5,5,"A","Yes","0 to 100","Metals","Listed"],
                   ["XYZ(500002)",100,50,50,50,0,0,0,0,"-",5,100,5,5,"A","No","0 to 100","Metals","Listed"]]
        self.data=dict(Table=[],Table1=[dict(SumEncumMktCAP=10,NooFcompanies=1)])
        for n,row in enumerate(self.rows):
            src=dict(zip(KEYS,row))
            src.update(ScripCode=500001+n,Range_Total_Shares="0-100",LISTED_STATUS="L",
                       sQtrName=None,EncumMktCAP=0 if n else 100000000)
            self.data["Table"].append(src)

    def check(self):
        buf=io.StringIO()
        csv.writer(buf).writerows([FIELDS]+self.rows)
        return reconcile_pledge(buf.getvalue().encode(),json.dumps(self.data).encode(),self.audit)

    def test_promoter_and_depository_have_different_scopes(self):
        self.rows.reverse()
        result=self.check()
        self.assertEqual((result['rows'],result['promoter_count'],result['cells']),(2,1,38))

    def test_excluding_depository_only_row_fails(self):
        self.rows.pop()
        with self.assertRaises(ValueError):
            self.check()

    def test_no_duplicate(self):
        self.rows.append(self.rows[0])
        with self.assertRaises(ValueError):
            self.check()

    def test_wrong_cell_even_when_summary_unchanged(self):
        self.rows[0][11]=199
        with self.assertRaises(ValueError):
            self.check()

    def test_no_zero_for_missing(self):
        self.data["Table"][1]["PROMOTEREncum_NoOfshares"]=None
        with self.assertRaises(ValueError):
            self.check()
        self.rows[1][5]="-"
        self.assertTrue(self.check()["roster_verified"])

    def test_wrong_aggregate(self):
        self.data["Table1"][0]["SumEncumMktCAP"]=11
        with self.assertRaises(ValueError):
            self.check()

    def test_no_filtered_promotion(self):
        self.audit["scope"]="Upto 100"
        with self.assertRaises(ValueError):
            self.check()
