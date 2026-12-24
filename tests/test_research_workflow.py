from datetime import datetime, date, timedelta
from types import SimpleNamespace as Obj
from unittest import TestCase
from titan.pipeline.research_ledger import queue_result, stable_id
from titan.pipeline.filing_review import assess
from titan.pipeline.scan_validation import Quote, reference, identity
from titan.pipeline.route_audit import inspect_listing, ready, fingerprint
from titan.ingest.coverage import momentum_route_coverage
from titan.schemas.sop_v3_models import RouteCoverage, RouteStatus, Workstream


class Listed(Obj):
    def model_dump(self):
        return vars(self)


def staged():
    end = date(2024,4,2)
    time = datetime.fromisoformat("2024-04-02T21:00:00+05:30")
    rows = []
    data = {}
    for n,venue in enumerate(("BSE","NSE")):
        bars = [Quote(end,110.,200,120,115.,107.,104.),
                Quote(end-timedelta(days=1),104.,170,100,106.,101.,103.)]
        row = Listed(**reference(bars), adjustment_verified=True, isin="IN000000000"+str(n),
                     ticker="DEMO"+str(n), series="A", exchange=venue)
        data["/".join(identity(row))] = inspect_listing(bars,row,{},[])
        rows.append(row)
    record = dict(status="Measured", session=str(end), universe=2, all_keys=True, checked={"1":2},
                  measurements=data, fingerprint=fingerprint(rows))
    v = dict(signal_session=str(end), route_checks=record, expected_primary=2, supplied=2,
             provisional=0, verified=2, held={}, unmatched_symbols=[], previous_only=[],
             comparison="No decrease", declines={}, status="Matched", notices=[])
    return Obj(validation=v, listings=rows, signal_session=str(end), observed_at=time, cutoff=time,
               adjustment_verified_count=2, listing_count=2, gaps=[], metric_counts={},
               provisional_metric_counts={}, max_history=1,
               sources=[f+" sha256="+"b"*64 for f in
                        ("sec_bhavdata_full_", "BhavCopy_BSE_", "ca_feed_", "corporate_actions.csv")])


class PriceCoverageTests(TestCase):
    def test_price_can_advance_alone(self):
        scan = staged()
        self.assertEqual(ready(scan), {1})
        route = RouteCoverage(route_id=1, route_name="Prices", workstream=Workstream.MARKET_DATA,
                              status=RouteStatus.PARTIAL, source="Exchange prices",
                              window="2024-04-02", scope="Both venues")
        self.assertEqual(momentum_route_coverage([route],scan)[0].status,RouteStatus.DONE)
        self.assertEqual(route.status, RouteStatus.PARTIAL)
        scan.validation["comparison"]="Decrease"
        self.assertEqual(momentum_route_coverage([route],scan)[0].status,RouteStatus.PARTIAL)

    def test_missing_baseline(self):
        scan = staged()
        scan.validation.pop("comparison")
        self.assertNotIn(1,ready(scan))
        self.assertIn(1,ready(scan, prior_price_verified=True))
        scan.validation["comparison"]="Decrease"
        self.assertNotIn(1,ready(scan, prior_price_verified=True))

    def test_unmatched_primary(self):
        scan = staged()
        scan.validation["unmatched_symbols"]=["NEW"]
        self.assertEqual(ready(scan),set())

    def test_one_sided_source(self):
        scan = staged()
        scan.sources.pop(0)
        self.assertEqual(ready(scan), set())

    def test_counter_is_not_a_measurement(self):
        scan = staged()
        scan.validation["route_checks"]["measurements"].clear()
        self.assertEqual(ready(scan),set())


class LedgerTests(TestCase):
    def setUp(self):
        self.item=dict(decision_id="d",event_id="e",source_record_id="notice",pending_id="p",
                       source="BSE_ANNOUNCEMENTS",security=dict(isin="IN0000000001",ticker="X",
                       issuer_name="Example",exchange="BSE"),attachment="test.pdf",public_time="Unknown",
                       exact_unanswered_question="What changed?",research_priority="Priority",
                       why_it_matters="Consequential", next_checkpoint="Amendment")
        self.d=dict(run_metadata={"run_id":"A"},triage_summary=dict(pending_items=[self.item]))
        self.r=dict(decision_id="d",notice="notice",scrip="000001",pending_id="p",isin="IN0000000001",status="Pending")

    def test_ambiguous_records(self):
        with self.assertRaises(ValueError):
            queue_result(self.d,[],[self.r,self.r],[])
        with self.assertRaises(ValueError):
            queue_result(self.d,[],[dict(self.r,isin="IN0000000002")],[])

    def test_missing_evidence(self):
        self.assertEqual(queue_result(self.d,[],[],[])["counts"],{"Pending":1})
        with self.assertRaises(ValueError):
            queue_result(self.d,[],[dict(self.r,status="Assessed")],[])

    def test_stale_source(self):
        self.assertNotEqual(stable_id("A",self.item),stable_id("B",self.item))
        with self.assertRaises(ValueError):
            queue_result(self.d,[],[dict(self.r,notice="earlier")],[])

    def test_no_trading(self):
        with self.assertRaises(ValueError):
            queue_result(self.d,[],[dict(self.r,trade_clearance=True)],[])

    def window(self,extra="",complete=True):
        row=dict(code="000001",subject="Example - 000001 - Closure of Trading Window",
                 isin="IN0000000001",summary="Window closure")
        text=("Example stock 000001. Dated December 22, 2023. The trading window will remain closed "
              "for designated persons and their immediate relatives from 1 January 2024 until "
              "48 (forty-eight) hours after publication of financial results for the quarter ended "
              "31 December 2023. A separate date will be communicated. "+extra)
        return assess(row,dict(pages=[text],count=1,complete=complete),"2023-12-22")

    def test_bounded_routine(self):
        self.assertEqual(self.window()["status"],"Routine")
        self.assertEqual(self.window("A dividend has also been recommended.")["status"],"Pending")
        self.assertEqual(self.window("Other reference to 1 January 2023.")["status"],"Pending")
        self.assertEqual(self.window(complete=False)["status"],"Pending")

class ArchiveTests(TestCase):
    def test_short_or_partial(self):
        from titan.ingest.filing_archive import body_review
        for pages in ([], ["x"*12000]):
            self.assertEqual(body_review({}, pages, 1, [])["status"], "Pending")

    def test_receipt_only(self):
        from titan.ingest.filing_archive import retained_batch_keys
        from hashlib import md5, sha256
        import json
        private = Obj(root_folder_id="root",list_folders=lambda _: [
            {"name":"isolated_R84_abcdef0_20240102","id":"test"}])
        key = "a"*64
        p = dict(pdf=dict(name="PDF001.zip",sha256="b"*64),
                 text=dict(name="Text001.json.gz",sha256="c"*64),keys=[key])
        report=dict(release="abcdef0"+"d"*33,started="2024-01-02T09:00:00+05:30",packs=[p],
                    attempted=[key], bad=[])
        data=json.dumps(report).encode()
        entries=[dict(name=n,version="3",id="entry",md5Checksum=md5(data,usedforsecurity=False).hexdigest(),
                      createdTime="2024-01-02T06:00:00Z",modifiedTime="2024-01-02T06:00:00Z",
                      sha256Checksum={"Collection.json":sha256(data).hexdigest(),
                                      "PDF001.zip":"b"*64,"Text001.json.gz":"c"*64}[n])
                 for n in ("Collection.json","PDF001.zip","Text001.json.gz")]
        private.list_files=lambda _:entries
        private.download_bytes=lambda _:data
        self.assertEqual(retained_batch_keys(private), {key})
        entries[1]["version"]="4"
        self.assertEqual(retained_batch_keys(private), {key})
        entries[1]["sha256Checksum"]="e"*64
        with self.assertRaises(ValueError):
            retained_batch_keys(private)
        entries[1]["sha256Checksum"]="b"*64
        entries[2]["modifiedTime"]="2024-01-02T06:01:00Z"
        with self.assertRaises(ValueError):
            retained_batch_keys(private)
        entries[2]["modifiedTime"]=entries[2]["createdTime"]
        entries[0]["sha256Checksum"]="f"*64
        with self.assertRaises(ValueError):
            retained_batch_keys(private)
