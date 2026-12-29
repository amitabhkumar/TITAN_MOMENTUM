from copy import deepcopy
from datetime import datetime
import json
from unittest import TestCase
from unittest.mock import Mock

from titan.pipeline import late_research as lr


def encode(obj):
    return json.dumps(obj).encode()


class TestLateResearch(TestCase):
    def setUp(self):
        self.day = "2025-03-18"
        self.t = lambda h: datetime.fromisoformat(f"{self.day}T{h:02d}:00:00+05:30")
        stem = "TITAN_V3.0_" + self.day + "_MORNING_SCAN_RUN1"
        self.item = dict.fromkeys(lr.KEYS, "Synthetic")
        self.raw = encode(dict(mode="MORNING_SCAN", run_id="RUN1", sop_version="V3.0_Rev1",
                               calendar_gate=dict(session_date=self.day), pending_items=[self.item],
                               accounting=dict(pending_items=1), freeze_record=dict(artifact_basename=stem)))
        self.seal = encode(dict(artifact_basename=stem, durably_frozen=True, json_state="Verified",
                                json_file_id="source", json_sha256=lr.digest(self.raw),
                                verified_at_ist=self.t(8).isoformat()))
        self.data = dict(sop="V3.0_Rev1", scope=lr.SCOPE, version=lr.VERSION, supersedes=None,
                         recorded=self.t(9).isoformat(), parent=stem, parent_sha256=lr.digest(self.raw),
                         seal_sha256=lr.digest(self.seal), queue_sha256=lr.binding([self.item]),
                         forecast_credit=False, trade_clearance=False, updates_original=False,
                         published_parent=False, selections=[], counts={"Pending":1},
                         rows=[dict(self.item, bound_item=lr.binding(self.item), status="Pending",
                                    facts="Unknown outcome", next_check="Confirm", evidence="record")])
        self.drive = Mock(root_folder_id="root")
        self.drive.list_folders.return_value = [dict(id=d, name=d) for d in ("ledger", "frozen")]
        self.drive.find_file.side_effect = lambda p, n, **kw: dict(id="seal" if "receipt" in n else "source")
        self.storage = dict(source=self.raw, seal=self.seal)
        self.drive.download_bytes.side_effect = self.storage.__getitem__
        self.files = []
        self.drive.list_files.return_value = self.files
        self.register(self.data, 10)

    def register(self, data, hour):
        b = encode(data)
        key = lr.digest(b)
        self.storage[key] = b
        self.files.append(dict(name=lr.PREFIX+key+".json", id=key, sha256Checksum=key,
                               modifiedTime=self.t(hour).isoformat(), createdTime=self.t(hour).isoformat()))
        return key

    def test_read_only(self):
        result = lr.load(self.drive, self.t(11))
        self.assertEqual(result["status"], "VERIFIED_HISTORY_ONLY")
        rec, = result["records"]
        self.assertEqual(len(rec["open_items"]), 1)
        self.assertFalse(rec["published_parent"])
        self.drive.create_bytes.assert_not_called()
        self.drive.upsert_bytes.assert_not_called()

    def test_append_only(self):
        new = deepcopy(self.data)
        new.update(supersedes=self.files[0]["id"], recorded=self.t(11).isoformat(), counts={"Assessed":1})
        new["rows"][0]["status"] = "Assessed"
        h = self.register(new, 12)
        record, = lr.load(self.drive, self.t(13))["records"]
        self.assertEqual((record["sha256"],record["open_items"]),(h,[]))
        self.assertEqual(lr.read(self.raw)["accounting"]["pending_items"],1)

    def test_no_fork(self):
        for hour in (11,12):
            self.register(dict(self.data, supersedes=self.files[0]["id"], recorded=self.t(hour).isoformat()), hour)
        self.assertEqual(lr.load(self.drive,self.t(14))["status"],"HELD")

    def test_no_unverified_promotion(self):
        for k,v in (("trade_clearance", True), ("published_parent",True), ("forecast_credit",True),
                    ("updates_original",True), ("scope","PRODUCTION"), ("selections",["example"]),
                    ("queue_sha256",""), ("rows",[]), ("seal_sha256",""),("parent_sha256","")):
            with self.subTest(k=k), self.assertRaises(ValueError):
                lr.verify(dict(self.data,**{k:v}),self.raw,self.seal,"source",self.t(10),self.t(11))

    def test_no_misattribution(self):
        for k in lr.KEYS + ("bound_item",):
            modified = deepcopy(self.data)
            modified["rows"][0][k]="another"
            with self.subTest(k=k), self.assertRaises((ValueError,KeyError)):
                lr.verify(modified,self.raw,self.seal,"source",self.t(10),self.t(11))

    def test_changed_or_future(self):
        self.assertEqual(lr.load(self.drive,self.t(9))["status"],"HELD")
        self.storage["source"] += b" "
        self.assertEqual(lr.load(self.drive,self.t(11))["status"],"HELD")

    def test_unrelated_file(self):
        self.files[0]["name"]="other.json"
        self.assertIsNone(lr.load(self.drive,self.t(11)))
