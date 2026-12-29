"""Synthetic read-only checks for retained research references."""
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock
import json

from titan.pipeline import late_research as lr


def encode(obj):
    return json.dumps(obj).encode()


class SyntheticLedger:
    def __init__(self):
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


class TestLateCheckpoint(TestCase):
    def setUp(self):
        self.fx = f = SyntheticLedger()
        self.at = f.t(15)
        self.record, = lr.load(f.drive, self.at)["records"]
        self.pin = dict({k: self.record[k] for k in lr.LINK},
                        version="TITAN_RESEARCH_CHECKPOINT_1", scope=lr.SCOPE,
                        forecast_credit=False, trade_clearance=False)

    def pin_file(self):
        f = self.fx
        data = json.dumps(self.pin).encode()
        key = lr.digest(data)
        f.storage[key] = data
        f.files.append(dict(name=lr.CHECKPOINT + key + ".json", sha256Checksum=key, id=key,
                            modifiedTime=f.t(11).isoformat(), createdTime=f.t(11).isoformat()))

    def result(self, prior=None):
        return lr.load(self.fx.drive, self.at, prior_folder=prior)["status"]

    def test_required_even_if_all_data_disappears(self):
        self.pin_file()
        self.assertEqual(self.result(), "VERIFIED_HISTORY_ONLY")
        self.fx.files.pop(0)
        self.assertEqual(self.result(), "HELD")

    def test_descendant_allowed_rollback_held(self):
        f = self.fx
        link = self.record["sha256"]
        newer = dict(f.data, supersedes=link, recorded=f.t(11).isoformat())
        key = f.register(newer, 12)
        self.pin_file()
        self.assertEqual(self.result(), "VERIFIED_HISTORY_ONLY")
        prior, = lr.load(f.drive, self.at)["records"]
        self.assertEqual(prior["sha256"], key)
        f.files.pop(1)
        with TemporaryDirectory() as t:
            here = Path(t)
            doc = dict(run_metadata={"run_id": "synthetic"}, generated_at_ist=f.t(13).isoformat(),
                       late_research=dict(records=[prior], status="VERIFIED_HISTORY_ONLY",
                                          scope=lr.SCOPE, trade_clearance=False, forecast_credit=False))
            (here / "sop_v3_latest_session_digest.json").write_text(json.dumps(doc))
            receipt = here / "sop_v3_publication_receipt.json"
            receipt.write_text(json.dumps(dict(run=doc["run_metadata"], revision_sha256=lr.binding(doc))))
            self.assertEqual(self.result(here), "HELD")
            f.register(newer, 12)
            self.assertEqual(self.result(here), "VERIFIED_HISTORY_ONLY")
            receipt.write_text("{}")
            self.assertEqual(self.result(here), "HELD")

    def test_wrong_parent_or_file(self):
        initial = deepcopy(self.pin)
        for key in lr.LINK:
            with self.subTest(field=key):
                self.pin = dict(initial, **{key: "incorrect"})
                self.pin_file()
                self.assertEqual(self.result(), "HELD")
                self.fx.files.pop()

    def test_no_credit_or_publication(self):
        self.pin["forecast_credit"] = True
        self.pin_file()
        self.assertEqual(self.result(), "HELD")
        self.fx.drive.upsert_bytes.assert_not_called()
        self.fx.drive.create_bytes.assert_not_called()

