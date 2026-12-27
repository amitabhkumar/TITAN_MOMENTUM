"""Synthetic research queues and publication receipts."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from titan.common.calendar_gate import IST
from titan.pipeline import handoff as h
from titan.pipeline.reference_refresh import route_controls
from titan.pipeline.research_packet import review_packet
from titan.pipeline.queue_integrity import inventory, reconcile_saved, object_pairs


class Queue(unittest.TestCase):
    def setUp(self):
        self.t = datetime(2026, 4, 2, 20, 30, tzinfo=IST)
        at = self.t.isoformat()
        day = str(self.t.date())
        run = dict(mode="EVENING_DISCOVERY", is_trading_day=True, run_id="SYNTH",
                   artifact_basename="demo", session_date=day, cutoff_time_ist=at,
                   completion_time_ist=at, completeness="PRELIMINARY")
        queue = [dict(pending_id=str(i), decision_id=f"d{i}", event_id=f"e{i}",
                      source="synthetic", security=dict(exchange="BSE", ticker="123456",
                      issuer_name="Example"), why_it_matters="risk", next_checkpoint="review",
                      exact_unanswered_question="What changed?", extra={"test": ["α", i]})
                 for i in range(5)]
        self.tri = dict(pending_items=queue, accounting=dict(unique_items=5, raw_items=6,
                routine_items=0, assessed_items=0, pending_items=5), routine_items=[],
                headline_decisions=[], flagged_decisions=[], developing_restriction_items=[],
                rejected_thesis_items=[])
        self.doc = dict(run_metadata=run, generated_at_ist=at, triage_summary=self.tri,
            routes_coverage=[dict(route_id=k, status="Partial") for k in range(1, 10)],
            pdf_delivery=dict(artifact_basename="demo", frozen_sha256="f"*64,
                              durably_frozen=True, json_state="Verified"),
            four_levels=dict(status="UNAVAILABLE"), market_movers={k: [] for k in h.LISTS})
        self.doc["route_evidence_checks"] = route_controls(self.doc)
        self.recall = dict(latest_session_date=day, latest_run_mode=run["mode"], generated_at_ist=at)
        d = TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name)
        self.receipt = self.root / "sop_v3_publication_receipt.json"
        self.args = dict(expected_run="SYNTH", session=day, mode=run["mode"],
                         frozen_sha256="f"*64, as_of=self.t)

    def publish(self):
        h.publish(self.root / "sop_v3_latest_session_digest.json", self.root / "sop_v3_recall_summary.json",
                  self.doc, self.recall, SimpleNamespace(price_basis={}), self.t,
                  lambda p, v: p.write_text(json.dumps(v)))
        self.args["expected_hash"] = h.fingerprint(self.doc)

    def test_full_by_default(self):
        self.publish()
        result = review_packet(self.root, **self.args)
        self.assertEqual(result["source_digest"], self.doc)
        self.assertEqual(result["source_recall"], self.recall)
        self.assertEqual((result["scope"], result["selected_count"], result["unselected"]), ("FULL", 5, 0))
        self.assertFalse(result["trade_clearance"] or result["forecast_credit"])
        self.assertEqual(result["inventory"], json.loads(self.receipt.read_bytes())["queue"])

    def test_explicit_only(self):
        self.publish()
        view = review_packet(self.root, selected=["2"], **self.args)
        self.assertEqual((view["scope"], view["full_count"], view["unselected"]), ("PREVIEW", 5, 4))
        for bad in ([], ["1", "1"], ["unknown"]):
            with self.assertRaises(ValueError):
                review_packet(self.root, selected=bad, **self.args)

    def test_receipt_removal_and_corruption(self):
        self.publish()
        proof = json.loads(self.receipt.read_bytes())
        for bad in ({}, {"pending": 4}, None):
            data = dict(proof, queue=bad)
            if bad is None:
                del data["queue"]
            self.receipt.write_text(json.dumps(data))
            with self.assertRaises(ValueError):
                review_packet(self.root, **self.args)

    def test_blank_identity(self):
        self.tri["pending_items"][0]["decision_id"] = " "
        with self.assertRaisesRegex(ValueError, "INVALID_QUEUE_INVENTORY"):
            self.publish()

    def test_count_loss_and_reordering(self):
        digest = inventory(self.doc)
        self.tri["pending_items"].reverse()
        self.assertNotEqual(inventory(self.doc)["queue_sha256"], digest["queue_sha256"])
        self.tri["pending_items"].pop()
        with self.assertRaises(ValueError):
            inventory(self.doc)

    def test_duplicate_keys(self):
        with self.assertRaises(ValueError):
            json.loads('{"decision": 1, "decision": 2}', object_pairs_hook=object_pairs)

    def test_archive_pins_and_content(self):
        run = self.doc["run_metadata"]
        parent = json.dumps(dict(self.tri, run_id=run["run_id"], mode=run["mode"],
                     routes_coverage=self.doc["routes_coverage"],
                     calendar_gate=dict(session_date=run["session_date"]))).encode()
        sha = sha256(parent).hexdigest()
        self.doc["pdf_delivery"]["frozen_sha256"] = sha

        def verify(data):
            return reconcile_saved(data, parent, expected_digest=sha256(data).hexdigest(),
                                   expected_parent=sha)
        self.assertEqual(verify(json.dumps(self.doc).encode())["scope"], "ARCHIVE_ONLY")
        self.tri["pending_items"][1]["extra"] = {}
        with self.assertRaisesRegex(ValueError, "Changed field"):
            verify(json.dumps(self.doc).encode())
        parent += b" "
        with self.assertRaisesRegex(ValueError, "Unexpected saved revision"):
            verify(json.dumps(self.doc).encode())
