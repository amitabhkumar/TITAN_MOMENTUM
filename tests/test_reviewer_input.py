"""Synthetic publication fixtures for the four scheduled research modes."""
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from titan.pipeline.handoff import LISTS, fingerprint, publish
from titan.pipeline.reviewer_input import validate
from titan.common.calendar_gate import IST, MODE_CUTOFF_TIMES
from titan.schemas.sop_v3_models import RunMode, SOP_VERSION_LOCK


def sample(folder, mode):
    day = "2026-01-03" if mode == "WEEKLY_REVIEW" else "2026-01-06"
    cutoff = day + "T" + MODE_CUTOFF_TIMES[RunMode(mode)]
    moment = datetime.fromisoformat(cutoff) - timedelta(minutes=15)
    stamp = moment.isoformat()
    run = dict(run_id="RUNtest", session_date=day, mode=mode, cutoff_time_ist=cutoff,
               completion_time_ist=stamp, artifact_basename="fixture",
               is_trading_day=mode != "WEEKLY_REVIEW", completeness="PRELIMINARY")
    routes = [dict(route_id=i, status="Partial") for i in range(1, 10)]
    pending = dict(pending_id="p", event_id="e", decision_id="d", exact_unanswered_question="Which amendment?",
                   why_it_matters="Scope", next_checkpoint="Next exchange release")
    triage = dict(accounting=dict(raw_items=1, unique_items=1, routine_items=0, assessed_items=0, pending_items=1),
                  routine_items=[], pending_items=[pending], headline_decisions=[], flagged_decisions=[],
                  developing_restriction_items=[], rejected_thesis_items=[])
    report = dict(run_id=run["run_id"], mode=mode, sop_version=SOP_VERSION_LOCK, routes_coverage=routes,
                  calendar_gate=dict(session_date=day, is_trading_day=run["is_trading_day"]),
                  completeness="PRELIMINARY", freeze_record=dict(artifact_basename="fixture"), **triage)
    raw = json.dumps(report).encode()
    freeze = dict(durably_frozen=True, artifact_basename="fixture", json_state="Verified",
                  verified_at_ist=stamp, json_sha256=sha256(raw).hexdigest())
    doc = dict(sop_version=SOP_VERSION_LOCK, run_metadata=run, generated_at_ist=stamp, triage_summary=triage,
               routes_coverage=routes, four_levels=dict(status="UNAVAILABLE"), market_movers={k: [] for k in LISTS},
               pdf_delivery=dict(**freeze, frozen_sha256=freeze["json_sha256"]))
    recall = dict(sop_version=SOP_VERSION_LOCK, latest_session_date=day, latest_run_mode=mode, generated_at_ist=stamp)
    publish(folder/"sop_v3_latest_session_digest.json", folder/"sop_v3_recall_summary.json", doc, recall,
            None, moment, lambda path, value: path.write_text(json.dumps(value)))
    return dict(report=raw, freeze=json.dumps(freeze).encode(), expected_run=run["run_id"], revision=fingerprint(doc),
                session=day, mode=mode, as_of=moment.astimezone(IST))


class ReviewInputTests(unittest.TestCase):
    def test_four_modes_preserve_pending(self):
        for mode in ("EVENING_DISCOVERY", "MORNING_SCAN", "POST_MARKET_REVIEW", "WEEKLY_REVIEW"):
            with self.subTest(mode=mode), TemporaryDirectory() as tmp:
                root = Path(tmp)
                result = validate(root, **sample(root, mode))
                self.assertEqual(result["queue"]["pending"], 1)
                self.assertEqual(len(result["routes"]), 9)
                self.assertFalse(result["trade_clearance"] or result["forecast_credit"])

    def test_reject_wrong_mode_revision_date_or_parent(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = sample(root, "MORNING_SCAN")
            for delta in (dict(report=args["report"] + b" "), dict(mode="WEEKLY_REVIEW"),
                          dict(expected_run="OTHER"), dict(withdrawn=[args["revision"]]),
                          dict(as_of=args["as_of"] + timedelta(days=1)), dict(revision="wrong")):
                with self.assertRaises(ValueError):
                    validate(root, **(args | delta))

    def test_mixed_recall(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = sample(root, "POST_MARKET_REVIEW")
            (root/"sop_v3_recall_summary.json").write_text("{}")
            with self.assertRaises(ValueError):
                validate(root, **args)
