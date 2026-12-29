"""Synthetic fixtures only. No network access and no real research decisions."""
from copy import deepcopy
from datetime import datetime, timedelta
from hashlib import sha256
import json
from types import SimpleNamespace as Obj
from unittest import TestCase
from unittest.mock import patch

from titan.pipeline.evidence_intake import collect
from titan.pipeline.postmarket_continuity import prior_context
from titan.pipeline.question_scope import classify, warnings
from titan.pipeline.research_updates import load_parent_research
from titan.pipeline.review_contract import (MODES, binding, question_inventory,
                                             validate_continuity, warning_rows)
from titan.pipeline.review_followup import load_questions, _follow
from titan.schemas.sop_v3_models import RunMode, PendingItem

DAY = "2026-01-06"
NOW = datetime.fromisoformat(DAY + "T08:00:00+05:30")
EARLIER = (NOW - timedelta(hours=2)).isoformat()
STAMP = (NOW - timedelta(hours=1)).isoformat()
ISIN = "INE000A01011"


def make_source(n=2):
    rows = [dict(id=f"previous-{i}", ticker="ONE", isin=ISIN, kind="Issuer", source="notice",
                 question="What changed?", required="Original company answer") for i in range(n)]
    raw = json.dumps(dict(schema=1, scope="OPEN_QUESTIONS_ONLY", parent_sha256="b"*64,
                          recorded_at=EARLIER, questions=rows, count=n)).encode()
    item = dict(name="sop_v3_open_questions_" + sha256(raw).hexdigest() + ".json",
                id="inventory", modifiedTime=STAMP)
    return Obj(ensure_folder=lambda k: k, list_files=lambda _: [item], download_bytes=lambda _: raw)


def make_doc(ledger, mode=MODES[1]):
    return dict(question_continuity=question_inventory(ledger, NOW),
                run_metadata=dict(mode=mode, session_date=DAY, run_id="fixture"),
                handoff=dict(target=DAY, observed=NOW.isoformat()),
                incoming_evidence=dict(bse_announcements=dict(rows=[])),
                triage_summary=dict(accounting=dict(pending_items=0), pending_items=[]))


class TestQuestionContinuity(TestCase):
    def test_verified_questions_are_once_only_in_all_modes(self):
        ledger = load_questions(make_source(73), NOW)
        for mode in MODES:
            doc = make_doc(ledger, mode)
            doc["research_follow_up"] = dict(review=dict(history=_follow(ledger, [], NOW)))
            info = binding(doc, {}, "2026-01-05")
            self.assertEqual((info["warnings"], info["pending"]), (73, 0))
            self.assertEqual(list(warning_rows(doc)), ledger["questions"])
            self.assertFalse(info["trade_clearance"] or info["forecast_credit"])
        _, _, meta = prior_context(make_doc(ledger), {})
        self.assertEqual(list(warning_rows(meta)), ledger["questions"])
        validate_continuity(dict(postmarket_continuity=meta))
        meta["inherited_open_warnings"].pop()
        with self.assertRaises(ValueError):
            validate_continuity(dict(postmarket_continuity=meta))

    def test_inventory_cannot_imply_an_answer(self):
        ledger = load_questions(make_source(), NOW)
        ledger["primary"].update(status="CHECKED", issues=["previous-0"],
                                 missing_or_ambiguous_archives=["missing-notice"])
        doc = make_doc(ledger)
        self.assertEqual(binding(doc, {}, DAY)["warnings"], 2)
        self.assertTrue(warnings(ledger, Obj(ticker="OTHER", isin="OTHER")))
        scope = classify(ledger, None, None, DAY, NOW)
        self.assertEqual(scope["reason"], "ARCHIVE_COVERAGE_HELD")
        self.assertTrue(scope["blocks_completion"])
        self.assertEqual(scope["archive_ids"], ["missing-notice"])
        ledger["primary"]["resolved"]["previous-1"] = dict(id="previous-1", source_sha256="d"*64)
        self.assertEqual(binding(make_doc(ledger), {}, DAY)["warnings"], 1)
        ledger["primary"]["issues"].append("previous-1")
        with self.assertRaises(ValueError):
            question_inventory(ledger, NOW)

    def test_source_failure_does_not_drop_verified_inventory(self):
        with patch("titan.pipeline.primary_evidence.collect", side_effect=OSError):
            ledger = load_questions(make_source(), NOW)
        self.assertEqual(ledger["primary"]["status"], "SOURCE_HELD")
        self.assertEqual(binding(make_doc(ledger), {}, DAY)["warnings"], 2)
        client = make_source()
        client.download_bytes = lambda _: b"{}"
        state = question_inventory(load_questions(client, NOW), NOW)
        self.assertEqual(state["status"], "HELD")
        self.assertIsNone(state["pending"])
        self.assertEqual(list(warning_rows(state)), [])

    def test_tampered_order_dates_and_truncation_rejected(self):
        ledger = load_questions(make_source(), NOW)
        for change in (lambda x: x["inherited_open_warnings"].reverse(),
                       lambda x: x["inherited_open_warnings"].pop(),
                       lambda x: x.update(pending=0), lambda x: x.update(trade_clearance=True),
                       lambda x: x.update(published=(NOW + timedelta(seconds=1)).isoformat())):
            doc = make_doc(ledger)
            change(doc["question_continuity"])
            with self.assertRaises(ValueError):
                binding(doc, {}, DAY)

    def test_missing_late_and_ambiguous_archive_by_notice_and_question(self):
        from titan.ingest.filing_archive import request_key
        rows = [dict(news=name, code="000001", attachment="a.pdf", subject="Notice", isin=ISIN,
                     public=NOW) for name in ["absent", "duplicate", "late", "unreadable"]]
        one = dict(modifiedTime=STAMP)
        late = dict(modifiedTime=(NOW+timedelta(minutes=1)).isoformat())
        copies = [[], [one, one], [late], [one]]
        index = {request_key(row)+".zip": values for row, values in zip(rows, copies)}
        ledger = load_questions(make_source(), NOW)
        def invalid(*args, **kwargs):
            raise ValueError("No body")
        with patch("titan.pipeline.evidence_intake.archive_index", return_value=index), \
                patch("titan.ingest.filing_archive.read_isolated_sources", return_value={}):
            accepted, bad = collect(None, ledger, rows, NOW, {}, invalid)
        self.assertEqual(accepted, [])
        self.assertEqual(bad, {"previous-0", "previous-1"})
        failures = ledger["primary"]["archive_issues"]
        self.assertEqual(len(failures), 8)
        self.assertEqual({r["reason"] for r in failures}, {
            "MISSING", "AMBIGUOUS", "AFTER_CUTOFF", "INSPECTION_FAILED"})
        self.assertEqual(len(ledger["primary"]["missing_or_ambiguous_archives"]), 3)

    def test_immutable_parent_and_independent_inventory(self):
        item = PendingItem(pending_id="p", decision_id="d", event_id="e",
            security=dict(issuer_name="One", exchange="NSE", ticker="ONE", series="EQ", isin=ISIN),
            event_summary="Notice", public_time=EARLIER, source="BSE_ANNOUNCEMENTS",
            exact_unanswered_question="Any change?", why_it_matters="Terms", next_checkpoint="Filing")
        raw = b"frozen-example"
        parent = Obj(mode=RunMode.EVENING_DISCOVERY, run_id="parent", momentum_scan=None,
                     calendar_gate=Obj(session_date="2026-01-05"), pending_items=[item],
                     accounting=Obj(pending_items=1), freeze_record=Obj(artifact_basename="prior", issued_at_ist=EARLIER))
        seal = Obj(json_file_id="frozen", json_sha256=sha256(raw).hexdigest(), durably_frozen=True,
                   json_state="Verified", verified_at_ist=STAMP, issued_at_ist=EARLIER, artifact_basename="prior")
        opts = dict(parent=parent, raw=raw, receipt=seal, cutoff=NOW, target=DAY,
                    current=Obj(pending_items=[]), staged=None)
        source = make_source()
        prior = load_parent_research(client=source, **opts)
        self.assertEqual(prior["review_diagnostic"]["reason"], "NO_MATCHING_REVIEW")
        self.assertEqual(prior["status"], "NO_REVIEW")
        self.assertEqual(prior["carried_open"], [item.model_dump(mode="json")])
        for ledger in (load_questions(source, NOW), {"status":"NO_INPUT"}):
            doc = make_doc(ledger)
            doc["triage_summary"]["parent_research"] = deepcopy(prior)
            self.assertEqual(binding(doc, {}, DAY)["warnings"], len(ledger.get("questions", [])))
            doc["triage_summary"]["parent_research"]["carried_open"].clear()
            with self.assertRaises(ValueError):
                binding(doc, {}, DAY)
        source.list_files = lambda _: [dict(name=prior["review_diagnostic"]["expected_prefix"]+"bad",
                                             modifiedTime=STAMP)]
        self.assertEqual(load_parent_research(client=source, **opts)["review_diagnostic"]["reason"],
                         "VERIFY_FILENAME")
        failed = load_parent_research(client=source, **dict(opts, raw=raw + b"!"))
        self.assertEqual(failed["status"], "REJECTED")
        self.assertNotIn("carried_open", failed)

    def test_missing_worker_preserves_verified_morning_only(self):
        from titan.pipeline.postmarket_continuity import prepare
        doc = make_doc(load_questions(make_source(), NOW))
        client = Obj(root_folder_id="root", list_files=lambda _: [],
                     list_folders=lambda _: [dict(name="filing_evidence", id="one"), dict(name="bse_v1", id="two")])
        with patch("titan.pipeline.postmarket_continuity.morning", return_value=(doc, {}, "a"*64)):
            triage, (meta, _, _) = prepare(None, Obj(client=client), Obj(), None, DAY, NOW, "example")
        self.assertEqual(meta["worker"], dict(status="UNVERIFIED", reason="NO_WORKER_RECEIPT"))
        self.assertEqual(meta["status"], "PARENT_VERIFIED")
        self.assertFalse(meta["access_clearance"] or meta["forecast_credit"])
        self.assertEqual(triage.pending_items, [])
        self.assertEqual(len(list(warning_rows(meta))), 2)

    def test_weekly_and_missing_morning_export_reopen_with_separate_inventory(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from titan.pipeline.digest_exporter import export_sop_v3_processed_artifacts
        from titan.pipeline.postmarket_continuity import build
        from titan.schemas.sop_v3_models import TitanRunReport
        for mode in (RunMode.WEEKLY_REVIEW, RunMode.POST_MARKET_REVIEW):
            weekly = mode == RunMode.WEEKLY_REVIEW
            day = "2026-01-10" if weekly else DAY
            observed = datetime.fromisoformat(day + ("T07:30:00" if weekly else "T16:00:00") + "+05:30")
            report = TitanRunReport(run_id="mock", mode=mode, completeness="PRELIMINARY", watermarks=[],
                calendar_gate=dict(session_date=day, is_trading_day=not weekly, exchange_calendar_checked=True,
                                   start_time_ist=observed.isoformat(), cutoff_time_ist=observed.isoformat()),
                freeze_record=dict(artifact_basename=f"TITAN_V3.0_{day}_{mode.value}_mock", durably_frozen=True,
                                   json_state="Verified", json_sha256="e"*64),
                accounting=dict(raw_items=0, unique_items=0, routine_items=0, assessed_items=0, pending_items=0,
                                candidate_signals_separate=0),
                routes_coverage=[dict(route_id=i, workstream="MarketData", route_name="Test", status="Partial",
                                      window="test", source="fixture", scope="limited") for i in range(1,10)])
            empty = Obj(load_all_records=lambda: [])
            state = None if weekly else build([], "mock", observed)[1]
            with TemporaryDirectory() as directory:
                root = Path(directory)
                digest_path, recall_path = export_sop_v3_processed_artifacts(
                    processed_dir=root, report=report, staged_data=None, staging_dir=root, outcome_ledger=empty,
                    failure_ledger=empty, continuity_ledger=load_questions(make_source(), observed),
                    observed_cutoff=observed, review_state=state)
                doc = json.loads(digest_path.read_bytes())
                recall = json.loads(recall_path.read_bytes())
                receipt = json.loads((root/"sop_v3_publication_receipt.json").read_bytes())
                info = receipt["review_binding"]
                self.assertEqual(info, binding(doc, recall, info["price_session"]))
                self.assertEqual((info["warnings"], info["pending"]), (2, 0))
                if not weekly:
                    self.assertEqual(doc["postmarket_continuity"]["status"], "PARENT_UNVERIFIED")
