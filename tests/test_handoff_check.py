"""Offline transfer tests. All names, event IDs and data are synthetic."""
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as Obj
from unittest import TestCase
from unittest.mock import patch

from titan.pipeline.decision_input import build
from titan.pipeline.handoff_check import check_coverage
from titan.pipeline.research_digest import ROUTES

NOW = "2026-12-18T19:00:00+05:30"


def empty():
    return dict(events=[], candidates=[], access=[], completeness="PRELIMINARY",
                run=dict(purpose="Retrospective",cutoff=NOW),
                accounting=dict(raw=0, duplicates=0, unique=0, routine=0, pending=0,
                                assessed=0, candidates=0, consequential_pending=0),
                consequential_pending_event_ids=[],
                coverage=dict(gaps=[], routes={k:dict(watermark_ids=[k], status="Partial",gaps=["gap"])
                                                for k in ROUTES}),
                watermarks=[dict(watermark_id=k, route_keys=[k], status="Partial",gap="gap",
                                 last_success_through=None) for k in ROUTES])


class Transfer(TestCase):
    def test_partial_with_unknown_coverage(self):
        check_coverage(empty())

    def test_duplicate_watermark(self):
        doc = empty()
        doc["watermarks"][-1] = doc["watermarks"][0]
        with self.assertRaises(ValueError):
            check_coverage(doc)

    def test_late_coverage(self):
        doc = empty()
        doc["watermarks"][0]["last_success_through"] = "2026-12-18T20:00:00+05:30"
        with self.assertRaises(ValueError):
            check_coverage(doc)

    def test_unsupported_completion(self):
        doc = empty()
        doc["completeness"] = "COMPLETE"
        with self.assertRaises(ValueError):
            check_coverage(doc)

    def test_deal_keeps_reference_for_following_unresolved_issuer(self):
        doc = empty()
        doc.update(evidence=[], securities=[], metrics=[], warnings=[], prepared_at=NOW,
                   digest_id="test", sop_version="3.0", sop_revision=1, recall={}, baseline={},
                   market_context={}, continuity={}, archive={"research_queue":{}},
                   prior_rejected_theses=[], scheduled_checks=[], outstanding_pdfs=[])
        report = Obj(scan_window=Obj(evidence_cutoff=NOW), evening_parent_statuses=[],
                     rejected_thesis_items=[], pending_items=[], candidates=[])
        data = Obj(history_health={"signal_session":"2026-12-18"}, notice_bodies={},
                   staging_dir=None, classifications={})
        for lid in ("A","B"):
            key, proof, cid = "event"+lid, "file"+lid, "case"+lid
            doc["securities"].append(dict(listing_id=lid, exchange="BSE", ticker=lid, series="X",
                 isin=None, issuer_name=lid, scrip_code=lid, identity_state="Unverified", identity_gap="gap"))
            doc["access"].append(dict(listing_id=lid, access_id="access"+lid,
                                       label="Unknown", session_permission="Unknown"))
            doc["events"].append(dict(event_id=key, evidence_ids=[proof], earliest_public_at=NOW, summary=key))
            doc["consequential_pending_event_ids"].append(key)
            doc["evidence"].append(dict(evidence_id=proof, read_level="summary"))
            doc["candidates"].append(dict(candidate_id=cid, listing_id=lid, route="Event", event_ids=[key]))
            report.candidates.append(Obj(candidate_id=cid, requires_extension_review=False, warnings=[]))
            report.pending_items.append(Obj(event_id=key, source="BSE_bulk", source_record_id=key,
                deal=Obj(trade_date="2026-12-18") if lid=="A" else None, research_priority="Standard",
                provenance=Obj(version_id=proof), exact_unanswered_question=key, why_it_matters=key,
                next_checkpoint=key, review_evidence=None))
        lookup = dict(records={"BSE/B":"dated reference"}, gaps={"BSE/A":"missing"})
        with TemporaryDirectory() as d, patch("titan.pipeline.reference_identity.audit",return_value=lookup), \
             patch("titan.pipeline.sector_context.attach"), patch("titan.pipeline.sector_context.relative_context"), \
             patch("titan.pipeline.issuer_context.coverage",return_value={}), \
             patch("titan.pipeline.decision_input.transactions",return_value={}):
            output = build(Path(d), doc, {}, report, data, {})
        self.assertEqual(output["instrument_gaps"],lookup["gaps"])
        self.assertEqual(output["groups"][1]["instrument_reference_only"],"dated reference")
        self.assertEqual(output["groups"][1]["permission"],"Unknown")
