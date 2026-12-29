"""Verify that unissued history informs review without inheriting its decisions."""
from copy import deepcopy
from datetime import datetime
import json
from unittest import TestCase
from unittest.mock import Mock

from titan.pipeline import late_research as lr


def encode(doc):
    return json.dumps(doc, sort_keys=True).encode()


def at(hour):
    return datetime.fromisoformat(f"2025-02-17T{hour:02d}:00:00+05:30")


class TestHistoricalFollowUp(TestCase):
    def setUp(self):
        self.client = Mock(root_folder_id="root")
        self.client.list_folders.return_value = [dict(id=d, name=d) for d in ["ledger", "frozen"]]
        self.client.find_file.side_effect = lambda p, n, **kw: dict(id="seal" if "receipt" in n else "parent")
        self.client.list_files.return_value = []
        self.security = dict(isin="INE123A01012", ticker="SAMPLE", series="EQ", exchange="NSE")
        self.entry = dict(source="BSE", source_record_id="n1", security=self.security, attachment="a.pdf",
                          pending_id="pending", decision_id="historical", event_id="event", lineage_id="line",
                          event_summary="Proposed transaction", public_time=at(7).isoformat(),
                          exact_unanswered_question="Which conditions remain?", why_it_matters="Dilution",
                          next_checkpoint="Read terms")
        self.live = dict(self.entry, decision_id="live", exact_unanswered_question="Check amended terms")
        stem = "TITAN_V3.0_2025-02-17_MORNING_SCAN_BASE"
        parent = encode(dict(mode="MORNING_SCAN", sop_version="V3.0_Rev1", run_id="BASE",
                             calendar_gate=dict(session_date="2025-02-17"), pending_items=[self.entry],
                             accounting=dict(pending_items=1), freeze_record=dict(artifact_basename=stem)))
        seal = encode(dict(artifact_basename=stem, durably_frozen=True, json_state="Verified",
                           json_file_id="parent", json_sha256=lr.digest(parent), verified_at_ist=at(8).isoformat()))
        self.storage = dict(parent=parent, seal=seal)
        self.client.download_bytes.side_effect = self.storage.__getitem__
        self.note = dict(id="case", ticker="SAMPLE", isin=self.security["isin"], kind="Ownership",
                         signal_session="2025-02-14", status="Open", question="Who holds the residual?",
                         facts="Two legs", next_check="Check allocations", trade_clearance=False,
                         forecast_credit=False)
        self.overlay = dict(version=lr.VERSION, scope=lr.SCOPE, sop="V3.0_Rev1", supersedes=None,
                            parent=stem, parent_sha256=lr.digest(parent), seal_sha256=lr.digest(seal),
                            queue_sha256=lr.binding([self.entry]), forecast_credit=False, trade_clearance=False,
                            published_parent=False, updates_original=False, selections=[], counts={"Pending": 1},
                            legacy_case_register=[self.note], legacy_sha256="1"*64,
                            rows=[dict({k:self.entry[k] for k in lr.KEYS}, status="Pending",
                                       bound_item=lr.binding(self.entry), facts="Vote pending",
                                       next_check="Read vote", evidence="Filing")])

    def put(self, doc, h=10):
        body = encode(dict(doc, recorded=at(h-1).isoformat()))
        key = lr.digest(body)
        self.storage[key] = body
        self.client.list_files.return_value.append(
            dict(name=lr.PREFIX+key+".json", id=key, sha256Checksum=key, createdTime=at(h).isoformat(),
                 modifiedTime=at(h).isoformat()))
        return key

    def inspect(self, items=()):
        data = lr.load(self.client, at(14), current=items)
        self.assertEqual(data["status"], "VERIFIED_HISTORY_ONLY")
        record, = data["records"]
        self.assertFalse(record["published_parent"] or record["trade_clearance"] or record["forecast_credit"])
        self.assertEqual(record["counts"], {"Pending": 1})
        self.assertFalse(record["follow_up"]["updates_original"])
        return record["open_items"][0], record["follow_up"]

    def test_independent_of_missing_live_queue(self):
        self.put(self.overlay)
        task, follow = self.inspect()
        self.assertEqual(task["security"], self.security)
        self.assertEqual(task["why_it_matters"], "Dilution")
        self.assertEqual(task["question"], "Which conditions remain?")
        self.assertEqual(task["prior_finding"], "Vote pending")
        self.assertEqual(follow["legacy_open"][0]["question"], self.note["question"])
        self.assertEqual(follow["linked_questions"], 0)
        self.client.upsert_bytes.assert_not_called()

    def test_current_question_is_never_replaced(self):
        self.put(self.overlay)
        first = deepcopy(self.live)
        task, follow = self.inspect([self.live])
        self.assertEqual(task["same_source_decisions"], ["live"])
        self.assertEqual(follow["legacy_open"][0]["issuer_only_decisions"], ["live"])
        self.assertEqual(first, self.live)

    def test_other_event_ticker_collision_and_changed_source(self):
        self.put(self.overlay)
        task, _ = self.inspect([dict(self.live, source_record_id="other")])
        self.assertEqual(task["issuer_only_decisions"], ["live"])
        self.assertFalse(task["same_source_decisions"])
        _, follow = self.inspect([dict(self.live, source_record_id="other",
                                       security=dict(self.security, isin="INE123B01011"))])
        self.assertEqual(follow["linked_questions"], 0)
        for changed in [dict(attachment="b.pdf"), dict(lineage_id="new"), dict(event_summary="Withdrawn"),
                        dict(security=dict(self.security, isin="INE123B01011")), dict(public_time=at(8).isoformat())]:
            task, follow = self.inspect([dict(self.live, **changed)])
            self.assertEqual(task["source_conflicts"], ["live"])
            self.assertEqual(follow["conflicts"], 1)
            self.assertFalse(task["same_source_decisions"])

    def test_unknown_identity_and_duplicate_never_match(self):
        self.put(self.overlay)
        task, follow = self.inspect([dict(self.live, security=dict(self.security, isin="UNRESOLVED:SAMPLE"))])
        self.assertEqual(task["unverified_matches"], ["live"])
        self.assertEqual(follow["unverified"], 1)
        task, _ = self.inspect([self.live, dict(self.live, decision_id="alias")])
        self.assertFalse(task["same_source_decisions"])
        self.assertEqual(task["source_conflicts"], ["live", "alias"])

    def test_answer_does_not_hide_surviving_warning(self):
        parent = self.put(self.overlay)
        revised = deepcopy(self.overlay)
        revised["rows"][0].update(status="Assessed", facts="Vote confirmed", next_check="Confirm funding")
        revised.update(counts={"Assessed": 1}, supersedes=parent, review_references=["historical"])
        key = self.put(revised, 11)
        result, = lr.load(self.client, at(14))["records"]
        self.assertEqual(result["open_items"], [])
        evidence, = result["follow_up"]["reviewed_with_warnings"]
        self.assertEqual(evidence["next_check"], "Confirm funding")
        self.assertFalse(result["published_parent"])
        for refs in [[], ["unknown"], ["historical", "historical"]]:
            self.put(dict(revised, supersedes=key, review_references=refs), 13)
            self.assertEqual(lr.load(self.client, at(14))["status"], "HELD")
            self.client.list_files.return_value.pop()

    def test_omission_and_unsupported_resolution_are_held(self):
        parent = self.put(self.overlay)
        for notes in [[], [self.note, self.note], [dict(self.note, trade_clearance=True)],
                      [dict(self.note, status="Resolved")], [dict(self.note, question="Another question")]]:
            self.put(dict(self.overlay, supersedes=parent, legacy_case_register=notes), 13)
            self.assertEqual(lr.load(self.client, at(14))["status"], "HELD")
            self.client.list_files.return_value.pop()
        self.put(dict(self.overlay, supersedes=parent,
                      legacy_case_register=[dict(self.note, facts="Updated disclosure")]), 13)
        _, follow = self.inspect()
        self.assertEqual(follow["legacy_open"][0]["facts"], "Updated disclosure")
