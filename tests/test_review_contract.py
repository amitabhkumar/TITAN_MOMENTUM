"""Synthetic inputs only. No live clients, schedules or stock data."""
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from test_reviewer_input import sample
from titan.pipeline.review_contract import (
    MODES, binding, calendar_scope, checked_carry, digest, parse, read_set, restore_context,
)
from titan.pipeline.reviewer_input import validate


def checksum(data):
    return sha256(data).hexdigest()


class TestReviewContract(unittest.TestCase):
    def setUp(self):
        self.full = dict(run_id="synthetic", open_warnings=[str(n) for n in range(68)],
                         pending_work=[dict(event_id=str(n), symbol="X", question="Which terms?",
                                            next_checkpoint="At next notice") for n in range(8)])
        self.raw = json.dumps(self.full).encode()
        self.carry = dict(last_run_file_id="test", last_run_file="synthetic.json",
                          open_warnings_count=68, pending_total_count=8,
                          open_warnings=[dict(warning=w) for w in self.full["open_warnings"][:50]])

    def test_truncated_source_fails_without_original(self):
        with self.assertRaises(ValueError):
            checked_carry(self.carry)

    def test_preserve_every_warning_and_event(self):
        full = restore_context(self.raw, expected_sha256=checksum(self.raw),
                               source_id="test", carry=self.carry)
        self.assertEqual(full["missing_warnings"], 18)
        self.assertEqual(full["pending_work"], self.full["pending_work"])
        self.assertEqual(full["open_warnings"], self.full["open_warnings"])
        self.assertFalse(full["trade_clearance"])

    def test_wrong_version_or_substitution(self):
        for c in (dict(last_run_file_id="other"), dict(pending_total_count=0),
                  dict(open_warnings=[dict(warning="other")]), dict(last_run_file="other.json")):
            with self.assertRaises(ValueError):
                restore_context(self.raw, expected_sha256=checksum(self.raw),
                                source_id="test", carry=self.carry | c)
        with self.assertRaises(ValueError):
            restore_context(self.raw + b" ", expected_sha256=checksum(self.raw),
                            source_id="test", carry=self.carry)

    def test_conflicting_identity(self):
        rows = self.full["pending_work"]
        with self.assertRaises(ValueError):
            checked_carry(dict(pending_work=[rows[0], rows[0]]))
        with self.assertRaises(ValueError):
            checked_carry(dict(pending_work=[dict(rows[0], question=" ")]))

    def test_weekend_is_only_price_context(self):
        opts = dict(mode=MODES[0], session="2026-01-09", target="2026-01-12",
                    price_session="2026-01-09", review_day="2026-01-11", last_close="2026-01-09",
                    next_session="2026-01-12", closed=True)
        self.assertEqual(calendar_scope(**opts), "PRICES_ONLY")
        for different in (dict(closed=False), dict(mode=MODES[1]), dict(price_session="2026-01-08"),
                          dict(target="2026-01-13"), dict(review_day="2026-01-12")):
            with self.assertRaises(ValueError):
                calendar_scope(**(opts | different))

    def test_reject_duplicate_field(self):
        with self.assertRaises(ValueError):
            parse(b'{"run": 1, "run": 1}')

    def test_publisher_to_portable_reader(self):
        for mode in MODES:
            with self.subTest(mode=mode), TemporaryDirectory() as tmp:
                folder = Path(tmp)
                args = sample(folder, mode)
                result = validate(folder, **args)
                files = {a.name: a.read_bytes() for a in folder.glob("*.json")}
                files.update({"fixture.json": args["report"], "fixture.freeze_receipt.json": args["freeze"],
                              "fixture.pdf": b"%PDF-synthetic"})
                proof = parse(files["sop_v3_publication_receipt.json"])
                pin = dict(proof["review_binding"], run=args["expected_run"],
                           cutoff=proof["run"]["cutoff_time_ist"], parent=result["parent"],
                           sop_version=parse(args["report"])["sop_version"], pdf_name="fixture.pdf")
                opts = dict(pin=pin, as_of=args["as_of"],
                            hashes={k: dict(bytes=len(v), sha256=checksum(v)) for k, v in files.items()})
                actual = read_set(files, **opts)
                self.assertEqual(len(actual["pending"]), 1)
                self.assertFalse(actual["trade_clearance"])
                with self.assertRaises(ValueError):
                    read_set(files, **(opts | dict(as_of=args["as_of"] + timedelta(days=1))))
                for k in files:
                    with self.assertRaises(ValueError):
                        read_set(files | {k: files[k] + b" "}, **opts)

    def test_binding_is_mandatory(self):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            args = sample(folder, MODES[0])
            proof = folder / "sop_v3_publication_receipt.json"
            doc = parse(proof.read_bytes())
            del doc["review_binding"]
            proof.write_text(json.dumps(doc))
            with self.assertRaises(ValueError):
                validate(folder, **args)


    def test_market_holiday_followed_by_weekend(self):
        from titan.common.calendar_gate import RunMode, evaluate_calendar_gate, next_trading_day
        from titan.pipeline.handoff import price_day

        for session in ("2026-12-25", "2026-12-26", "2026-12-27"):
            gate = evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, session)
            self.assertTrue(gate.exchange_calendar_checked)
            self.assertFalse(gate.is_trading_day)
            price = price_day({"mode": MODES[0], "session_date": session,
                               "is_trading_day": gate.is_trading_day})
            self.assertEqual(price, "2026-12-24")
            self.assertEqual(next_trading_day(session), "2026-12-28")
            args = dict(mode=MODES[0], session="2026-12-25", target="2026-12-28",
                        price_session=price, review_day=session, last_close="2026-12-24",
                        next_session=next_trading_day(session), closed=True)
            self.assertEqual(calendar_scope(**args), "SAME_SESSION" if session == args["session"]
                             else "PRICES_ONLY")
            with self.assertRaises(ValueError):
                calendar_scope(**(args | dict(price_session=session)))
        self.assertEqual(price_day({"session_date": "2026-12-28", "mode": MODES[1],
                                    "is_trading_day": True}), "2026-12-24")
        self.assertTrue(evaluate_calendar_gate(RunMode.MORNING_SCAN, "2026-12-28").is_trading_day)
    def test_empty_history_sync_can_never_publish_a_partial_set(self):
        from titan.storage.gdrive import GoogleDriveStateSync
        from titan.pipeline.publication_sync import NAMES

        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            sync = GoogleDriveStateSync(None, frozen_dir=folder)
            sync._job = "pipeline-evening"
            sync._session_date = "2000-01-03"
            self.assertFalse(sync._needs_publication(folder))
            for name in NAMES:
                (folder / name).touch()
                self.assertTrue(sync._needs_publication(folder))
                (folder / name).unlink()
            sync._publication_versions = {NAMES[0]: ("key", "v", "hash")}
            self.assertTrue(sync._needs_publication(folder))
            sync._publication_versions = {}
            seal = folder / "TITAN_V3.0_2000-01-03_REVIEW.json"
            seal.touch()
            self.assertTrue(sync._needs_publication(folder))
            seal.unlink()
            sync._job = "run-evening"
            self.assertTrue(sync._needs_publication(folder))
            sync._job = "pipeline-morning"
            sync._session_date = "2999-01-01"
            self.assertTrue(sync._needs_publication(folder))
            sync._job = "ingest-eod"
            self.assertFalse(sync._needs_publication(folder))
