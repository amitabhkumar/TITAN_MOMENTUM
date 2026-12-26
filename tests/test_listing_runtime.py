"""Synthetic venue, cutoff, and lifecycle integration tests."""
from datetime import datetime, timedelta
import hashlib
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from titan.ingest.listing_runtime import Scope, Saved, access, attach, bind_register, load
from titan.ingest.listing_scope import REGISTER
from titan.ingest.ownership_selection import IST
from titan.ingest.ownership_review import DatedMaster
from titan.schemas.sop_v3_models import AccessLabel, AccessStatus
from titan.pipeline.session_evidence import digest

DAY, TARGET = "2026-12-24", "2026-12-28"
NOW = datetime(2026, 12, 26, 16, tzinfo=IST)
ISIN, OTHER = "INE000A01011", "INE000A01029"
KEY = ("SYNTH", "EQ")
CODE = "500001"


def reference():
    return json.dumps({"source": REGISTER, "security_type": "Equity", "rows": [],
                       "from": DAY, "through": "2026-12-26", "observed_ist": NOW.isoformat(),
                       "identity_holds": [dict(code=CODE, master_isin=ISIN, reported_isin=OTHER)]}).encode()


def staged():
    row = {"target_date": TARGET}
    ctx = Scope(DAY, TARGET, register_sha="f"*64)
    ctx.exact[KEY] = (ISIN, {"sha": digest(row), "normal_market": "Unavailable"})
    data = SimpleNamespace(listing_context=ctx, market_references={KEY: row},
                           access_by_symbol_series={KEY: AccessStatus(label=AccessLabel.UNKNOWN)})
    return ctx, data


class TestListingRuntime(unittest.TestCase):
    def test_no_ticker_only_or_other_venue(self):
        _, data = staged()
        self.assertIsNotNone(access(data, "NSE", *KEY, ISIN))
        self.assertIsNone(access(data, "BSE", *KEY, ISIN))
        self.assertIsNone(access(data, "NSE", *KEY, ""))
        self.assertIsNone(access(data, "NSE", *KEY, OTHER))
        self.assertIsNone(access(data, "NSE", KEY[0], "BE", ISIN))

    def test_announcement_requires_dated_bse_link(self):
        ctx, data = staged()
        self.assertIsNone(access(data, "NSE", *KEY, ISIN, CODE))
        ctx.bse = DatedMaster(NOW.date()-timedelta(days=2), NOW, "", {CODE: (ISIN,)}, {CODE: ("S",)})
        self.assertEqual(ctx.observe(CODE, ISIN)["bse"], "suspended")
        self.assertIsNotNone(access(data, "NSE", *KEY, ISIN, CODE))
        ctx.bse.statuses[CODE] = ("A",)
        self.assertEqual(ctx.observe(CODE, ISIN)["bse"], "active_flag_only")
        self.assertFalse(ctx.summary()["grants_access"])
        ctx.bse.pairs[CODE] = (OTHER,)
        self.assertTrue(ctx.observe(CODE, ISIN)["identity_hold"])
        self.assertIsNone(access(data, "NSE", *KEY, ISIN, CODE))

    def test_terminal_event_and_reappearance(self):
        ctx, data = staged()
        ctx.events[CODE] = dict(delisted=DAY, reason="AMALGAMATION/ MERGER")
        self.assertEqual(ctx.observe(CODE, ISIN)["bse"], "merger_delisting")
        ctx.bse = DatedMaster(NOW.date(), NOW, "", {CODE: (ISIN,)}, {CODE: ("A",)})
        self.assertEqual(ctx.observe(CODE, ISIN)["bse"], "event_conflict")
        self.assertIsNone(access(data, "NSE", *KEY, ISIN, CODE))

    def test_session_block_and_stale_release(self):
        ctx, data = staged()
        with patch("titan.ingest.listing_runtime.load", return_value=ctx):
            attach(data, None, None, DAY, NOW, "ingest-eod")
            self.assertEqual(access(data, "NSE", *KEY, ISIN).label, AccessLabel.UNAVAILABLE)
            data.market_references[KEY]["target_date"] = DAY
            attach(data, None, None, DAY, NOW, "ingest-eod")
            self.assertEqual(access(data, "NSE", *KEY, ISIN).label, AccessLabel.UNKNOWN)

    def test_row_flag_cannot_replace_independent_review_or_override_hold(self):
        ctx, data = staged()
        record = data.market_references[KEY]
        record.update(checks_complete=True, pending_checks=[])
        ctx.exact[KEY] = (ISIN, dict(sha=digest(record), normal_market="Unknown", mode="NORMAL_MAINBOARD"))
        data.access_by_symbol_series[KEY] = AccessStatus(label=AccessLabel.NO_KNOWN_CONSTRAINT)
        with patch("titan.ingest.listing_runtime.load", return_value=ctx):
            attach(data, None, None, DAY, NOW, "ingest-eod")
            self.assertEqual(access(data, "NSE", *KEY, ISIN).label, AccessLabel.UNKNOWN)
            ctx.conflicts[CODE] = (ISIN, OTHER)
            attach(data, None, None, DAY, NOW, "ingest-eod")
            self.assertEqual(access(data, "NSE", *KEY, ISIN).label, AccessLabel.UNKNOWN)

    def test_pinned_conflict_does_not_substitute(self):
        ctx, _ = staged()
        raw = reference()
        pin = hashlib.sha256(raw).hexdigest()
        for content, stamp in [(raw + b" ", NOW), (raw, NOW-timedelta(seconds=1))]:
            with self.assertRaises(ValueError):
                bind_register(ctx, content, pin, stamp)
        bind_register(ctx, raw, pin, NOW)
        for i in (ISIN, OTHER):
            self.assertTrue(ctx.observe(CODE, i)["identity_hold"])

    def test_missing_inputs_and_calendar_roll(self):
        ctx = load(Saved(None), "2026-12-26", NOW, "ingest-weekly")
        self.assertEqual((ctx.signal, ctx.target), (DAY, TARGET))
        self.assertFalse(ctx.exact)
        self.assertIsNone(ctx.derivatives)
        self.assertEqual(ctx.observe(CODE, ISIN)["bse"], "unobserved")

    def test_only_bound_revision_read_once(self):
        raw = reference()
        f = dict(id="file", name="x", modifiedTime=NOW.isoformat(),
                 sha256Checksum=hashlib.sha256(raw).hexdigest())
        calls = []
        client = SimpleNamespace(root_folder_id="root", list_files=lambda _: [f],
                                 download_bytes=lambda i: calls.append(i) or raw)
        saved = Saved(client)
        with self.assertRaises(ValueError):
            saved.get((), "x", NOW-timedelta(seconds=1))
        self.assertEqual(saved.get((), "x", NOW), raw)
        self.assertEqual(calls, ["file"])

    def test_two_drive_failures_stop_package(self):
        calls = []
        def outage(i):
            calls.append(i)
            raise IOError("Synthetic outage")
        saved = Saved(SimpleNamespace(root_folder_id="root", list_files=outage))
        for _ in range(2):
            with self.assertRaises(IOError):
                saved.get((), "x", NOW)
        with self.assertRaises(ValueError):
            saved.get((), "x", NOW)
        self.assertEqual(len(calls), 2)
