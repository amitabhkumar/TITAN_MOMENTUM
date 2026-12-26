"""Synthetic proof sets. No network or account."""
from datetime import datetime
import json
from types import SimpleNamespace as Obj
from unittest import TestCase
from unittest.mock import patch

from titan.ingest.access_review import reviewed, MASTER, NOTICES, BAND, KINDS
from titan.ingest.listing_runtime import Saved, Scope, attach, access
from titan.ingest.listing_scope import digest
from titan.ingest.nse_access import reconciled_record_to_access_status
from titan.pipeline.session_evidence import session_rows
from titan.schemas.sop_v3_models import AccessLabel

DAY, TARGET = "2026-12-08", "2026-12-09"
WHEN = TARGET + "T07:55:00+05:30"
END = datetime.fromisoformat(TARGET + "T08:00:00+05:30")
ID = "INE000A01011"
KEY = "SYNTH", "EQ"


def sample(alter=None, review=None, edit=None):
    ident = dict(symbol=KEY[0], series=KEY[1], isin=ID)
    record = dict(symbol=KEY[0], series=KEY[1], target_date=TARGET, reg1_effective_date=TARGET,
                  regulatory_snapshot_status="Active", trading_access="Unknown",
                  master_snapshot=dict(**ident, instrument_id="17", session_mode="NORMAL_MAINBOARD",
                                       normal_market_eligible=True, unknown=[], blockers=[]),
                  gsm_esm_constraints=dict(effective_date=TARGET, rules=[], blockers=[], unknown_inputs=[],
                       framework_rules_verified=True, gsm_esm_session_result="NO_GSM_ESM_SESSION_PROHIBITION"),
                  band_percent_raw="10", band_effective_date=None, band_effective_status="UNKNOWN",
                  band_snapshot_status="FIXED_PERCENT_BAND", pending_checks=[MASTER, NOTICES, BAND])
    if edit:
        edit(record)
    proof, _ = session_rows(dict(report_date=DAY, target_date=TARGET, records=[record],
                            master=dict(file_date=DAY, status="VALIDATED_DOWNLOAD")), DAY, TARGET)
    ctx = Scope(DAY, TARGET, register_sha="e"*64, nse=Obj(sha256="f"*64))
    if proof:
        ctx.exact[KEY] = ID, next(iter(proof.values()))
    files, raw = [], {}

    def put(prefix, data):
        b = json.dumps(data).encode()
        sha = digest(b)
        name = prefix + sha + ".json"
        files.append(dict(id=name, name=name, modifiedTime=WHEN, sha256Checksum=sha))
        raw[name] = b
        return sha

    parts = dict(master=dict(status="ACTIVE", mode="NORMAL_MAINBOARD", instrument_id="17"),
                 bands=dict(band="10"), notices=dict(restrictions=[]),
                 surveillance=dict(restrictions=[]), session=dict(state="NORMAL_PERMITTED", circuit_locked=False))
    pins = {}
    for kind in KINDS:
        row = dict(**ident, target=TARGET, issues=[], **parts[kind])
        capture = dict(scope="NSE_CASH_NORMAL", kind=kind, source="https://www.nseindia.com/" + kind,
                       target=TARGET, published_at=WHEN, observed_at=WHEN, complete=True, issues=[],
                       through=WHEN, rows=[row], row_count=1)
        capture["from"] = DAY + "T00:00:00+05:30"
        if alter:
            alter(kind, capture)
        pins[kind] = put("sop_v3_nse_" + kind + "_", capture)
    index = dict(scope="INDEPENDENT_NSE_CASH_REVIEW_V1", target=TARGET, master_sha256=ctx.nse.sha256,
                 issues=[], reviewed_at=WHEN, through=WHEN, valid_until=END.isoformat(), captures=pins)
    if review:
        review(index)
    put("sop_v3_nse_cash_review_" + TARGET + "_", index)
    client = Obj(root_folder_id="root", list_folders=lambda _: [dict(id="p", name="processed")],
                 list_files=lambda _: files, download_bytes=raw.__getitem__)
    data = Obj(market_references={KEY: record},
               access_by_symbol_series={KEY: reconciled_record_to_access_status(record)})
    return ctx, client, data, files


class TestAccess(TestCase):
    def result(self, parts):
        ctx, client, data, _ = parts
        with patch("titan.ingest.listing_runtime.load", return_value=ctx):
            attach(data, client, None, TARGET, END, "ingest-morning")
        return access(data, "NSE", *KEY, ID)

    def test_admitted_dated_review_preserves_actual_source(self):
        parts = sample()
        ctx, _, data, _ = parts
        v = self.result(parts)
        self.assertEqual(v.label, AccessLabel.NO_KNOWN_CONSTRAINT)
        self.assertTrue(v.checks_complete)
        self.assertEqual(v.effective_date, TARGET)
        self.assertEqual(ctx.access_review["accepted"], 1)
        self.assertIsNone(access(data, "BSE", *KEY, ID))
        self.assertIsNone(access(data, "NSE", *KEY, "INE000A01029"))
        self.assertEqual(len(data.market_references[KEY]["pending_checks"]), 3)

    def test_source_and_clock_failures(self):
        for key, value in [("observed_at", TARGET+"T09:00:00+05:30"), ("target", DAY),
                           ("complete", False), ("source", "https://www.nseindia.com.example/x"),
                           ("scope", "FUTURES"), ("issues", ["held"]), ("row_count", 2)]:
            with self.subTest(field=key):
                parts = sample(lambda k, d: d.update({key: value}) if k == "notices" else None)
                self.assertEqual(self.result(parts).label, AccessLabel.UNKNOWN)

    def test_cross_section_and_restrictions(self):
        for kind, field, value in [("master", "status", "SUSPENDED"), ("master", "instrument_id", "18"),
                                    ("bands", "band", "20"), ("surveillance", "restrictions", ["ASM"]),
                                    ("notices", "restrictions", ["halt"]), ("session", "circuit_locked", True),
                                    ("session", "state", "AUCTION"), ("session", "isin", "INE000A01029")]:
            with self.subTest(reason=field):
                parts = sample(lambda k, d: d["rows"][0].update({field: value}) if k == kind else None)
                self.assertEqual(self.result(parts).label, AccessLabel.UNKNOWN)

    def test_missing_conflicting_and_late_review(self):
        for change in [lambda f: f.pop(), lambda f: f.append(f[-1]), lambda f: f.pop(0),
                       lambda f: f[0].update(sha256Checksum="e"*64),
                       lambda f: f[0].update(modifiedTime=TARGET+"T09:20:00+05:30")]:
            parts = sample()
            change(parts[-1])
            self.assertEqual(self.result(parts).label, AccessLabel.UNKNOWN)
        for field, value in [("master_sha256", "a"*64), ("valid_until", WHEN), ("scope", "SELF")]:
            self.assertEqual(self.result(sample(review=lambda d: d.update({field: value}))).label,
                             AccessLabel.UNKNOWN)

    def test_no_clearing_another_hold(self):
        parts = sample()
        parts[0].conflicts["000001"] = ID, "INE000A01029"
        self.assertEqual(self.result(parts).label, AccessLabel.UNKNOWN)
        self.assertEqual(self.result(sample(edit=lambda x: x["pending_checks"].append("OTHER"))).label,
                         AccessLabel.UNKNOWN)
        self.assertEqual(self.result(sample(edit=lambda x: x.update(trading_access="Blocked"))).label,
                         AccessLabel.UNAVAILABLE)
        ctx, client, data, _ = sample()
        self.assertFalse(reviewed(Saved(client), ctx, END.replace(day=8), data.market_references)[0])
