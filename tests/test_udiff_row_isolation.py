"""Synthetic paired NSE cash reports. No network, archived records or credentials."""
import csv
from datetime import date, datetime
import hashlib
import io
import json
from pathlib import Path
import unittest
import zipfile

from titan.storage.eod_history import _verified_time, bundle_paths
from titan.storage.nse_historical_identity import identity_master, udiff_name

DAY = date(2026, 12, 15)
AT = datetime.fromisoformat("2026-12-15T19:00:00+05:30")
NAME = udiff_name(DAY)
HEADER = "TradDt,Sgmt,Src,TckrSymb,SctySrs,ISIN,FinInstrmTp,FinInstrmNm,ClsPric,TtlTradgVol\n"
FIRST = "2026-12-15,CM,NSE,FIRST,EQ,INE000001001,STK,First,105,500\n"
SECOND = "2026-12-15,CM,NSE,SECOND,EQ,INE000001002,STK,Second,106,450\n"
PRICES = (b"SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY\n"
          b"FIRST,EQ,15-Dec-2026,100,101,110,98,105,500,260\n"
          b"SECOND,EQ,15-Dec-2026,101,102,110,98,106,450,200\n")


def source(data):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        z.writestr(NAME.removesuffix(".zip"), data.encode())
    raw = out.getvalue()
    receipt = dict(file=NAME, session=str(DAY), received_at=AT.isoformat(),
                   url="https://nsearchives.nseindia.com/content/cm/" + NAME,
                   sha256=hashlib.sha256(raw).hexdigest())
    return raw, receipt


class TestUDiffIsolation(unittest.TestCase):
    def test_reject_by_default_and_isolate_only_with_a_sink(self):
        for suffix, prices, keys in (
            ("", PRICES, {"SECOND"}),
            (SECOND, PRICES.rsplit(b"SECOND", 1)[0], {"SECOND"}),
            (SECOND.replace("SECOND", "OTHER"), PRICES, {"SECOND", "OTHER"}),
            (SECOND.replace(",EQ,", ",BE,"), PRICES, {"SECOND", "SECOND_BE"}),
            (SECOND + SECOND.replace("1002", "1003"), PRICES, {"SECOND"}),
            (SECOND + SECOND.replace("Second", "Other"), PRICES, {"SECOND"}),
            (SECOND + SECOND.replace("SECOND", "ALT"), PRICES, {"SECOND", "ALT"}),
            (SECOND, PRICES.replace(b",106,", b",107,"), {"SECOND"}),
            (SECOND, PRICES.replace(b",450,", b",451,"), {"SECOND"}),
            (SECOND, PRICES + PRICES.splitlines(keepends=True)[-1], {"SECOND"}),
        ):
            with self.subTest(suffix=suffix, keys=keys):
                raw, receipt = source(HEADER + FIRST + suffix)
                with self.assertRaises(ValueError):
                    identity_master(DAY, raw, prices, receipt, AT)
                held = {}
                result = identity_master(DAY, raw, prices, receipt, AT, quarantined=held)
                expected = {(key, "EQ") if key != "SECOND_BE" else ("SECOND", "BE") for key in keys}
                self.assertEqual(set(held), expected)
                self.assertTrue(all(held.values()))
                self.assertEqual(list(csv.reader(io.StringIO(result.decode())))[1:],
                                 [["FIRST", "EQ", "INE000001001", "First"]])

    def test_no_partial_success_for_bad_input_or_empty_intersection(self):
        for data, prices in (
            (HEADER + FIRST + SECOND.replace("NSE", "BSE"), PRICES),
            (HEADER + FIRST + SECOND.replace("12-15", "12-16"), PRICES),
            (HEADER + FIRST + SECOND.replace(",CM,", ",FO,"), PRICES),
            (HEADER + FIRST + SECOND.replace(",450", ",NaN"), PRICES),
            (HEADER + FIRST + SECOND, PRICES.replace(b"15-Dec", b"14-Dec")),
            (HEADER + FIRST + SECOND, PRICES.replace(b"SERIES", b"SYMBOL")),
            (HEADER + FIRST + SECOND, PRICES.replace(b",450,", b",450,450,")),
            (HEADER + FIRST.replace("FIRST", "THIRD"), PRICES),
        ):
            raw, receipt = source(data)
            held = {}
            with self.assertRaises(ValueError):
                identity_master(DAY, raw, prices, receipt, AT, quarantined=held)
            self.assertFalse(held)

    def test_original_receipts_remain_mandatory(self):
        raw, receipt = source(HEADER + FIRST)
        for mutation in (dict(sha256="0"*64), dict(url="https://example.invalid/" + NAME),
                         dict(received_at="2026-12-15T20:00:00+05:30"), dict(file="other.zip")):
            with self.assertRaises(ValueError):
                identity_master(DAY, raw, PRICES, {**receipt, **mutation}, AT, quarantined={})

    def test_archive_keeps_originals_and_checks_both_digests(self):
        raw, receipt = source(HEADER + FIRST)
        path, manifest = bundle_paths(DAY, "NSE")[:2]
        item = dict(status="VALIDATED_DATED_CSV", file=Path(path).name,
                    sha256=hashlib.sha256(PRICES).hexdigest(), rows=2)
        meta = dict(report_date=str(DAY), finished_at=AT.isoformat(),
                    datasets=[item], historical_identity=receipt)
        proof = "nse_market_data/" + NAME
        members = {path: PRICES, manifest: json.dumps(meta).encode(), proof: raw}
        originals = dict(members)
        with self.assertLogs("titan.storage.eod_history", level="WARNING") as logs:
            self.assertEqual(_verified_time(DAY, "NSE", members), AT)
        self.assertIn("SECOND", logs.output[0])
        self.assertEqual(members, originals)
        for member in (path, proof):
            with self.assertRaises(ValueError):
                _verified_time(DAY, "NSE", {**members, member: members[member] + b"x"})
