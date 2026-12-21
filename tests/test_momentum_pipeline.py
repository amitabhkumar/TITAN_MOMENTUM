"""Exercise the local exchange ingest, frozen report and compact digest together."""

import hashlib
import io
import json
import os
from datetime import date, datetime, time, timedelta

import pytest

from tests.pdf_storage import DriveLinkPdfStorage

from titan import cli
from titan.common.calendar_gate import previous_trading_day
from titan.ingest import nse_market_data
from titan.pipeline.digest_exporter import DIGEST_FILENAME


SIGNAL = date(2026, 8, 24)
NEXT_MORNING = SIGNAL + timedelta(days=1)
SYMBOLS = ("RANGE", "VOL1", "VOL2", "VOL3", "VOL4", "VOL5", "VOL6")


class ExchangeResponse(io.BytesIO):
    def __init__(self, body, url):
        super().__init__(body.encode())
        self.url = url

    def geturl(self):
        return self.url


def seed_session(staging, day, *, morning=False):
    """Write the reference receipts and collect real-format NSE CSVs from a fixture transport."""
    clock = datetime.combine(day, time(7, 30) if morning else time(20, 45), tzinfo=cli.IST)
    folder = staging / ("ingest-morning" if morning else "ingest-eod") / str(day)
    ref = folder / "reference_data"
    ref.mkdir(parents=True)
    master = ref / "EQUITY_L.csv"
    master.write_text("SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER\n" + "".join(
        f"{symbol},{symbol} Limited,EQ,INE{i:03}A01018\n" for i, symbol in enumerate(SYMBOLS)
    ))
    actions = ref / f"ca_feed_{day:%d%m%Y}.csv"
    actions.write_text("symbol,isin,ex_date,purpose,price_factor,ca_type,needs_manual_review,source_url\n")
    window = f"from_date={day - timedelta(days=100):%d-%m-%Y}&to_date={day + timedelta(days=14):%d-%m-%Y}"
    fetches = {}
    for label, file, source in (
        ("ca_feed", actions, f"https://www.nseindia.com/api/corporates-corporateActions?index=equities&{window}"),
        ("equity_l", master, "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"),
    ):
        fetches[label] = dict(status="ok", file=file.name, sha256=hashlib.sha256(file.read_bytes()).hexdigest(),
                              source_url=source)
    (ref / "fetch_reference_data_summary.json").write_text(json.dumps({
        "generated_at_ist": clock.isoformat(), "fetches": fetches,
    }))
    if not morning:
        prior = day == SIGNAL - timedelta(days=3)  # Friday preceding the Monday signal
        header = "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY\n"
        rows = []
        for symbol in SYMBOLS:
            close = 110 if day == SIGNAL and symbol == "RANGE" else (99 if prior and symbol == "RANGE" else 100)
            volume = 4000 if day == SIGNAL and symbol.startswith("VOL") else 1000
            prev = 99 if day == SIGNAL and symbol == "RANGE" else 100
            rows.append(f"{symbol},EQ,{day:%d-%b-%Y},{prev},100,{max(101, close)},98,{close},{volume},500\n")

        def exchange_file(request, *, timeout):
            url = request.full_url
            if "sec_bhavdata_full_" in url:
                return ExchangeResponse(header + "".join(rows), url)
            return ExchangeResponse(f"Index Name,Index Date,Closing Index Value\nNifty 50,{day:%d-%m-%Y},25000\n", url)

        market = folder / "nse_market_data"
        class ArchiveClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return clock.astimezone(tz)

        with pytest.MonkeyPatch.context() as acquisition:
            acquisition.setattr(nse_market_data, "datetime", ArchiveClock)
            receipt = nse_market_data.collect(clock, market, explicit=str(day), opener=exchange_file)
        assert receipt["status"] == "VALIDATED_DOWNLOADS"
    (folder / "ingest_summary.json").write_text(json.dumps({
        "job": folder.parent.name, "date_tag": str(day), "finished_at_ist": clock.isoformat(),
        "steps": {"reference_data": {"status": "ok", "ok": True}},
    }))
    for file in folder.rglob("*"):
        if file.is_file():
            os.utime(file, (clock.timestamp(), clock.timestamp()))


@pytest.fixture
def local_cli(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(cli, "LocalPdfStorage", DriveLinkPdfStorage)
    monkeypatch.delenv("GDRIVE_ROOT_FOLDER_ID", raising=False)
    staging = tmp_path / "staging"

    def run(mode, day):
        clock = datetime.combine(day, time(21, 30) if mode == "evening" else time(8), tzinfo=cli.IST)

        class RunClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return clock.astimezone(tz)

        monkeypatch.setattr(cli, "datetime", RunClock)
        assert cli.main(["--job", f"pipeline-{mode}", "--date", str(day), "--staging-dir", str(staging)]) == 0
        digest = json.loads((tmp_path / "processed" / DIGEST_FILENAME).read_text())
        name = digest["run_metadata"]["artifact_basename"]
        report = json.loads((tmp_path / "output_local" / "frozen" / f"{name}.json").read_text())
        return report, digest

    return staging, run


def test_empty_archive_reports_coverage_without_signal_or_direction(local_cli):
    _, run = local_cli
    report, digest = run("evening", SIGNAL)
    for artifact in (report, digest):
        scan = artifact["momentum_scan"]
        assert scan["observations"] == []
        assert scan["listing_count"] == 0
        assert not any(scan["metric_counts"].values())
        assert scan["gaps"]
        routes = {r["route_id"]: r["status"] for r in artifact["routes_coverage"]}
        assert all(routes[i] == "Unavailable" for i in (2, 3, 4))
    assert report["accounting"]["raw_items"] == report["accounting"]["unique_items"] == 0


def test_signal_day_alone_does_not_confirm_a_breakout(local_cli):
    staging, run = local_cli
    seed_session(staging, SIGNAL)
    report, digest = run("evening", SIGNAL)
    for artifact in (report, digest):
        scan = artifact["momentum_scan"]
        assert scan["listing_count"] == len(SYMBOLS)
        assert scan["max_history"] == 0
        assert all(scan["metric_counts"][key] == 0 for key in ("rvol20", "ma50", "range20", "range50"))
        assert not scan["observations"]
    assert report["accounting"]["raw_items"] == report["accounting"]["pending_items"] == 0


def test_news_free_momentum_is_frozen_and_reused_by_next_morning(local_cli):
    staging, run = local_cli
    day = SIGNAL
    for _ in range(52):
        seed_session(staging, day)
        day = date.fromisoformat(previous_trading_day(str(day)))
    seed_session(staging, NEXT_MORNING, morning=True)

    evening_ids = None
    for mode, target in (("evening", SIGNAL), ("morning", NEXT_MORNING)):
        report, digest = run(mode, target)
        scan = report["momentum_scan"]
        assert scan["signal_session"] == str(SIGNAL)
        assert "listings" not in scan
        assert digest["momentum_scan"]["validation"] == scan["validation"]
        assert scan["validation"]["version"] == "R46"
        assert not scan["validation"]["held"]
        assert digest["momentum_scan"]["verified_rvol20_by_listing"] == scan["verified_rvol20_by_listing"]
        observations = {lead["evidence"]["ticker"]: lead for lead in scan["observations"]}
        assert set(observations) == set(SYMBOLS)
        assert set(observations["RANGE"]["triggers"]) >= {"ma50_cross_up", "breakout_20d", "breakout_50d"}
        assert observations["RANGE"]["evidence"]["ma50"] == pytest.approx((48 * 100 + 99 + 110) / 50)
        for symbol in SYMBOLS[1:]:
            assert observations[symbol]["triggers"] == ["volume_20d_high"]
            assert observations[symbol]["evidence"]["rvol20"] == 4
            isin = observations[symbol]["evidence"]["isin"]
            assert scan["verified_rvol20_by_listing"][f"NSE/{symbol}/EQ/{isin}"] == 4
        ids = {lead["signal_id"] for lead in observations.values()}
        assert len(ids) == 7
        if evening_ids is not None:
            assert ids == evening_ids
        evening_ids = ids
        assert digest["momentum_scan"]["observations"] == scan["observations"]
        assert {item["source_record_id"] for item in report["pending_items"]} == ids
        assert {item["event_id"] for item in digest["triage_summary"]["pending_items"]} == ids
        assert digest["incoming_evidence"]["bse_announcements"]["total_raw"] == 0
        assert report["accounting"]["raw_items"] == report["accounting"]["unique_items"] == 7
        assert report["accounting"]["assessed_items"] == 0
        assert report["accounting"]["pending_items"] == len(report["pending_items"]) == 7
        assert len(digest["triage_summary"]["pending_items"]) == 7
        assert not report["headline_decisions"] and not report["flagged_decisions"]
