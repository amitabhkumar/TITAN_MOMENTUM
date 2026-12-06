"""Offline acceptance tests for NSE bulk/block deal scheduling, validation, and SOP-03 watermarks."""
from __future__ import annotations

import csv
import datetime as dt
import io
from pathlib import Path

import pytest

from titan.ingest.nse_deals import (
    confirm_empty_deal_table,
    parse_nse_deals_csv,
    run_nse_deals_ingest,
    validate_deal_csv,
)
from titan.ingest.nse_reports import IST, select_date
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus


def _csv_bytes(rows: list[dict[str, str]], fieldnames: list[str] | None = None) -> bytes:
    fields = fieldnames or [
        "Date",
        "Symbol",
        "Security Name",
        "Client Name",
        "Buy / Sell",
        "Quantity Traded",
        "Trade Price / Wght. Avg. Price",
        "Remarks",
    ]
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


@pytest.mark.parametrize(
    "now_iso,expected_date,expected_gate",
    [
        ("2026-11-06T08:30:00", "2026-11-05", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
        ("2026-11-06T16:30:00", "2026-11-06", "PENDING_PUBLICATION_WINDOW"),
        ("2026-11-06T22:00:00", "2026-11-06", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
        ("2026-11-07T08:00:00", "2026-11-06", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
        ("2026-11-08T08:30:00", "2026-11-06", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
        ("2026-11-08T22:00:00", "2026-11-08", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
        ("2026-11-09T08:30:00", "2026-11-08", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
        ("2026-11-10T22:00:00", "2026-11-09", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
        ("2026-11-02T08:30:00", "2026-10-30", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
        ("2026-12-01T08:30:00", "2026-11-30", "ELIGIBLE_FOR_SINGLE_ATTEMPT"),
    ],
)
def test_sessions_and_publication_gates(now_iso: str, expected_date: str, expected_gate: str) -> None:
    got, gate = select_date(dt.datetime.fromisoformat(now_iso).replace(tzinfo=IST))
    assert (str(got), gate) == (expected_date, expected_gate)


def test_unknown_calendar_and_bad_explicit_dates() -> None:
    with pytest.raises(ValueError, match="CALENDAR_COVERAGE_MISSING"):
        select_date(dt.datetime(2029, 1, 4, 8, 30, tzinfo=IST))

    for bad_date in ("2026-11-07", "2026-11-10", "2026-12-01"):
        with pytest.raises(ValueError):
            select_date(dt.datetime(2026, 11, 6, 22, 0, tzinfo=IST), bad_date)


def test_date_case_insensitive_and_mixed_date_rejected() -> None:
    base_row = {
        "Date": "04-NOV-2026",
        "Symbol": "TEST",
        "Security Name": "Test Ltd",
        "Client Name": "Client A",
        "Buy / Sell": "BUY",
        "Quantity Traded": "1,000",
        "Trade Price / Wght. Avg. Price": "125.50",
        "Remarks": "-",
    }
    res = validate_deal_csv(_csv_bytes([base_row]), dt.date(2026, 11, 4))
    assert not res["empty"]
    assert res["row_count"] == 1
    parsed = parse_nse_deals_csv(_csv_bytes([base_row]), dt.date(2026, 11, 4), "bulk_deals")
    assert parsed[0].quantity == 1000
    assert parsed[0].trade_price == 125.5

    mixed = [base_row, {**base_row, "Date": "05-NOV-2026"}]
    with pytest.raises(ValueError, match="Source dates differ"):
        validate_deal_csv(_csv_bytes(mixed), dt.date(2026, 11, 4))


@pytest.mark.parametrize(
    "field,bad_value",
    [
        ("Symbol", ""),
        ("Client Name", ""),
        ("Buy / Sell", "OTHER"),
        ("Quantity Traded", "0"),
        ("Quantity Traded", "1.5"),
        ("Trade Price / Wght. Avg. Price", "NaN"),
        ("Trade Price / Wght. Avg. Price", "-5"),
    ],
)
def test_schema_and_decimal_mutations_rejected(field: str, bad_value: str) -> None:
    row = {
        "Date": "04-NOV-2026",
        "Symbol": "TEST",
        "Security Name": "Test Ltd",
        "Client Name": "Client A",
        "Buy / Sell": "BUY",
        "Quantity Traded": "100",
        "Trade Price / Wght. Avg. Price": "12.5",
        "Remarks": "",
    }
    row[field] = bad_value
    with pytest.raises(ValueError):
        validate_deal_csv(_csv_bytes([row]), dt.date(2026, 11, 4))


def test_empty_csv_and_table_confirmation() -> None:
    res = validate_deal_csv(_csv_bytes([]), dt.date(2026, 11, 4))
    assert res["empty"] is True
    assert confirm_empty_deal_table({"data": []}) is True
    assert confirm_empty_deal_table({"data": [], "error": "blocked"}) is False
    assert confirm_empty_deal_table({"data": [{"symbol": "X"}]}) is False


def test_pending_publication_window_fail_closed_watermark(tmp_path: Path) -> None:
    wl = WatermarkLedger(tmp_path / "watermarks.jsonl")
    manifest = run_nse_deals_ingest(
        output_dir=tmp_path / "out",
        watermark_ledger=wl,
        now_ist=dt.datetime(2026, 11, 6, 16, 30, tzinfo=IST),
    )
    assert manifest["status"] == "PENDING_PUBLICATION_WINDOW"
    wm = wl.load_latest_by_source()["NSE_BULK_BLOCK_DEALS"]
    assert wm.status == RouteStatus.UNAVAILABLE
