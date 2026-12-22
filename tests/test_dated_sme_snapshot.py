from copy import deepcopy
from datetime import date

import pytest
from titan.ingest.nse_reports import dated_sme_snapshot, validate

DAY = date(2026, 12, 22)
NAME = "sme_bands_complete_22122026.csv"
HEADER = "Symbol,Series,Name,Band,Remarks\n"
ROW = "SAMPLE,SM,Example,5,-\n"


def inputs(root, body=ROW):
    payload = (HEADER + body).encode()
    (root / NAME).write_bytes(payload)
    rec = dict(filename=NAME, file_date=DAY.isoformat(), status="VALIDATED_DOWNLOAD",
               source_url="https://nsearchives.nseindia.in/sme/" + NAME,
               **validate(payload, NAME))
    joined = dict(symbol="SAMPLE", series="SM", target_date=DAY.isoformat(),
                  reg1_effective_date=DAY.isoformat(), band_percent_raw="5",
                  pending_checks=["LIVE_STATE_UNKNOWN"], trading_access="Unknown")
    return rec, joined


def test_matches_only_dated_snapshot(tmp_path):
    receipt, joined = inputs(tmp_path, ROW + "OTHER,IT,Other,5,-\n")
    before = deepcopy(joined)
    result = dated_sme_snapshot(tmp_path, [receipt], DAY, [joined])
    assert result["counts"] == {"DATED_FILE_MATCH": 1, "NO_REG1_KEY": 1}
    assert result["matched"] == 1
    assert joined == before


@pytest.mark.parametrize("case", ["missing", "duplicate", "bad_date", "unofficial", "failed",
                                  "altered", "deleted", "stale", "malformed", "wrong_name"])
def test_fails_closed_on_source_gaps(tmp_path, case):
    receipt, row = inputs(tmp_path)
    dataset = [receipt]
    if case == "missing":
        dataset.clear()
    elif case == "duplicate":
        dataset.append(receipt)
    elif case == "bad_date":
        receipt["file_date"] = "2026-12-21"
    elif case == "unofficial":
        receipt["source_url"] = "https://example.org/" + NAME
    elif case == "failed":
        receipt["status"] = "FAILED"
    elif case == "altered":
        (tmp_path / NAME).write_text(HEADER + ROW.replace(",5,", ",2,"))
    elif case == "deleted":
        (tmp_path / NAME).unlink()
    elif case == "stale":
        receipt["filename"] = NAME.replace("22", "21")
    elif case == "malformed":
        (tmp_path / NAME).write_bytes(b"bad")
    elif case == "wrong_name":
        receipt["source_url"] += ".old"
    result = dated_sme_snapshot(tmp_path, dataset, DAY, [row])
    assert result["status"] != "CHECKED" and result["matched"] == 0


@pytest.mark.parametrize("case", ["other_series", "duplicate_key", "duplicate_source",
                                  "invalid", "conflict", "date", "reg_date"])
def test_never_infer_by_symbol_only(tmp_path, case):
    receipt, row = inputs(tmp_path, ROW * (2 if case == "duplicate_source" else 1))
    joined = [row]
    if case == "other_series":
        row["series"] = "ST"
    if case == "duplicate_key":
        joined.append(row)
    if case == "invalid":
        receipt, _ = inputs(tmp_path, ROW.replace(",5,", ",-,"))
        row["band_percent_raw"] = "-"
    if case == "conflict":
        row["band_percent_raw"] = "2"
    if case == "date":
        row["target_date"] = "2026-12-21"
    if case == "reg_date":
        row["reg1_effective_date"] = "2026-12-21"
    assert dated_sme_snapshot(tmp_path, [receipt], DAY, joined)["matched"] == 0


def test_additional_series_requires_own_exact_key(tmp_path):
    receipt, row = inputs(tmp_path, ROW.replace(",SM,", ",SZ,"))
    assert dated_sme_snapshot(tmp_path, [receipt], DAY, [row])["matched"] == 0
    row["series"] = "SZ"
    assert dated_sme_snapshot(tmp_path, [receipt], DAY, [row])["matched"] == 1
