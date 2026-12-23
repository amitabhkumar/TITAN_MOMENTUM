import gzip
import hashlib
import json
from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest

from titan.ingest import reference_data
from titan.pipeline.sector_evidence import historical_context, join_memberships, sectoral_coverage
from titan.pipeline.session_evidence import audit, session_rows

E = "2026-12-07"
M = "2026-12-08"
WHEN = E + "T22:15:00+05:30"
NOW = datetime.fromisoformat(M + "T07:25:00+05:30")
ISIN = "INE000X01010"
SHA = "a" * 64


def test_membership_overlap_and_integrity(tmp_path, monkeypatch):
    monkeypatch.setattr(reference_data, "SECTOR_INDICES", [("niftyauto", "Nifty Auto"), ("niftyit", "Nifty IT")])
    net = Mock()
    net.get.return_value = NS(status_code=200, content=f"Symbol,ISIN Code\nABC,{ISIN}\nABC,{ISIN}\n".encode())
    receipt = reference_data.fetch_symbol_sector_map(net, tmp_path, M)
    assert (net.get.call_count, receipt["unique_symbols"], receipt["constituent_rows"]) == (2, 1, 2)
    eq, sec = tmp_path / "equity", tmp_path / "symbol_sector_map.csv"
    eq.write_text(f"SYMBOL,ISIN NUMBER\nABC,{ISIN}\n")
    manifest = {"generated_at_ist": NOW.isoformat(), "fetches": {
        "equity_l": {"sha256": hashlib.sha256(eq.read_bytes()).hexdigest(), "status": "ok"},
        "symbol_sector_map": receipt}}
    (tmp_path / "fetch_reference_data_summary.json").write_text(json.dumps(manifest))
    st = NS(session_date=M)
    join_memberships(st, eq, sec)
    assert st.sector_memberships == {"ABC": ["Nifty Auto", "Nifty IT"]}
    assert st.symbol_sector_map == {"ABC": "Nifty Auto"}
    sec.write_text(sec.read_text() + "\n")
    join_memberships(st, eq, sec)
    assert not st.sector_memberships and not st.nse_reference_isins and st.sector_issues


@pytest.mark.parametrize("reason", ["date", "isin", "source", "duplicate"])
def test_hold_wrong_membership(tmp_path, reason):
    eq, sec = tmp_path / "eq", tmp_path / "map"
    eq.write_text("SYMBOL,ISIN NUMBER\n" + f"ABC,{ISIN}\n" * (2 if reason == "duplicate" else 1))
    isin = "INE000X01020" if reason == "isin" else ISIN
    day = E if reason == "date" else M
    url = "https://nsearchives.nseindia.com/content/indices/ind_niftyautolist.csv"
    if reason == "source":
        url += ".invalid"
    sec.write_text("symbol,isin,sector_index_name,sector_effective_date,source_url\n"
                   f"ABC,{isin},Nifty Auto,{day},{url}\n")
    st = NS(session_date=M)
    join_memberships(st, eq, sec)
    assert not st.symbol_sector_map and len(st.sector_issues) == 1


def test_close_is_not_membership():
    st = NS(indices={"NIFTY OIL & GAS": NS(session_date=E, close_value=100),
                     "NIFTY BANK": NS(session_date=M, close_value=10),
                     "NIFTY AUTO": NS(session_date=E, close_value=float("nan"))},
            sector_memberships={"ABC": ["Nifty Bank", "Nifty Bank"]})
    out = sectoral_coverage(st, E)
    assert out["expected"] == len({r["index"] for r in out["rows"]}) == 34
    assert out["observed_closes"] == out["indices_with_matches"] == 1
    assert all(not r["matched_symbols"] for r in out["rows"] if r["close"])


@pytest.mark.parametrize("fault", ["none", "future", "hash", "gzip", "duplicate", "foreign", "empty", "late"])
def test_reference_is_read_only_and_asof(fault):
    row = dict(accepted=True, evidence_sha256=SHA, source="https://example.org/source",
               symbols=["Z" if fault == "foreign" else "ABC"], sector_code="S",
               sector="Sector", industry="Industry", recorded=NOW.isoformat() if fault == "late" else WHEN)
    raw = json.dumps(dict(schema="TITAN_INDUSTRY_1", source_sha256=SHA, by_isin={ISIN: row})).encode()
    sha = SHA if fault == "hash" else hashlib.sha256(raw).hexdigest()
    storage = Mock(spec=["ensure_folder", "list_files", "download_bytes"])
    item = dict(name=f"sop_v3_industry_{sha}.json.gz", id="f",
                modifiedTime=M + "T09:00:00+05:30" if fault == "future" else WHEN)
    storage.list_files.return_value = [] if fault == "empty" else [item] * (2 if fault == "duplicate" else 1)
    storage.download_bytes.return_value = raw if fault == "gzip" else gzip.compress(raw)
    st = NS(session_date=M, nse_reference_isins={"ABC": ISIN})
    got = historical_context(storage, st, NOW)
    assert bool(got["matches"]) == (fault == "none")
    assert storage.download_bytes.call_count <= 1
    if fault in ("foreign", "none"):
        assert got["status"] == "HISTORICAL_ONLY"
    elif fault == "empty":
        assert got["status"] == "UNAVAILABLE"
    else:
        assert got["status"] == "REJECTED"


def payload():
    return dict(report_date=E, target_date=M, master=dict(file_date=E, status="VALIDATED_DOWNLOAD"),
                records=[dict(symbol="ABC", series="EQ", target_date=M, reg1_effective_date=M,
                              gsm_esm_constraints=dict(effective_date=M),
                              master_snapshot=dict(symbol="ABC", series="EQ", isin=ISIN,
                                                   session_mode="NORMAL_MAINBOARD"))])


@pytest.mark.parametrize("fault", ["mixed", "series", "duplicate", "wrong", "date", "malformed", "master"])
def test_invalid_rows(fault):
    data = payload()
    row = data["records"][0]
    if fault == "mixed":
        row["reg1_effective_date"] = E
    if fault == "series":
        row["master_snapshot"]["series"] = "BE"
    if fault == "duplicate":
        data["records"].append(deepcopy(row))
    if fault == "wrong":
        row["master_snapshot"]["isin"] = ""
    if fault == "date":
        data["target_date"] = E
    if fault == "malformed":
        row["extra"] = float("nan")
    if fault == "master":
        data["master"]["file_date"] = M
    rows, errors = session_rows(data, E, M)
    assert not rows and errors


@pytest.mark.parametrize("case", ["same", "new", "change", "future", "corrupt", "wrong_parent",
                                  "before_freeze", "prior_missing", "different_exchange", "unintegrated"])
def test_evening_morning_snapshot(tmp_path, case):
    data = payload()
    row = data["records"][0]
    row["master_snapshot"]["session_mode"] = "PERIODIC_CALL_AUCTION"
    st = NS(nse_access_comparison=session_rows(data, E, M))
    freeze = NS(json_sha256=SHA, verified_at_ist=WHEN, durably_frozen=True, artifact_basename="evening")
    report = NS(freeze_record=freeze)
    path = tmp_path / "digest.json"
    eve = audit(st, report, E, M, path, None, None, True, None)
    obj = dict(generated_at_ist=WHEN, nse_session_evidence=eve,
               run_metadata=dict(mode="EVENING_DISCOVERY", artifact_basename="evening", session_date=E),
               pdf_delivery=dict(frozen_sha256=SHA, durably_frozen=True))
    if case == "future":
        obj["generated_at_ist"] = M + "T09:00:00+05:30"
    if case == "before_freeze":
        obj["generated_at_ist"] = E + "T22:00:00+05:30"
    if case == "corrupt":
        eve["anchor"]["rows"].clear()
    if case == "wrong_parent":
        obj["pdf_delivery"]["frozen_sha256"] = "c" * 64
    if case != "prior_missing":
        path.write_text(json.dumps(obj))
    sec = NS(ticker="ABC", series="EQ", isin=ISIN, exchange="BSE" if case == "different_exchange" else "NSE")
    report.pending_items = [NS(pending_id="p", security=sec)]
    if case == "change":
        row["pending_checks"] = ["missing"]
    if case == "new":
        row["master_snapshot"]["isin"] = "INE000X01020"
    st.nse_access_comparison = session_rows(data, E, M)
    research = dict(status="INTEGRATED" if case != "unintegrated" else "HELD", parent_sha256=SHA,
                    current_worklist=dict(access_only_ids=["p", "q"], review_required={"p": ["check access"]}))
    original = deepcopy(research)
    result = audit(st, report, E, M, path, freeze, NOW, False, research)
    assert not result["access_clearance"] and not result["forecast_credit"]
    assert research == original and len(report.pending_items) == 1
    if case == "unintegrated":
        assert not result["access_only"]
        return
    detail = result["access_only"]["p"]
    assert detail["unchanged"] == (case == "same")
    assert detail["normal_market"] == ("Unknown" if case in ("different_exchange", "new") else "Unavailable")
    if case == "new":
        assert result["missing"] == result["new"] == 1
    if case == "change":
        assert result["changed"] == 1
