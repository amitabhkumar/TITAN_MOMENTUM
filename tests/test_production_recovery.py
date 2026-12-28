"""Synthetic, offline checks. No live credentials or production records."""
import gzip
import json
from datetime import datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace as Obj
from unittest.mock import MagicMock

import pytest

from titan.common.nse_sources import WEB_ORIGIN, CA_PATH
from titan.ingest.reference_browser import _match, visible_response
from titan.pipeline.primary_evidence import collect, digest, verify
from titan.pipeline.reference_checks import reconcile
from titan.pipeline.review_followup import _follow


AT = "2025-01-06T12:00:00+05:30"
DAY = AT[:10]
NOW = datetime.fromisoformat(AT)
ISIN = "INE000A01010"


def test_response_must_be_page_scoped_and_dated():
    src = WEB_ORIGIN + CA_PATH + "?index=equities&from_date=15-11-2024&to_date=10-01-2025"
    assert _match(src, src)
    for variant in (src + "&index=equities", src.replace("2025", "2024"),
                    src.replace(".in/", ".in.invalid/"), src.replace("equities", "debt")):
        assert not _match(variant, src)
    page = MagicMock()
    page.url = WEB_ORIGIN + "/market-data/exchange-traded-funds-etf"
    page.goto.return_value.status = 403
    context = MagicMock()
    context.new_page.return_value = page
    etf = WEB_ORIGIN + "/api/etf"
    with pytest.raises(PermissionError):
        visible_response(context, etf)
    page.close.assert_called_once()
    page.goto.assert_called_once()
    page.expect_response.assert_not_called()
    page.goto.return_value.status = 200
    page.locator.return_value.inner_text.return_value = "Access unavailable"
    with pytest.raises(ValueError):
        visible_response(context, etf)


def example():
    q = dict(id="sample", source="notice", question="Outcome?", ticker="FAKE", isin=ISIN,
             kind="Settlement", required="final receipt")
    task = dict(id=q["id"], original_event=q["source"], question=q["question"], ticker="FAKE",
                isin=ISIN, kind=q["kind"], trade_date="2025-01-03",
                parties=[dict(party="P", quantity_sold=3, venue="NSE")])
    doc = dict(schema=1, provider="receipts.invalid", source_locator="https://receipts.invalid/a",
               source_page_or_row="1", source_type="clearing_result", published=AT, retrieved=AT,
               request_hash=digest(task), effective_on=DAY, settlement_reference="X",
               final_outcome="delivered", **task["parties"][0],
               **{k:task[k] for k in ("id", "original_event", "isin", "kind", "trade_date")})
    return q, task, doc


@pytest.mark.parametrize("problem", ["", "seller", "duplicate", "sale_only", "late", "changed", "missing"])
def test_question_retired_only_with_matching_separate_receipt(problem):
    q, task, doc = example()
    ledger = dict(questions=[q], sha256="1"*64, recorded_at=AT, published=AT, status="LOADED")
    if problem == "seller":
        doc["party"] = "Other"
    if problem == "sale_only":
        doc["source_type"] = "sale_disclosure"
    if problem == "late":
        doc["retrieved"] = (NOW + timedelta(days=1)).isoformat()
    body = json.dumps(doc).encode()
    h = sha256(body).hexdigest()
    ref = dict(id=q["id"], task=task, provider=doc["provider"], question_sha256=digest(q),
               request_hash=digest(task), event_available=AT, source_sha256=h, verified=AT)
    package = dict(schema=1, ledger_sha256=ledger["sha256"], entries=[ref]*(2 if problem == "duplicate" else 1),
                   scope="INDEPENDENTLY_VERIFIED_PRIMARY_EVIDENCE")
    raw = json.dumps(package).encode()
    name = "sop_v3_admitted_" + ledger["sha256"] + "_" + sha256(raw).hexdigest() + ".json"
    files = [dict(name=name, modifiedTime=AT, id="i"),
             dict(name="sop_v3_primary_" + h + ".json", modifiedTime=AT, id="d")]
    client = Obj(download_bytes={"i":raw, "d":body + (b" " if problem == "changed" else b"")}.__getitem__)
    ledger["primary"] = collect(client, files if problem != "missing" else [], ledger, NOW)
    row = dict(news_id="Lead", scrip_code="100100", news_dt=AT, isin=ISIN, symbol_match="ISIN", exchange="BSE")
    info = _follow(ledger, [row], NOW)
    assert info["pending"] == int(bool(problem))
    assert info["resolved_count"] + info["pending"] == 1
    assert info["same_day_before_registration"] == {"sample":["Lead"]}
    assert not _follow(ledger, [row, dict(row, news_id="lead")], NOW)["same_day_before_registration"]


def test_all_ownership_legs_and_dates_required():
    q, task, doc = example()
    task.update(kind="Ownership", parties=[dict(party="P", quantity_bought=5, quantity_sold=3,
                                                source_legs=["notice"])])
    pos = dict(party="P", legs=["notice"], beneficial_id_reference="Y", before=6, after=8,
               effective_net=2, other_movements=0, external_reconciliation="R")
    doc.update(kind="Ownership", source_type="reconciled_beneficial_positions", verified=AT,
               positions=[pos], request_hash=digest(task))
    assert verify(task, doc, NOW) == "reconciled"
    for mismatch in (dict(legs=[]), dict(after=9), dict(party="X"), dict(before=True)):
        with pytest.raises(ValueError):
            verify(task, dict(doc, positions=[dict(pos, **mismatch)]), NOW)


def test_master_is_supplemental_and_must_match_receipt(tmp_path):
    root = tmp_path / "ingest-eod" / DAY
    directory = root / "nse_reports"
    directory.mkdir(parents=True)
    name = "NSE_CM_security_06012025.csv.gz"
    body = f"TckrSymb,SctySrs,ISIN\nFAKE,SM,{ISIN}\n".encode()
    raw = gzip.compress(body)
    (directory / name).write_bytes(raw)
    rec = dict(filename=name, retrieved_at=AT, source_url="https://nsearchives.nseindia.com/content/cm/"+name,
               status="VALIDATED_DOWNLOAD", file_date=DAY, bytes=len(raw), sha256=sha256(raw).hexdigest(),
               rows=1, csv_bytes=len(body), csv_sha256=sha256(body).hexdigest())
    manifest = dict(report_date=DAY, datasets=[rec])
    meta = dict(job="ingest-eod", date_tag=DAY, steps=dict(nse_reports=dict(manifest=manifest)), finished_at_ist=AT)
    (root / "ingest_summary.json").write_text(json.dumps(meta))
    staged = Obj(staging_dir=root, deal_listing_isins={})
    cases = {"unresolved_identity":[["FAKE", "SM"]]}
    result = reconcile(staged, DAY, NOW, cases)
    assert len(result["matches"]) == 1 and not result["access_clearance"]
    assert reconcile(staged, DAY, NOW-timedelta(seconds=1), cases)["status"] == "NO_VERIFIED_MASTER"
    (directory / name).write_bytes(raw + b"X")
    assert reconcile(staged, DAY, NOW, cases)["status"] == "NO_VERIFIED_MASTER"


def test_spooling_budget_and_queue():
    from titan.ingest.filing_archive import filing_limit, prioritized
    # A delayed morning start has only half an hour before 08:20.
    start = NOW.replace(hour=7, minute=50)
    assert filing_limit(start, start + timedelta(seconds=1700), "run-morning") == 70
    assert filing_limit(start, start + timedelta(seconds=1780), "run-morning") == 0
    assert filing_limit(start, start, "run-morning") == 1770
    assert filing_limit(start, start + timedelta(seconds=600), "run-morning") == 1170
    assert filing_limit(start, start - timedelta(seconds=1), "run-morning") == 0
    on_time = start - timedelta(minutes=30)
    assert filing_limit(on_time, on_time, "run-morning") == 3570
    assert filing_limit(on_time, start, "run-morning") == 1770
    base = [dict(code="2"), dict(code="1"), dict(code="1", subject="Settlement")]
    assert prioritized(base, {"1":ISIN}) == [base[2],base[1],base[0]]


def test_stale_scrip_does_not_clear_access(tmp_path, monkeypatch):
    from titan.ingest import bse_data as b
    monkeypatch.setattr(b, "file_candidates", lambda *args:[b.SCRIP_URL])
    monkeypatch.setattr(b, "download_dated_report", lambda *args:{
        "validation":{"members":[{"name":"BSE_EQ_SCRIP_03012025.csv"}]}})
    result = {}
    b.collect_regulatory(None, tmp_path, {}, DAY, result)
    assert result["status"] == "PARTIAL" and result["observed_edition"] == "2025-01-03"
    assert not result["record_dates_match"] and result["trading_access"] == "Unknown"
