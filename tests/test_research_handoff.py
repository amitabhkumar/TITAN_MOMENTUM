"""Local-only tests for the live ingestion boundary and review retrieval."""
from datetime import datetime, timedelta
from hashlib import sha256
from io import BytesIO
import json
from types import SimpleNamespace

import pytest
from reportlab.pdfgen.canvas import Canvas

from titan.common.identity import nse_disclosure
from titan.ingest.announcements import current_filings
from titan.ingest.filing_bodies import acquire, document_url, verified_body
from titan.ledger.watermarks import WatermarkLedger
from titan.pipeline.bse_triage import classify_bse_notice
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.evidence_lookup import EvidenceIndex, Lookup, read_pin, verified_locations
from titan.pipeline.history_health import comparisons, supplemental
from titan.pipeline.research_archive import pin
from titan.pipeline.staged_loader import load_staged_session_data

DAY = "2026-12-15"
NOW = datetime.fromisoformat(DAY + "T08:01:00+05:30")
END = NOW.replace(minute=30)
START = NOW - timedelta(days=1)
NSE = dict(seq_id="106", symbol="EXAMPLE", desc="Award of order", an_dt="15-Dec-2026 07:45:00",
           attchmntFile="https://nsearchives.nseindia.com/corporate/ABC.pdf")
BSE = dict(HEADLINE="Contract award", ATTACHMENTNAME="ABC.pdf")


def original():
    stream = BytesIO()
    pdf = Canvas(stream)
    pdf.drawString(40, 460, "Order worth INR 5 crore. Delivery in twelve months.")
    pdf.save()
    return stream.getvalue()


@pytest.mark.parametrize("text", ["Release of results", "ESOP allotment", "Regulatory order",
                                  "Credit downgrade", "Postal ballot for merger", "Guidance updated",
                                  "Award of order", "Acquisition of shares"])
def test_mixed_procedural_titles_stay_open(text):
    assert not classify_bse_notice(dict(HEADLINE="Schedule of Investor Meet", MORE=text))[0]


def test_live_acquisition_caches_only_verified_versions(tmp_path):
    directory = tmp_path / "ingest-morning" / DAY
    ledger = WatermarkLedger(tmp_path / "watermarks")
    body = original()
    calls = []
    rows = [NSE, dict(NSE, seq_id="107", an_dt="12-Dec-2026 07:00:00"),
            dict(NSE, seq_id="108", an_dt="15-Dec-2026 09:00:00"), dict(NSE, seq_id="")]

    def fetch(url, limit):
        calls.append(url)
        return json.dumps(rows).encode() if "/api/" in url else body

    def collect():
        summary = dict(date_tag=DAY, steps={})
        receipt = current_filings(directory, summary, ledger, END, clock=lambda:NOW, fetch=fetch)
        summary["filing_evidence"] = receipt
        (directory / "ingest_summary.json").write_text(json.dumps(summary))
        assert receipt["nse"]["admitted"] == receipt["nse"]["invalid"] == 1
        assert ledger.load_latest_by_source()["NSE_ANNOUNCEMENTS"].last_successful_coverage == "NONE"

    def replay():
        data = load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-morning",
                                        session_date=DAY, disclosure_cutoff=END)
        report = run_discovery_triage(data, session_date=DAY, run_id="sim", cutoff=END, include_momentum=False)
        assert report.accounting.pending_items == 1 and report.accounting.assessed_items == 0
        return report.pending_items[0]

    collect()
    collect()
    assert calls.count(NSE["attchmntFile"]) == 1
    item = replay()
    assert item.security.identity_gap and item.provenance.reviewed_at is None
    assert "INR 5 crore" in item.review_evidence["page 1 passage 1"]
    assert item.provenance.version_id == nse_disclosure(NSE, body_sha256=sha256(body).hexdigest()).version_id
    rows[0] = dict(NSE, desc="Revised contract award")
    collect()
    assert calls.count(NSE["attchmntFile"]) == 2
    (directory / "filing_evidence" / (sha256(body).hexdigest()+".pdf")).write_bytes(b"changed")
    changed = replay()
    assert not changed.review_evidence and changed.event_id == item.event_id and changed.is_consequential


def test_no_acquisition_for_historical_runs(tmp_path):
    response = current_filings(tmp_path, {"date_tag":DAY}, None, END, clock=lambda:NOW+timedelta(days=1),
                               fetch=lambda *_:pytest.fail("historical download"))
    assert response["status"] == "Unavailable" and not list(tmp_path.iterdir())


def test_no_retry_and_file_bounds(tmp_path):
    calls = []
    jobs = [("prior", BSE, "BSE", START-timedelta(seconds=1)), ("live", BSE, "BSE", NOW),
            ("copy", BSE, "BSE", NOW), ("other", dict(BSE, ATTACHMENTNAME="two.pdf"), "BSE", NOW),
            ("routine", dict(BSE, HEADLINE="Closure of Trading Window"), "BSE", NOW)]
    acquire(tmp_path, jobs, fetch=lambda url,limit:calls.append(url) or original(),
            start=START, cutoff=END, clock=lambda:NOW, max_files=1)
    receipts = json.loads((tmp_path/"bodies.json").read_bytes())
    assert len(calls) == 1 and receipts["copy"] == receipts["live"]
    assert "gap" in receipts["other"] and "prior" not in receipts and "routine" not in receipts
    record = receipts["live"]
    with pytest.raises(ValueError):
        verified_body(tmp_path, dict(record, available_at=(END+timedelta(seconds=1)).isoformat()),
                      END, calls[0], NOW)


@pytest.mark.parametrize("value", ["https://other.example/a.pdf", "https://www.bseindia.com.example/a.pdf",
                                   "https://www.bseindia.com/../a.pdf", "http://www.bseindia.com/a.pdf", None])
def test_body_requires_exchange_url(value):
    assert document_url("BSE", value) is None


def test_pinned_body_and_verified_location(tmp_path):
    pdf = original()
    original_pin = pin(tmp_path, pdf)
    data = SimpleNamespace(notice_bodies={"version":(pdf, b'{"pages":["example"]}')})
    doc = {k:[] for k in ("events", "candidates", "metrics", "securities", "access", "warnings")}
    doc.update(digest_id="test", evidence=[dict(evidence_id="source.version",archive_ref=original_pin)])
    ref = pin(tmp_path, doc)
    index = EvidenceIndex(tmp_path, doc, ref)
    handoff = dict(audit=ref, retrieval_map=index.save(data, {}), page_ids=[], digest_id="test")
    reader = Lookup(tmp_path, handoff)
    assert reader.fetch(index.resolve("source.version"),attachment="original") == pdf
    assert reader.fetch("source.version",attachment="text")["pages"] == ["example"]
    remote = SimpleNamespace(download_bytes=lambda k:pdf if k=="ok" else b"wrong")
    key = original_pin["sha256"]
    assert verified_locations(tmp_path,[original_pin],{},remote)[key]["drive_file_id"] is None
    assert verified_locations(tmp_path,[original_pin],{key:"ok"},remote)[key]["drive_file_id"] == "ok"
    with pytest.raises(ValueError):
        verified_locations(tmp_path,[original_pin],{key:"invalid"},remote)
    (tmp_path/key).write_bytes(b"changed")
    with pytest.raises(ValueError):
        reader.fetch("source.version",attachment="original")
    with pytest.raises(ValueError):
        read_pin(tmp_path,dict(original_pin,file_id="../outside"))


def test_index_returns_require_exact_comparable_sessions():
    sessions = [str(i) for i in range(21)]
    data = SimpleNamespace(history_health={"sessions":sessions},
        index_history={"0":{"NIFTY 50":110}, "1":{"NIFTY 50":100}})
    good = dict(sector=None, adjustment_status="Verified", values={"return_1_pct":12}, comparisons=[])
    bad = dict(good, adjustment_status="Provisional", comparisons=[])
    comparisons(data,[good,bad])
    assert not bad["comparisons"]
    values = good["comparisons"][0]["returns"]
    assert values[0]["excess_pp"] == pytest.approx(2) and values[1]["excess_pp"] is None
    with pytest.raises(ValueError):
        supplemental(None,START.date(),"indices",END,{},END+timedelta(seconds=1))


def test_legacy_sector_count_cannot_support_comparisons(tmp_path):
    from titan.pipeline.staged_loader import StagedSessionData, _sectors
    folder = tmp_path / "ingest-morning" / DAY
    folder.mkdir(parents=True)
    data = StagedSessionData(DAY, folder)
    data.nse_listings[("EXAMPLE", "EQ")] = SimpleNamespace(isin="INE009A01021")
    path = folder / "symbol_sector_map.csv"
    path.write_text("symbol,isin,sector_index_name,sector_effective_date\nEXAMPLE,INE009A01021,Nifty IT," + DAY)
    _sectors(data, path, END)
    assert data.unverified_sector_symbols == {"EXAMPLE"} and not data.symbol_sector_map
    proof = dict(status="ok", sha256=sha256(path.read_bytes()).hexdigest(), completed_at_ist=NOW.isoformat())
    record = dict(date_tag=DAY, steps={"reference_data":{"manifest":{"fetches":{"symbol_sector_map":proof}}}})
    (folder / "ingest_summary.json").write_text(json.dumps(record))
    verified = StagedSessionData(DAY, folder, nse_listings=data.nse_listings)
    _sectors(verified, path, END)
    assert not verified.unverified_sector_symbols and verified.symbol_sector_map == {"EXAMPLE":"Nifty IT"}
    path.write_text(path.read_text().replace("Nifty IT","Nifty Auto"))
    changed = StagedSessionData(DAY, folder, nse_listings=data.nse_listings)
    _sectors(changed, path, END)
    assert not changed.unverified_sector_symbols and not changed.symbol_sector_map
