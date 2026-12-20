"""Private read-only regression inputs. All output and readback take place under tmp_path."""
from collections import Counter
from datetime import date, datetime
from hashlib import sha256
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from titan import cli
from titan.ingest.nse_deals import parse_nse_deals_csv
from titan.pipeline import decision_input
from titan.pipeline.evidence_lookup import Lookup, read_pin
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.morning import resolve_parent_evening_run
from titan.pipeline.research_digest import FILENAME
from titan.pipeline.staged_loader import StagedSessionData, load_staged_session_data
from titan.schemas.sop_v3_models import FreezeRecord, PdfDeliveryState, TitanRunReport

DAY = "2026-12-15"
PRIOR = "2026-12-14"


def hashes(folder, manifest):
    expected = {folder / name: digest for digest, name in
                (line.split("  ", 1) for line in manifest.read_text().splitlines())}
    assert {path: sha256(path.read_bytes()).hexdigest() for path in expected} == expected
    return expected


@pytest.fixture(scope="module")
def inputs():
    if not all(os.environ.get(k) for k in ("TITAN_REPLAY_ROOT", "TITAN_IDENTITY_FIXTURES")):
        pytest.skip("Requires archived job and private regression fixtures")
    root = Path(os.environ["TITAN_REPLAY_ROOT"]).resolve()
    fix = Path(os.environ["TITAN_IDENTITY_FIXTURES"]).resolve()
    legacy = hashes(fix / "legacy", fix / "TITAN_Dec10_15_legacy_SHA256SUMS.txt")
    files = hashes(fix, fix / "TITAN_Phase_3_fixture_SHA256SUMS.txt")
    assert len(legacy) == 20 and len(files) == 14
    for path in legacy:
        cls = FreezeRecord if "receipt" in path.name else TitanRunReport
        cls.model_validate_json(path.read_bytes())
    yield root, fix
    for path, digest in (legacy | files).items():
        assert sha256(path.read_bytes()).hexdigest() == digest


def check_identity(report, fix):
    base = StagedSessionData(PRIOR, fix / "evidence")
    base.bse_announcements = json.loads((base.staging_dir / "bse_announcements_14_evening.json").read_bytes())
    for kind in ("bulk_deals", "block_deals"):
        data = (base.staging_dir / f"{kind}_14122026.csv").read_bytes()
        base.nse_deals.extend(reversed(parse_nse_deals_csv(data, date.fromisoformat(PRIOR), kind)))
    prior = run_discovery_triage(base, session_date=PRIOR, run_id="reverse", include_momentum=False)
    for is_trade, expected in ((False, 486), (True, 192)):
        def ids(run):
            return {(p.event_id, p.lineage_id, p.provenance.version_id)
                    for p in run.pending_items + run.routine_items if bool(getattr(p, "deal", None)) == is_trade}
        assert len(ids(prior) & ids(report)) == expected

    original = json.loads(next((fix / "fixtures/15-morning").glob("TITAN*[0-9].json")).read_bytes())
    groups = ("headline_decisions", "flagged_decisions", "developing_restriction_items", "rejected_thesis_items")
    placeholders = {(s["ticker"], s["series"]) for group in groups for c in original[group]
                    if (s := c["security"])["isin"].startswith("NSE:")}
    verified = {(s.ticker, s.series) for p in report.pending_items if p.deal
                and (s := p.security).identity_source == "NSE dated master" and s.isin.startswith("INE")}
    assert len(placeholders) == 10 and placeholders <= verified
    gaps = {p.security.ticker: p.security for p in report.pending_items if p.security.identity_gap}
    for code in "500285 519319 524546 524642 524695 530161 532105 533317 543385".split():
        sec = gaps[code]
        assert sec.identity_state == "Unresolved" and sec.isin is sec.segment is sec.series is None


def test_morning_cli_cutoff_continuity_and_lossless_research(inputs, tmp_path, monkeypatch):
    root, fix = inputs
    staging = tmp_path / "staging"
    staging.mkdir()
    for name in ("ingest-morning", "ingest-eod"):
        (staging / name).symlink_to(root / "staging" / name, target_is_directory=True)
    (tmp_path / "eod_history").symlink_to(root / "eod_history", target_is_directory=True)
    folder = fix / "fixtures/14-evening"
    receipt = FreezeRecord.model_validate_json(next(folder.glob("*.freeze_receipt.json")).read_bytes())

    def parent(**kwargs):
        return resolve_parent_evening_run(**dict(kwargs, archive_dir=folder, drive_freeze=receipt))

    def no_delivery(report, **kwargs):
        return report, SimpleNamespace(pdf_state=PdfDeliveryState.LINKED, final_response_footer="fixture",
            pdf_link="https://drive.google.com/file/d/fixture/view", pdf_file_id="fixture")

    monkeypatch.setattr(cli, "resolve_parent_evening_run", parent)
    monkeypatch.setattr(cli, "deliver_and_verify_pdf", no_delivery)
    frozen = tmp_path / "frozen"
    assert cli._run_formal_pipeline_job("pipeline-morning", DAY, staging_dir=staging,
        watermark_ledger=cli.WatermarkLedger(tmp_path / "watermarks.jsonl"),
        frozen_storage=cli.LocalFilesystemStorage(frozen), pdf_storage=None,
        outcome_ledger=cli.OutcomeLedger(tmp_path / "outcomes.jsonl"),
        failure_ledger=cli.FailureLedger(tmp_path / "failures.jsonl"),
        weekly_ledger=cli.WeeklyReviewLedger(tmp_path / "weekly.jsonl")) == 0
    raw = next(frozen.glob("TITAN*[0-9].json")).read_bytes()
    report = TitanRunReport.model_validate_json(raw)
    proof = FreezeRecord.model_validate_json(next(frozen.glob("*.freeze_receipt.json")).read_bytes())
    assert proof.issued_at_ist and proof.issued_at_ist == proof.verified_at_ist
    assert not report.freeze_record.issued_at_ist and sha256(raw).hexdigest() == proof.json_sha256
    check_identity(report, fix)
    assert not report.rejected_thesis_items and not report.flagged_decisions and not report.headline_decisions
    assert {p.direction for p in report.pending_items} == {"Pending"}
    assert {p.deal.side for p in report.pending_items if p.deal} == {"BUY", "SELL"}
    assert report.scan_window.parent_sha256 == receipt.json_sha256
    assert len(report.evening_parent_statuses) == 1390
    assert sum(bool(r.current_event_id) for r in report.evening_parent_statuses) == 477
    assert all(r.review_state == "Awaiting review" for r in report.evening_parent_statuses)
    window = report.scan_window
    assert window.observed_coverage_end < window.scheduled_cutoff and window.gap
    assert report.momentum_scan.metric_counts["ma50"] == report.momentum_scan.metric_counts["rvol20"] == 0
    assert any("2026-12-10" in g and "cutoff" in g for g in report.momentum_scan.gaps)
    doc = json.loads((tmp_path / "processed" / FILENAME).read_bytes())
    assert doc["run"]["window"]["through"] == window.observed_coverage_end.isoformat()
    assert doc["run"]["price_session"] == PRIOR and doc["completeness"] == "PRELIMINARY"
    assert doc["accounting"] == dict(raw=701, unique=701, duplicates=0, routine=23, pending=678,
                                     assessed=0, consequential_pending=676, candidates=676)
    assert len(doc["candidates"]) == len(doc["consequential_pending_event_ids"]) == 676
    assert all(r.specific_routine_reason and r.source_record_id for r in report.routine_items)
    assert {p.security.scrip_code for p in report.pending_items if not p.is_consequential} == {"500002", "500108"}
    verify_projection(tmp_path, doc, report)
    assert {e["event_id"]: e["triage"]["exact_question"] for e in doc["events"]
            if e["triage"]["status"] == "pending"} == {p.event_id: p.exact_unanswered_question for p in report.pending_items}
    assert len(doc["watermarks"]) == len(doc["coverage"]["routes"]) == 9
    assert doc["coverage"]["routes"]["broker_research"]["status"] == "Unavailable"
    # The frozen morning predates the authenticated four-layer file. Any
    # promotional use of today's classifications in this replay is lookahead.
    r8 = doc["coverage"]["routes"]["sector_global_cues"]
    assert r8["status"] == "Unavailable" and r8["screened"] is None and r8["gaps"]
    assert all(m["peer_status"] == "Missing" and m["sector_status"] in ("Partial", "Missing") for m in doc["metrics"])
    assert all(a["session_permission"] == "Unknown" for a in doc["access"] if a["label"] == "Unknown")
    for name in ("research_queue", "raw_index", "source_receipts"):
        ref = doc["archive"][name]
        assert sha256((tmp_path / ref["file_id"]).read_bytes()).hexdigest() == ref["sha256"]
    if os.environ.get("TITAN_RESEARCH_SCHEMA"):
        from jsonschema import Draft202012Validator, FormatChecker
        schema = json.loads(Path(os.environ["TITAN_RESEARCH_SCHEMA"]).read_bytes())
        Draft202012Validator(schema, format_checker=FormatChecker()).validate(doc)


def test_recovered_history_is_retrospective_only_and_quarantines_actions(inputs):
    root, _ = inputs
    cutoff = datetime.fromisoformat("2026-12-15T11:36:04+05:30")
    data = load_staged_session_data(staging_root=root / "staging", ingest_job="ingest-morning",
                                    session_date=DAY, disclosure_cutoff=cutoff, price_cutoff=cutoff)
    t = run_discovery_triage(data, session_date=DAY, run_id="retrospective", cutoff=cutoff)
    # R29 resolves old ISINs on three non-bonus actions. Cross-event measures
    # are quarantined. SHIVAMAUTO was the sole additional legacy momentum signal.
    holds = {"SHIVAMAUTO": "2026-10-15", "NATCOPHARM": "2026-10-01", "HINDCOMPOS": "2026-10-16"}
    instruments = {x.ticker:x for x in t.momentum_scan.listings if x.exchange == "NSE"}
    assert all(not instruments[k].adjustment_verified and instruments[k].history_start == v
               for k,v in holds.items())
    assert not any(p.provenance.observed_at and p.security.ticker in holds for p in t.pending_items)
    for k, value in {"TECHM":876.087, "PASHUPATI":34.588, "MOLDTKPAC":325.6125}.items():
        assert instruments[k].adjustment_verified and abs(instruments[k].ma50-value)<1e-7
    assert t.accounting.raw_items == t.accounting.unique_items == 1467
    assert t.accounting.pending_items == 1444 and t.accounting.assessed_items == 0
    signals = {p.security.listing_id for p in t.pending_items if p.provenance.observed_at}
    hybrid = sum(p.security.listing_id in signals and p.is_consequential for p in t.pending_items
                 if not p.provenance.observed_at)
    assert hybrid > 0
    assert Counter(c.route.value for c in t.candidates) == {"Momentum": 766, "Event": 676, "Hybrid": hybrid}
    assert len({c.candidate_id for c in t.candidates}) == 1442 + hybrid
    assert data.history_health["confirmed_calendar_sessions"] == 60
    assert set(data.history_health["counts"]) == {"NSE", "BSE", "delivery", "indices"}
    assert not (t.headline_decisions or t.flagged_decisions or t.rejected_thesis_items)
    assert t.momentum_scan.metric_counts["ma50"] == 3006
    assert t.momentum_scan.metric_counts["rvol20"] == 3551
    excluded = [x for x in t.momentum_scan.listings if not x.adjustment_verified]
    assert Counter(x.exchange for x in excluded) == {"BSE": 53, "NSE": 11}
    assert all(x.issues[0].status == "Quarantined" and not x.returns and x.previous_close is None
               and x.ma20 is x.ma50 is x.breakout_20d is x.breakout_50d is x.rvol20 is None for x in excluded)
    assert not {x.isin for x in excluded} & {m.isin for m in data.build_market_mover_entries()}


def verify_projection(tmp_path, doc, report):
    folder = tmp_path / "processed"
    root = tmp_path / "research_archive"
    review = json.loads((folder / decision_input.INDEX).read_bytes())
    reader = Lookup(root, review)
    handoff = json.loads(read_pin(root, review["decision_input"]))
    assert handoff == json.loads((folder / decision_input.FILENAME).read_bytes())
    assert handoff["accounting"] == doc["accounting"]
    assert handoff["coverage"] == doc["coverage"] and handoff["watermarks"] == doc["watermarks"]
    assert not handoff["history"]["core_files_verified"]
    assert handoff["history"]["required"] == 60
    assert not handoff["rejected"] and handoff["parent_status_count"] == 1390
    assert "groups" not in review and len(review["page_ids"]) <= 32
    paged = [g for page in review["page_ids"] for g in reader.fetch(page)["groups"]]
    assert sorted(paged, key=lambda g:g["listing"]) == sorted(handoff["groups"], key=lambda g:g["listing"])
    questions = {}
    cases = set()
    for group in paged:
        for alias, route, linked, _ in group["cases"]:
            case = reader.fetch(alias)
            assert case["route"] == route == "Event" and case["support_evidence_ids"]
            assert case["event_ids"] == [reader.fetch(link)["event_id"] for link in linked]
            cases.add(case["candidate_id"])
        for event in group["events"]:
            original = reader.fetch(event["event"])
            assert original["triage"]["consequential"] and event["why"] and event["next"]
            assert original["evidence_ids"] == [reader.fetch(k)["evidence_id"] for k in event["evidence"]]
            assert original["event_id"] not in questions
            questions[original["event_id"]] = event["question"]
    assert cases == {c.candidate_id for c in report.candidates}
    assert questions == {p.event_id:p.exact_unanswered_question for p in report.pending_items if p.is_consequential}
    assert sum(len(g.get("deals",{}).get("trades",[])) for g in paged) == 192
    assert any(g.get("deals",{}).get("both_sides") for g in paged)
    assert handoff["candidate_counts"] == dict(Event=676, Momentum=0, Hybrid=0)
    assert not any(g["metrics"].get("ma50_inr") or g["metrics"].get("rvol20") for g in paged)
