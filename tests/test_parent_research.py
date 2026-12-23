"""Synthetic research only. No exchange calls or live storage."""
from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace as NS
import gzip
import hashlib
import json
import pytest

from titan.pipeline.research_updates import load_parent_research
from titan.pipeline.staged_loader import StagedSessionData
from titan.schemas.momentum import MomentumObservation, MomentumEvidence
from titan.schemas.sop_v3_models import PendingItem, RunMode, FreezeRecord


def stamp(hour):
    return f"2026-01-05T{hour}:00:00+05:30"


class Memory:
    def __init__(self):
        self.calls = 0

    def ensure_folder(self, name):
        assert name == "processed"
        return name

    def list_files(self, folder):
        return self.files

    def download_bytes(self, fid):
        assert fid == "review"
        self.calls += 1
        return self.payload


@pytest.fixture
def case(tmp_path):
    pending = PendingItem(
        pending_id="p", decision_id="d", event_id="m", lineage_id="m", source_record_id="m",
        security=dict(issuer_name="Sample", exchange="NSE", ticker="SAMPLE", series="EQ", isin="INE000000001"),
        event_summary="Price change. Observed then.", public_time="session", source="dated prices",
        exact_unanswered_question="Persistence?", why_it_matters="Context", next_checkpoint="Next session",
        is_consequential=True)
    observation = MomentumObservation(signal_id="m", triggers=["range"],
                                      evidence=MomentumEvidence.model_construct(
                                          isin="INE000000001", exchange="NSE", ticker="SAMPLE", series="EQ",
                                          signal_session="2026-01-05", close=4.5, volume=10))
    raw = b"sample frozen input"
    receipt = FreezeRecord(
        artifact_basename="TITAN_V3.0_2026-01-05_EVENING_DISCOVERY_RUN123",
        json_state="Verified", durably_frozen=True, json_file_id="parent",
        json_sha256=hashlib.sha256(raw).hexdigest(), issued_at_ist=stamp(18), verified_at_ist=stamp(19))
    parent = NS(run_id="RUN123", mode=RunMode.EVENING_DISCOVERY, freeze_record=receipt,
                calendar_gate=NS(session_date="2026-01-05"), accounting=NS(pending_items=1),
                pending_items=[pending], momentum_scan=NS(observations=[observation]))
    entry = dict(parent_pending_id="p", parent_decision_id="d", event_id="m", lineage_id="m", record_id="m",
                 decision_id="new", symbol="SAMPLE", original_series="EQ", original_isin="INE000000001",
                 issuer="Sample", venue="NSE", series="EQ", isin="INE000000001", target_series="EQ",
                 question="Persistence?", why="Context", public_time="session", signal_date="2026-01-05",
                 reviewed_ist=stamp(20), retrieved_ist=stamp(17), source_sha256="f"*64,
                 source_url="https://example.org/report", evidence="Dated", next_check="Review",
                 mechanism="Participation", countercase="Reversal", invalidation_or_proof="Range loss",
                 comparison="Flat", forecast_credit="False", holding_confirmed="False", disposition="Assessed",
                 placement="Developing / restriction register", route="Momentum", triggers="range", close="4.50",
                 volume="10", access="Unknown", access_change="", band_change="", gross_delivery="False")
    doc = dict(mode="SUPPLEMENT", version="TITAN MOMENTUM SOP V3.0 Revision 1", signal="2026-01-05",
               target="2026-01-06", run_id="sample", recorded_ist=stamp(21), forecast_created=False,
               forecast_credit=False, prior_forecasts_modified=False, headline=[], flagged=[], selections=[],
               parent=dict(production=dict(json_receipt=receipt.model_dump(mode="json"))),
               research_updates=dict(changes=[entry]))
    client = Memory()
    staged = StagedSessionData(doc["target"], tmp_path, bse_announcement_evidence={"status": "VERIFIED_ZERO"})
    current = deepcopy(parent)
    current.pending_items[0].event_summary = "Price change. Observed later."

    def check(count=1, corrupt=False, published=stamp(22), original=raw):
        content = json.dumps(doc).encode()
        name = f"sop_v3_research_{receipt.json_sha256}_{hashlib.sha256(content).hexdigest()}.json.gz"
        client.payload = gzip.compress(content + (b" " if corrupt else b""))
        client.files = [dict(id="review", modifiedTime=published, name=name)] * count
        return load_parent_research(
            client=client, parent=parent, raw=original, receipt=receipt, current=current, staged=staged,
            cutoff=datetime.fromisoformat(stamp(23)), target="2026-01-06")

    return NS(**locals())


def test_research_scoped_and_non_mutating(case):
    before = deepcopy(case.parent)
    out = case.check()
    assert out["status"] == "INTEGRATED"
    assert out["current_worklist"]["reused_ids"] == ["p"] and not out["forecast_credit"]
    assert case.parent == before and case.client.calls == 1


@pytest.mark.parametrize("key,value", [
    ("forecast_credit", "True"), ("holding_confirmed", True), ("disposition", "BUY"),
    ("parent_pending_id", "bad"), ("parent_decision_id", "bad"), ("lineage_id", "other"),
    ("original_isin", "other"), ("series", "BE"), ("signal_date", "2025-06-01"), ("symbol", "other"),
    ("close", "5"), ("triggers", "other"), ("question", "other"), ("source_sha256", ""),
    ("reviewed_ist", stamp(23)), ("reviewed_ist", "2026-01-05"), ("countercase", ""),
    ("placement", "Headline"), ("route", "Event"), ("record_id", "other"),
])
def test_bad_entry_never_partially_applied(case, key, value):
    case.entry[key] = value
    assert case.check()["retain_all_pending"]


@pytest.mark.parametrize("kind", ["duplicate", "incomplete", "wrong target", "order", "forecast"])
def test_reject_document(case, kind):
    if kind == "duplicate":
        case.doc["research_updates"]["changes"].append(case.entry)
    elif kind == "incomplete":
        case.doc["research_updates"]["changes"].clear()
    elif kind == "wrong target":
        case.doc["target"] = "2026-01-07"
    elif kind == "order":
        case.doc["selections"] = ["SAMPLE"]
    else:
        case.doc["forecast_created"] = True
    assert case.check()["status"] == "REJECTED"


def test_pending_not_closed_even_with_matching_signal(case):
    case.entry["disposition"] = "Pending"
    out = case.check()
    assert not out["assessments"] and out["carried_open"][0]["pending_id"] == "p"
    assert "p" in out["current_worklist"]["review_required"]


@pytest.mark.parametrize("action", ["price", "filing", "action", "access", "evidence", "partial", "missing", "deal"])
def test_changes_reopen_research(case, action):
    if action == "price":
        case.current.momentum_scan.observations[0].evidence.close = 7
    elif action == "filing":
        case.staged.bse_announcements = [{"SCRIP_CD": "1"}]
        case.staged.bse_announcement_listings["1"] = case.pending.security
    elif action == "action":
        case.staged.ca_events = [{"isin": "INE000000001"}]
    elif action == "access":
        case.entry["target_series"] = "BE"
    elif action == "evidence":
        case.current.pending_items[0].attachment = "new"
    elif action == "partial":
        case.staged.bse_announcement_evidence = {"status": "PARTIAL"}
    elif action == "missing":
        case.current.momentum_scan.observations.clear()
    else:
        case.staged.nse_deals.append(NS(symbol="SAMPLE"))
    out = case.check()
    assert "p" in out["current_worklist"]["review_required"]
    assert not out["current_worklist"]["reused_ids"]


@pytest.mark.parametrize("args,expected", [
    ({"count": 0}, "NO_REVIEW"), ({"count": 2}, "REJECTED"),
    ({"published": "2026-01-06T01:00:00+05:30"}, "REJECTED"),
    ({"corrupt": True}, "REJECTED"), ({"original": b"modified"}, "REJECTED")])
def test_untrusted_input(case, args, expected):
    assert case.check(**args)["status"] == expected
    assert case.client.calls == int("corrupt" in args)


def test_action_under_old_isin_still_reopens(case):
    case.staged.ca_events = [{"isin": "INE111111112", "symbol": "SAMPLE"}]
    assert "corporate action" in case.check()["current_worklist"]["review_required"]["p"]


def test_access_label_strict(case):
    case.entry["access"] = "cleared"
    assert case.check()["retain_all_pending"]


def test_parent_only_when_current_signal_absent(case):
    case.current.pending_items.clear()
    case.current.momentum_scan = None
    out = case.check()
    assert out["dispositions"] == {"Assessed": 1}
    assert out["current_worklist"]["current_pending"] == 0


def test_drive_error_does_not_retry(case):
    def failed(_):
        case.client.calls += 1
        raise OSError("unavailable")
    case.client.download_bytes = failed
    assert case.check()["retain_all_pending"]
    assert case.client.calls == 1


def _add_filing(case):
    case.doc["cutoff"] = stamp(20)
    case.doc["supplemental_filings"] = [dict(
        news_id="notice", pending_ids=["p"], published_ist=stamp(20), forecast_credit=False,
        source="https://example.org/filing", finding="Issuer replied", basis="Original", sha256="b"*64)]
    case.doc["supplemental_count"] = 1
    return case.doc["supplemental_filings"][0]


def test_recovered_filing_survives_empty_morning(case):
    item = _add_filing(case)
    result = case.check()
    assert result["supplemental_filings"] == [item]
    assert result["current_worklist"]["review_required"]["p"] == ["supplemental filing"]
    assert not result["current_worklist"]["reused_ids"]


@pytest.mark.parametrize("key,value", [
    ("pending_ids", ["wrong"]), ("pending_ids", []), ("pending_ids", ["p", "p"]),
    ("forecast_credit", True), ("published_ist", stamp(21)), ("source", "local"),
    ("sha256", "x"), ("finding", ""),
])
def test_bad_filing_cannot_authorize_reuse(case, key, value):
    _add_filing(case)[key] = value
    assert case.check()["retain_all_pending"]


def test_incomplete_filing_array_rejected(case):
    _add_filing(case)
    case.doc["supplemental_filings"].clear()
    assert case.check()["retain_all_pending"]


def _unknown_filing(case, code="123456", name="Another issuer", news="sample-news"):
    case.staged.bse_announcement_evidence = {"status": "VERIFIED_EXPORT"}
    case.staged.bse_announcements = [{"SCRIP_CD": code, "NEWSID": news, "SLONGNAME": name}]


def test_unlinked_filing_is_held_separately(case):
    _unknown_filing(case)
    out = case.check()
    work = out["current_worklist"]
    assert work["unresolved_identity_hold"] and work["reused_ids"] == ["p"]
    assert work["unmatched_filings"] == [
        dict(scrip_code="123456", news_id="sample-news", issuer="Another issuer")]
    assert not out["access_clearance"] and not out["forecast_credit"]


def test_unlinked_same_name_reopens_for_identity(case):
    _unknown_filing(case, name="SAMPLE LTD.")
    work = case.check()["current_worklist"]
    assert not work["reused_ids"] and "possible filing" in work["review_required"]["p"]


@pytest.mark.parametrize("code,news", [("", "notice"), ("123456", ""), ("bad", "notice")])
def test_malformed_rows_keep_global_hold(case, code, news):
    _unknown_filing(case, code=code, news=news)
    work = case.check()["current_worklist"]
    assert work["review_required"]["p"] == ["unverified filing identity"]


def test_partial_export_keeps_global_hold(case):
    _unknown_filing(case)
    case.staged.bse_announcement_evidence = {"status": "PARTIAL"}
    work = case.check()["current_worklist"]
    assert not work["reused_ids"] and "unverified disclosure window" in work["review_required"]["p"]


def test_known_and_unknown_together(case):
    _unknown_filing(case)
    case.staged.bse_announcements.append({"SCRIP_CD": "654321"})
    case.staged.bse_announcement_listings["654321"] = case.pending.security
    work = case.check()["current_worklist"]
    assert len(work["unmatched_filings"]) == 1
    assert work["review_required"]["p"] == ["filing"]


def test_access_review_remains_independent(case):
    case.entry["target_series"] = "BE"
    work = case.check()["current_worklist"]
    assert work["access_only_ids"] == ["p"] and work["review_required"]["p"] == ["check access"]


def test_same_disclosure_two_identities():
    from titan.pipeline.research_updates import _deal_aliases
    row = NS(source="NSE_BULK_BLOCK_DEALS", source_record_id="2025-01-02/bulk_deals/2",
             pending_id="old", event_summary="Close changed. bulk_deals #2 Fund BUY 200 units @ 100",
             security=NS(exchange="NSE", ticker="SAMPLE", isin="INE000000001", series="EQ"))
    newer = deepcopy(row)
    newer.pending_id = "fresh"
    newer.security.isin = "UNRESOLVED:SAMPLE"
    newer.security.series = "UNKNOWN"
    newer.event_summary = "Identity uncertain. bulk_deals #2 Fund BUY 200 units @ 100"
    assert _deal_aliases([row], [newer]) == {"fresh": "old"}
    assert _deal_aliases([row], [newer, newer]) == {}
    assert newer.security.series == "UNKNOWN"
    changed = deepcopy(newer)
    changed.security.isin = "INE000000002"
    assert _deal_aliases([row], [changed]) == {}
    changed = deepcopy(newer)
    changed.source_record_id = "2025-01-03/bulk_deals/2"
    assert _deal_aliases([row], [changed]) == {}
    newer.event_summary += " corrected"
    assert _deal_aliases([row], [newer]) == {}
