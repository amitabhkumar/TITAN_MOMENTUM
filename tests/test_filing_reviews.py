import json
from datetime import datetime
from unittest.mock import MagicMock

import pytest

from tests.pdf_storage import DriveLinkPdfStorage

from titan import cli
from titan.pipeline.filing_reviews import REVIEW_FILENAME, eligible_review, load_bse_filing_reviews
from titan.storage.gdrive import GoogleDriveStateSync


# Example entry for processed/sop_v3_bse_filing_reviews.json; all names/data here are fictional.
REVIEW = {
    "news_id": "test-notice-1", "scrip_code": "500001", "isin": "INE000A01011",
    "attachment": "review-fixture.pdf", "reviewed_at": "2026-12-08T08:15:00+05:30",
    "document_locator": "Page 3, contract terms, paragraphs 1–3",
    "verified_facts": "Issuer signed a five-year INR 120 crore service contract.",
    "economic_flow_mechanism": "Service revenue accrues over five years as milestones are met.",
    "strongest_opposing_case": "Renewal replaces an expiring contract with the same buyer.",
    "unresolved_evidence": "The disclosed terms omit the predecessor annual contract value.",
    "direction": "Uncertain", "confidence": "Low",
    "confidence_reason": "Contract is signed but incremental revenue is unquantified.",
    "materiality_level": "Unverified", "materiality_denominator": "Latest annual revenue of INR 600 crore.",
    "surprise_status": "Unknown",
    "ranking_tradeoff_and_displacement": "Renewal uncertainty places this behind confirmed incremental awards.",
}
SOURCE = {k: REVIEW[k] for k in ("news_id", "scrip_code", "isin", "attachment")}
WINDOW = {"public_time": "2026-12-08T08:00:00", "cutoff": "2026-12-08T03:00:00+00:00"}


def write_reviews(path, *entries):
    (path / REVIEW_FILENAME).write_text(json.dumps({"reviews": entries}), encoding="utf-8")


def test_original_attachment_review_matched_through_cutoff(tmp_path):
    write_reviews(tmp_path, REVIEW, REVIEW)
    reviews = load_bse_filing_reviews(tmp_path)
    review = eligible_review(reviews, **SOURCE, **WINDOW)
    assert review and review.verified_facts == REVIEW["verified_facts"]
    assert eligible_review(reviews, **SOURCE, **dict(WINDOW, cutoff=REVIEW["reviewed_at"])) == review


@pytest.mark.parametrize("changes", [
    {"news_id": "other"}, {"scrip_code": "500002"}, {"isin": "INE000A01029"},
    {"attachment": "new-version.pdf"}, {"public_time": "2026-12-08T08:16:00"},
    {"public_time": "Unknown"}, {"public_time": "2026-12-08"},
    {"cutoff": "2026-12-08T08:30:00"}, {"cutoff": "2026-12-08T08:14:59+05:30"},
])
def test_unmatched_or_out_of_window_review_is_ineligible(tmp_path, changes):
    write_reviews(tmp_path, REVIEW)
    assert eligible_review(load_bse_filing_reviews(tmp_path), **(SOURCE | WINDOW | changes)) is None


@pytest.mark.parametrize("changes", [
    {"verified_facts": " "}, {"verified_facts": "See attachment"}, {"document_locator": "entire PDF"},
    {"confidence_reason": ""}, {"materiality_level": "Maybe"}, {"attachment": "../other.pdf"},
    {"reviewed_at": "2026-12-08T08:10:00"}, {"reviewed_at": 1796690000},
    {"strongest_opposing_case": "A distinct opposing case conflicts with the other review."},
])
def test_invalid_or_conflicting_entry_blocks_only_its_filing(tmp_path, changes):
    independent = dict(REVIEW, news_id="test-notice-2")
    write_reviews(tmp_path, independent, REVIEW, dict(REVIEW, **changes))
    assert set(load_bse_filing_reviews(tmp_path)) == {independent["news_id"]}


def test_missing_or_malformed_file_supplies_no_reviews(tmp_path):
    assert not load_bse_filing_reviews(tmp_path)
    (tmp_path / REVIEW_FILENAME).write_text("{")
    assert not load_bse_filing_reviews(tmp_path)


def test_sync_up_preserves_reviewer_owned_file(tmp_path):
    processed = tmp_path / "processed"
    processed.mkdir()
    write_reviews(processed, REVIEW)
    (processed / "digest.json").write_text("{}")
    client = MagicMock()
    sync = GoogleDriveStateSync(client, ledger_dir=tmp_path / "ledger", frozen_dir=tmp_path / "frozen",
                                staging_dir=tmp_path / "staging")
    assert sync.sync_up()["processed_files_pushed"] == 1
    assert [c.args[1] for c in client.upsert_bytes.call_args_list] == ["digest.json"]


@pytest.mark.parametrize(("review_change", "credited"), [
    ({}, True), ({"reviewed_at": "2026-12-08T08:31:00+05:30"}, False),
    ({"scrip_code": "500002"}, False),
])
def test_formal_morning_freezes_only_cutoff_eligible_original_review(tmp_path, monkeypatch, review_change, credited):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat("2026-12-08T08:45:00+05:30").astimezone(tz)

    monkeypatch.setattr(cli, "datetime", Clock)
    staging = tmp_path / "staging"
    bse = staging / "ingest-morning" / "2026-12-08" / "bse_data"
    (bse / "security_master").mkdir(parents=True)
    (bse / "security_master/security_master.csv").write_text(
        "SCRIP_CD,ISIN_NUMBER,Status,Segment,GROUP,Issuer_Name\n"
        "500001,INE000A01011,Active,Equity,A,Example Issuer Ltd\n")
    (bse / "announcements").mkdir()
    (bse / "announcements/announcements.json").write_text(json.dumps([{
        "SCRIP_CD": 500001, "NEWSID": REVIEW["news_id"], "ATTACHMENTNAME": REVIEW["attachment"],
        "DissemDT": WINDOW["public_time"], "HEADLINE": "Issuer signs service contract",
    }]))
    processed = tmp_path / "processed"
    processed.mkdir()
    write_reviews(processed, REVIEW | review_change)
    rc = cli._run_formal_pipeline_job(
        "pipeline-morning", "2026-12-08", staging_dir=staging,
        watermark_ledger=cli.WatermarkLedger(tmp_path / "watermarks.jsonl"),
        frozen_storage=cli.LocalFilesystemStorage(tmp_path / "frozen"),
        pdf_storage=DriveLinkPdfStorage(tmp_path / "pdf"),
        outcome_ledger=cli.OutcomeLedger(tmp_path / "outcomes.jsonl"),
        failure_ledger=cli.FailureLedger(tmp_path / "failures.jsonl"),
        weekly_ledger=cli.WeeklyReviewLedger(tmp_path / "weekly.jsonl"),
    )
    assert rc == 0
    [frozen] = [p for p in (tmp_path / "frozen").glob("*.json") if not p.name.endswith(".freeze_receipt.json")]
    report = json.loads(frozen.read_text())
    digest = json.loads((processed / "sop_v3_latest_session_digest.json").read_text())
    for output in (report, digest["triage_summary"]):
        assert output["accounting"]["unique_items"] == 1
        assert output["accounting"]["assessed_items"] == int(credited)
        assert output["accounting"]["pending_items"] == int(not credited)
        if credited:
            # A verified filing cannot itself grant trading access.
            assert not output["flagged_decisions"] and not output["headline_decisions"]
            [card] = output["developing_restriction_items"]
            assert card["access_status"]["label"] == "Unknown"
            assert card["extension_review"]["prior_rise_pct"] is None
            assert "Unavailable" in card["prior_price_response"] and "+0.00%" not in card["prior_price_response"]
            for key in ("news_id", "attachment", "document_locator", "verified_facts"):
                assert REVIEW[key] in card["verified_facts"]
        else:
            [pending] = output["pending_items"]
            assert pending["source_record_id"] == REVIEW["news_id"] and pending["is_consequential"]
            assert output["accounting"]["candidate_signals_separate"] == 0
