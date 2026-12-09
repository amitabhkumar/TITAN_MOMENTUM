import hashlib
import json
from datetime import date, datetime, timezone

import pytest

from tests.test_frozen_history import Drive, seed
from titan.render.pdf_delivery import render_titan_report_pdf_bytes
from titan.schemas.sop_v3_models import FreezeRecord, JsonFreezeState, PdfDeliveryState, TitanRunReport
from titan.storage.frozen_history import (
    PublishedResponse, acknowledge_pdf_publication, load_frozen_history,
    save_final_frozen_summary, sync_frozen_history,
)


class PublisherDrive(Drive):
    root_folder_id = "root"

    def list_folders(self, root):
        return [{"name": key, "id": key} for key in self.folders]

    def download_bytes(self, file_id):
        if file_id == "pdf-1":
            self.reads.append(file_id)
            return self.pdf_item["raw"]
        return super().download_bytes(file_id)

    @property
    def pdf_item(self):
        return next(iter(self.folders["pdf"].values()))


@pytest.fixture
def publication(tmp_path):
    drive = PublisherDrive()
    drive.folders["pdf"] = {}
    report = seed(drive, "2026-12-07", "RUN7")
    basename = report.freeze_record.artifact_basename
    raw = drive.folders["frozen"][basename + ".json"]["raw"]
    (tmp_path / (basename + ".json")).write_bytes(raw)
    link = "https://drive.google.com/file/d/pdf-1/view"
    record = report.freeze_record.model_copy(update={
        "json_state": JsonFreezeState.VERIFIED, "durably_frozen": True, "json_file_id": "frozen/" + basename + ".json",
        "verified_at_ist": "2026-12-07T15:00:00+00:00", "json_sha256": hashlib.sha256(raw).hexdigest(),
        "pdf_state": PdfDeliveryState.SAVED, "pdf_file_id": "pdf-1", "pdf_link": link,
        "carry_forward_record_id": basename,
    })
    report = report.model_copy(update={"freeze_record": record})
    drive.upsert_bytes("pdf", basename + ".pdf", render_titan_report_pdf_bytes(report))
    drive.pdf_item.update(id="pdf-1", modifiedTime="2026-12-07T15:10:00Z")
    assert save_final_frozen_summary(drive, tmp_path, report)
    posted = PublishedResponse(response_id="posted-7", published_at=datetime(2026, 12, 7, 16, tzinfo=timezone.utc),
                               visible_urls=[link], evidence_source="chatgpt_export", evidence_sha256="e" * 64)
    args = {"basename": basename, "frozen_sha256": record.json_sha256, "response_id": posted.response_id,
            "fetch_posted_response": lambda response_id: posted}
    return drive, args, posted


def test_receipt_requires_actual_response_preserves_source_and_is_idempotent(publication, tmp_path):
    drive, args, posted = publication
    basename = args["basename"]
    original = drive.folders["frozen"][basename + ".json"]["raw"]
    assert acknowledge_pdf_publication(drive, **args)
    writes = len(drive.folders["frozen_index"])
    drive.reads.clear()
    assert acknowledge_pdf_publication(drive, **args)
    assert not drive.reads and len(drive.folders["frozen_index"]) == writes
    sync_frozen_history(drive, frozen_folder_id="frozen", frozen_dir=tmp_path, as_of_date=date(2026, 12, 7))
    state = load_frozen_history(tmp_path)
    assert state.freeze_records[0].pdf_state == PdfDeliveryState.LINKED
    assert state.freeze_records[0].carry_forward_record_id == ""
    receipt = state.publications[basename]
    assert (receipt.published_at, receipt.response_id, receipt.pdf_link) == (
        posted.published_at, posted.response_id, posted.visible_urls[0])
    assert receipt.evidence_sha256 == posted.evidence_sha256
    assert receipt.pdf_sha256 == hashlib.sha256(drive.pdf_item["raw"]).hexdigest()
    assert drive.folders["frozen"][basename + ".json"]["raw"] == original


@pytest.mark.parametrize("case", ["missing_response", "different_response", "different_link", "wrong_basename",
                                  "wrong_hash", "source_replaced", "wrong_pdf", "later_pdf", "before_freeze",
                                  "future_post", "missing_saved", "ambiguous_folder"])
def test_unproven_publication_cannot_promote_or_modify_archive(publication, case):
    drive, args, posted = publication
    if case == "missing_response":
        args["fetch_posted_response"] = lambda _: None
    elif case == "different_response":
        args["response_id"] = "different"
    elif case == "different_link":
        args["fetch_posted_response"] = lambda _: posted.model_copy(update={"visible_urls": [posted.visible_urls[0] + "x"]})
    elif case == "wrong_basename":
        args["basename"] += "OTHER"
    elif case == "wrong_hash":
        args["frozen_sha256"] = "0" * 64
    elif case == "source_replaced":
        source = drive.folders["frozen"][args["basename"] + ".json"]
        source["raw"] += b" "
        source["md5Checksum"] = hashlib.md5(source["raw"]).hexdigest()
    elif case == "wrong_pdf":
        drive.pdf_item.update(raw=b"%PDF-wrong", md5Checksum=hashlib.md5(b"%PDF-wrong").hexdigest())
    elif case == "later_pdf":
        drive.pdf_item["modifiedTime"] = "2026-12-08T00:00:00Z"
    elif case == "before_freeze":
        drive.pdf_item["modifiedTime"] = "2026-12-06T15:00:00Z"
        args["fetch_posted_response"] = lambda _: posted.model_copy(update={"published_at": posted.published_at.replace(day=6)})
    elif case == "future_post":
        args["fetch_posted_response"] = lambda _: posted.model_copy(update={"published_at": posted.published_at.replace(year=2099)})
    elif case == "missing_saved":
        drive.folders["frozen_index"].clear()
    else:
        folders = drive.list_folders(drive.root_folder_id)
        drive.list_folders = lambda _: [*folders, {"name": "pdf", "id": "other"}]
    before = list(drive.folders["frozen_index"])
    assert not acknowledge_pdf_publication(drive, **args)
    assert list(drive.folders["frozen_index"]) == before


def test_verified_legacy_template_and_freeze_receipt_can_establish_actual_post(publication, tmp_path):
    drive, args, posted = publication
    basename = args["basename"]
    frozen = drive.folders["frozen"][basename + ".json"]
    original = TitanRunReport.model_validate_json(frozen["raw"])
    header = next(iter(drive.folders["frozen_index"].values()))
    record = FreezeRecord.model_validate(json.loads(header["description"])["record"])
    drive.upsert_bytes("frozen", basename + ".freeze_receipt.json", record.model_dump_json().encode())
    drive.folders["frozen_index"].clear()
    historical_pdf = render_titan_report_pdf_bytes(original.model_copy(update={"freeze_record": record}),
                                                    _legacy_template=True)
    drive.pdf_item.update(raw=historical_pdf, md5Checksum=hashlib.md5(historical_pdf).hexdigest())
    assert acknowledge_pdf_publication(drive, **args)
    drive.reads.clear()
    assert acknowledge_pdf_publication(drive, **args)
    assert drive.reads == []
    sync_frozen_history(drive, frozen_folder_id="frozen", frozen_dir=tmp_path,
                        as_of_date=date(2026, 12, 7), pdf_recovery_slot=0)
    history = load_frozen_history(tmp_path)
    assert history.publications[basename].response_id == posted.response_id
    assert not history.unknown_pdf and history.recovery_basename is None


def test_unproven_raw_and_v4_compact_link_claims_remain_open(publication, tmp_path):
    drive, args, _ = publication
    stem = args["basename"]
    name = stem + ".json"
    source = drive.folders["frozen"][name]
    raw = json.loads(source["raw"])
    raw["freeze_record"].update(pdf_state="Linked", pdf_link="https://drive.google.com/file/d/pdf-1/view", pdf_file_id="pdf-1")
    drive.upsert_bytes("frozen", name, json.dumps(raw).encode())
    drive.upsert_bytes("frozen", stem + ".freeze_receipt.json", b"{}")  # enough for candidate selection only
    drive.folders["frozen_index"].clear()
    kw = dict(frozen_folder_id="frozen", frozen_dir=tmp_path, as_of_date=date(2026, 12, 7), pdf_recovery_slot=0)
    sync_frozen_history(drive, **kw)
    state = load_frozen_history(tmp_path)
    assert state.unknown_pdf == state.unverified_link_claims == [stem]
    assert state.recovery_basename == stem and state.freeze_records[0].carry_forward_record_id == stem

    # Simulate the old final-Linked metadata that was written from a generated footer.
    old_index = next(iter(drive.folders["frozen_index"].values()))
    old_header = json.loads(old_index["description"])
    original = TitanRunReport.model_validate(raw)
    current_sha = hashlib.sha256(drive.folders["frozen"][name]["raw"]).hexdigest()
    old_claim = original.freeze_record.model_copy(update={
        "json_state": JsonFreezeState.VERIFIED, "durably_frozen": True, "json_sha256": current_sha,
        "json_file_id": source["id"], "verified_at_ist": "2026-12-07T15:00:00Z",
    })
    old_header.update(final=True, record=old_claim.model_dump(mode="json"), unverified_link_claim=False)
    old_name = old_index["name"].replace("-legacy.json", "-final-Linked.json")
    drive.upsert_bytes("frozen_index", old_name, b"[]", description=json.dumps(old_header))
    sync_frozen_history(drive, **kw)
    state = load_frozen_history(tmp_path)
    assert state.recovery_basename == stem and state.freeze_records[0].pdf_state == PdfDeliveryState.PENDING
    assert state.unverified_link_claims == [stem] and not state.publications

    # A newly verified Saved outcome outranks both claims; neither can overwrite it.
    saved = old_claim.model_copy(update={"pdf_state": PdfDeliveryState.SAVED, "carry_forward_record_id": stem})
    for record in (saved, old_claim):
        assert save_final_frozen_summary(drive, tmp_path, original.model_copy(update={"freeze_record": record}))
    sync_frozen_history(drive, **kw)
    state = load_frozen_history(tmp_path)
    assert state.freeze_records[0].pdf_state == PdfDeliveryState.SAVED
    assert not state.unverified_link_claims and not state.publications
    assert json.loads(drive.folders["frozen"][name]["raw"])["freeze_record"]["pdf_state"] == "Linked"
