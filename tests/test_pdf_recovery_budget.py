from datetime import date
import hashlib

from tests.test_frozen_history import Drive, seed
from titan.storage.frozen_history import load_frozen_history, save_final_frozen_summary, sync_frozen_history
from titan.schemas.sop_v3_models import JsonFreezeState, PdfDeliveryState


def test_receipted_pdf_recovery_shares_budget_with_parent_and_rotates_on_cold_runs(tmp_path):
    drive = Drive()
    parent = seed(drive, "2026-12-07", "RUN1").freeze_record.artifact_basename
    old = [
        seed(drive, "2026-11-25", "RUN1").freeze_record.artifact_basename,
        seed(drive, "2026-11-26", "RUN1").freeze_record.artifact_basename,
    ]
    for basename in old:
        drive.upsert_bytes("frozen", basename + ".freeze_receipt.json", b"{}")
    options = dict(client=drive, frozen_folder_id="frozen", as_of_date=date(2026, 12, 8))
    sync_frozen_history(**options, frozen_dir=tmp_path / "index")
    for slot, expected in enumerate(old):
        cache = tmp_path / str(slot)
        drive.reads.clear()
        assert sync_frozen_history(**options, frozen_dir=cache, limit=2, pdf_recovery_slot=slot) == 2
        snapshot = load_frozen_history(cache)
        assert snapshot.parent_filename == parent + ".json"
        assert snapshot.recovery_basename == expected
        assert (cache / (expected + ".json")).exists()
    limited = tmp_path / "parent-only"
    assert sync_frozen_history(**options, frozen_dir=limited, limit=1, pdf_recovery_slot=0) == 1
    assert load_frozen_history(limited).recovery_basename is None


def test_carried_link_with_replaced_drive_bytes_is_withheld_until_reverified(tmp_path):
    drive = Drive()
    report = seed(drive, "2026-12-03", "RUN1")
    name = report.freeze_record.artifact_basename
    options = dict(client=drive, frozen_folder_id="frozen", as_of_date=date(2026, 12, 8), frozen_dir=tmp_path)
    sync_frozen_history(**options)
    stored = drive.find_file("frozen", name + ".json")
    link = "https://drive.google.com/file/d/prior_id/view"
    md5 = hashlib.md5(b"original PDF").hexdigest()
    record = report.freeze_record.model_copy(update=dict(
        json_state=JsonFreezeState.VERIFIED, durably_frozen=True, json_file_id=stored["id"],
        json_sha256=hashlib.sha256(stored["raw"]).hexdigest(),
        pdf_state=PdfDeliveryState.SAVED, pdf_file_id="prior_id", pdf_link=link, pdf_md5=md5,
    ))
    assert save_final_frozen_summary(drive, tmp_path, report.model_copy(update={"freeze_record": record}))
    item = {"name": name + ".pdf", "id": "prior_id", "webViewLink": link, "md5Checksum": md5}
    drive.folders["pdf"] = {item["name"]: item}
    sync_frozen_history(**options, pdf_recovery_slot=0)
    assert load_frozen_history(tmp_path).freeze_records[0].pdf_link == link
    item["md5Checksum"] = hashlib.md5(b"different PDF").hexdigest()
    sync_frozen_history(**options, pdf_recovery_slot=0)
    state = load_frozen_history(tmp_path)
    assert state.recovery_basename == name
    assert state.freeze_records[0].pdf_link == ""
