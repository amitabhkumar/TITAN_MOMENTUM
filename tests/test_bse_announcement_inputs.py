import hashlib
import json

import pytest

from titan.pipeline.staged_loader import load_staged_session_data


@pytest.fixture
def folder(tmp_path):
    directory = tmp_path / "ingest-postmarket" / "2026-12-07" / "bse_postmarket_snapshots" / "announcements"
    directory.mkdir(parents=True)
    return directory


def load(folder):
    return load_staged_session_data(
        staging_root=folder.parents[3],
        ingest_job="ingest-postmarket",
        session_date="2026-12-07",
    )


def save_part(folder, name, news_id):
    body = json.dumps([{"NEWSID": news_id}]).encode()
    (folder / name).write_bytes(body)
    return {"file": name, "sha256": hashlib.sha256(body).hexdigest()}


def validated(files):
    return {"dataset": "announcements", "status": "VALIDATED_DATED_RECORDS",
            "expected_rows": len(files), "captured_unique_rows": len(files),
            "exports": [{"files": files}] if files else []}


@pytest.mark.parametrize("current", [
    {"dataset": "announcements", "status": "ACCESS_BLOCKED"},
    validated([]),
])
def test_current_dataset_status_overrides_stale_success_on_disk(folder, current):
    part = save_part(folder, "announcements.json", "stale")
    (folder / "manifest.json").write_text(json.dumps(validated([part])))
    (folder.parent / "manifest.json").write_text(json.dumps({"datasets": [current]}))
    assert load(folder).bse_announcements == []


def test_failed_step_overrides_stale_manifests(folder):
    part = save_part(folder, "announcements.json", "stale")
    (folder.parent / "manifest.json").write_text(json.dumps({"datasets": [validated([part])]}))
    (folder.parent.parent / "ingest_summary.json").write_text(json.dumps({
        "steps": {"bse_postmarket_snapshots": {"status": "FAILED", "ok": False}}
    }))
    assert load(folder).bse_announcements == []


def test_only_matching_complete_manifest_parts_reach_discovery(folder):
    save_part(folder, "announcements.json", "stale")
    save_part(folder, "announcements_partial_checkpoint.json", "unchecked")
    parts = [save_part(folder, f"announcements_part{i:03}.json", str(i)) for i in (1, 2)]
    receipt = validated(parts)
    (folder / "manifest.json").write_text(json.dumps(receipt))
    data = load(folder)
    assert data.bse_announcements == [{"NEWSID": "1"}, {"NEWSID": "2"}]
    assert data.loaded_sources == [part["file"] for part in parts]
    receipt["expected_rows"] += 1
    (folder / "manifest.json").write_text(json.dumps(receipt))
    assert load(folder).bse_announcements == []
    receipt["expected_rows"] -= 1
    (folder / "manifest.json").write_text(json.dumps(receipt))
    save_part(folder, parts[-1]["file"], "wrong")
    assert load(folder).bse_announcements == []


def test_legacy_export_excludes_checkpoints_and_unlisted_files(folder):
    for suffix in ("", "_partial_checkpoint", "_old"):
        save_part(folder, f"announcements{suffix}.json", suffix)
    assert load(folder).bse_announcements == [{"NEWSID": ""}]
