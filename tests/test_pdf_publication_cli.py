import hashlib
import json
from datetime import date
from types import SimpleNamespace

import pytest

from tests.test_pdf_publication_receipt import publication
from titan import cli
from titan.render.chat_export import read_posted_response
from titan.storage.frozen_history import load_frozen_history, sync_frozen_history


URL = "https://drive.google.com/file/d/pdf-1/view"


def conversation(response_id="posted-7", content=f"[Download the PDF]({URL})", **fields):
    message = dict(id=response_id, author={"role": "assistant"}, recipient="all", channel="final",
                   status="finished_successfully", end_turn=True, create_time=1796659200,
                   content={"content_type": "text", "parts": [content]})
    return {"current_node": "next", "mapping": {
        "answer": {"message": message | fields, "parent": None}, "next": {"parent": "answer"},
    }}


@pytest.mark.parametrize("patch", [
    {"author": {"role": "user"}}, {"recipient": "tool"}, {"channel": "analysis"},
    {"status": "in_progress"}, {"end_turn": False}, {"metadata": {"is_visually_hidden_from_conversation": True}},
    {"create_time": None}, {"update_time": 1},
])
def test_excludes_incomplete_hidden_or_nonassistant_messages(tmp_path, patch):
    path = tmp_path / "conversations.json"
    path.write_text(json.dumps([conversation(**patch)]))
    assert read_posted_response(path, "posted-7") is None


def test_uses_selected_branch_and_visible_link_targets(tmp_path):
    path = tmp_path / "conversations.json"
    alternate = conversation("unselected")["mapping"]["answer"]
    doc = conversation(content=(
        f"`{URL}`\n\n```\n{URL}\n```\n\n<!-- {URL} -->\n\n[]({URL})\n\n"
        f"[{URL}](https://example.com/other)\n\nReal link: {URL}\n"
    ), update_time=1796662800)
    doc["mapping"]["unused-branch"] = alternate
    path.write_text(json.dumps([doc]))
    response = read_posted_response(path, "posted-7")
    assert response.visible_urls == ["https://example.com/other", URL]
    assert response.evidence_sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
    assert response.published_at.timestamp() == 1796662800
    assert read_posted_response(path, "unselected") is None
    path.write_text(json.dumps([doc, doc]))
    assert read_posted_response(path, "posted-7") is None


def test_cli_receipt_reads_export_and_reconciles_the_saved_original(publication, tmp_path, monkeypatch):
    drive, info, expected = publication
    path = tmp_path / "conversations.json"
    args = ["--job", "acknowledge-pdf", "--response-id", expected.response_id,
            "--artifact-basename", info["basename"], "--frozen-sha256", info["frozen_sha256"],
            "--transcript", str(path)]
    monkeypatch.setattr(cli.GDriveConfig, "from_env", lambda: SimpleNamespace(root_folder_id="root"))
    monkeypatch.setattr(cli, "build_drive_service", lambda cfg: object())
    monkeypatch.setattr(cli, "GoogleDriveClient", lambda svc, root: drive)
    monkeypatch.setattr(cli, "dispatch", lambda *a, **kw: pytest.fail("Acknowledgment invoked a scheduled job"))
    for content, rc in ((f"`{URL}`", 1), (f"[{URL}](https://example.org/)", 1), (f"[PDF]({URL})", 0)):
        path.write_text(json.dumps([conversation(content=content, create_time=expected.published_at.timestamp())]))
        assert cli.main(args) == rc
    assert cli.main(args) == 0
    sync_frozen_history(drive, frozen_folder_id="frozen", frozen_dir=tmp_path, as_of_date=date(2026, 12, 7))
    state = load_frozen_history(tmp_path)
    assert state.freeze_records[0].pdf_state.value == "Linked"
    receipt = state.publications[info["basename"]]
    assert receipt.published_at == expected.published_at and receipt.pdf_link == URL
    assert receipt.evidence_sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
