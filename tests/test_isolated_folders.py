"""Synthetic Drive responses for a private test tree. No network or credentials."""
from unittest.mock import Mock, patch

import pytest

from titan.storage import gdrive


ROOT = "fixture-test-data"


def folder(name="frozen", ident="fixture-frozen", parent=ROOT, **changes):
    item = dict(id=ident, name=name, parents=[parent], mimeType=gdrive.FOLDER_MIME, trashed=False,
                isAppAuthorized=True, shared=False, ownedByMe=True)
    return dict(item, **changes)


def page(*items, **changes):
    return dict(dict(files=list(items), incompleteSearch=False), **changes)


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("TITAN_P0_ISOLATED", "1")
    service = Mock()
    yield gdrive.GoogleDriveClient(service, ROOT)
    service.files().create.assert_not_called()
    service.files().update.assert_not_called()


def test_nested_test_paths_resolve_without_implicit_creation(client):
    files = client.service.files()
    files.list.return_value.execute.side_effect = [
        page(folder("staging", "stage")), page(folder("ingest-eod", "eod", "stage")),
        page(folder("2026-11-30", "day", "eod")),
    ]
    assert client.ensure_path(["staging", "ingest-eod", "2026-11-30"]) == "day"
    assert files.list.call_count == 3
    for call, parent in zip(files.list.call_args_list, [ROOT, "stage", "eod"]):
        assert f"'{parent}' in parents" in call.kwargs["q"]
    assert all(c.kwargs == {"num_retries": 0} for c in files.list.return_value.execute.call_args_list)


def test_hidden_dated_folder_blocks_staging(client):
    client.service.files().list.return_value.execute.side_effect = [
        page(folder("staging", "stage")), page(folder("ingest-eod", "eod", "stage")), page()]
    with pytest.raises(ValueError):
        client.ensure_path(["staging", "ingest-eod", "2026-11-30"])


def test_isolated_job_alone_cannot_create_folder(monkeypatch):
    monkeypatch.delenv("TITAN_P0_ISOLATED", raising=False)
    monkeypatch.setenv("CLOUD_RUN_JOB", "titan-run-evening-isolated")
    service = Mock()
    service.files().list.return_value.execute.return_value = page()
    with pytest.raises(ValueError):
        gdrive.GoogleDriveClient(service, ROOT).ensure_folder("frozen")
    service.files().create.assert_not_called()


def test_ambiguous_or_incomplete_single_name_lookup_held(client):
    lookup = client.service.files().list.return_value.execute
    for response in (page(), page(folder(), folder(ident="other")), page(folder(), incompleteSearch=True),
                     page(folder(), nextPageToken="more"), {"files": [folder()]}, None):
        lookup.return_value = response
        with pytest.raises(ValueError):
            client.ensure_folder("frozen")


def test_shortcut_wrong_parent_malformed_and_untrusted_children_held(client):
    lookup = client.service.files().list.return_value.execute
    for changes in (dict(name="other"), dict(parents=["other"]), dict(parents=[]),
                    dict(trashed=True), dict(shortcutDetails={"targetId": "other"}),
                    dict(mimeType="application/vnd.google-apps.shortcut"),
                    dict(isAppAuthorized=False), dict(ownedByMe=False), dict(shared=True),
                    dict(id="root"), dict(id=ROOT), dict(id=None)):
        lookup.return_value = page(folder(**changes))
        with pytest.raises(ValueError):
            client.ensure_folder("frozen")


def test_unverified_parent_is_rejected_before_lookup(client):
    for parent in ("", "root", "another-folder"):
        with pytest.raises(ValueError):
            client.ensure_folder("frozen", parent)
    client.service.files.assert_not_called()


def test_cached_path_cannot_hide_removal_or_replacement(client):
    client.service.files().list.return_value.execute.side_effect = [
        page(folder()), page(), page(folder(ident="replacement"))]
    assert client.ensure_folder("frozen") == "fixture-frozen"
    for _ in range(2):
        with pytest.raises(ValueError):
            client.ensure_folder("frozen")


def test_bulk_discovery_validates_all_pages_before_accepting_children(client):
    files = client.service.files()
    files.list.return_value.execute.side_effect = [
        page(folder(), nextPageToken="more"), page(folder(ident="duplicate"))]
    with pytest.raises(ValueError):
        client.list_folders(ROOT)
    assert files.list.call_args.kwargs["pageToken"] == "more"
    with pytest.raises(ValueError):
        client.ensure_folder("nested", "fixture-frozen")
    assert files.list.call_count == 2


def test_visible_bulk_children_are_usable_ancestors(client):
    files = client.service.files()
    files.list.return_value.execute.side_effect = [
        page(folder(), nextPageToken="more"), page(folder("pdf", "pdf-dir")),
        page(folder("nested", "new-folder", "pdf-dir"))]
    assert [v["name"] for v in client.list_folders(ROOT)] == ["frozen", "pdf"]
    assert client.ensure_folder("nested", "pdf-dir") == "new-folder"


def test_isolated_history_denial_stops_after_one_call(client):
    lookup = client.service.files().list.return_value.execute
    lookup.side_effect = PermissionError()
    with pytest.raises(PermissionError):
        gdrive.GoogleDriveStateSync(client)._find_child_folder_id(ROOT, "staging")
    lookup.assert_called_once_with(num_retries=0)


def test_isolated_retention_never_lists_or_trashes_items(client):
    assert gdrive.GoogleDriveStateSync(client)._prune_old_staging_folders(retention_days=30) == 0
    with pytest.raises(ValueError):
        client.trash_item("old-folder")
    client.service.files.assert_not_called()


def test_standalone_maintenance_cannot_skip_preflight(monkeypatch):
    monkeypatch.setenv("TITAN_P0_ISOLATED", "1")
    with patch.object(gdrive, "build_drive_service") as build, \
            patch.object(gdrive.GDriveConfig, "from_env") as config:
        for args in (["archive-eod", "2026-11-30"], ["sync-down"]):
            monkeypatch.setattr("sys.argv", ["gdrive", *args])
            assert gdrive._cli_main() == 1
        config.assert_not_called()
        build.assert_not_called()


def test_regular_storage_keeps_its_create_and_cache_behavior(monkeypatch):
    monkeypatch.setenv("TITAN_P0_ISOLATED", "0")
    monkeypatch.setenv("CLOUD_RUN_JOB", "titan-run-evening")
    service = Mock()
    service.files().list.return_value.execute.return_value = {"files": []}
    service.files().create.return_value.execute.return_value = {"id": "new-id"}
    regular = gdrive.GoogleDriveClient(service, ROOT)
    assert regular.ensure_folder("frozen") == regular.ensure_folder("frozen") == "new-id"
    service.files().create.assert_called_once()
    service.files().list.assert_called_once()
