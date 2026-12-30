"""Adversarial isolated startup tests. No user data, credentials or network."""
from hashlib import sha256
import os
import re
from unittest.mock import Mock, patch

import pytest

from test_isolated_identity import ACCOUNT, PROJECT, env, metadata
from titan import cli
from titan.pipeline import execution_identity as identity
from titan.pipeline.isolated_folders import evening_paths, require_isolated_folders
from titan.pipeline.review_contract import digest
from titan.pipeline.review_delivery import WITHDRAWALS
from titan.storage.gdrive import FOLDER_MIME, GoogleDriveClient

DAY = "2026-04-07"
PARENT = "TITAN_P0_ISOLATED_PARENT_ID"
ROOT = "GDRIVE_ROOT_FOLDER_ID"
CONTROL = "TITAN_P0_CONTROL_FOLDER_ID"
WITHDRAWN = "TITAN_P0_WITHDRAWALS_ID"
PIN = "TITAN_P0_ISOLATED_SCOPE_SHA256"


def plan(e):
    # Independent public schema calculation. Deliberately bypass the helper so
    # a wrongly approved plan still must be rejected by the runtime.
    return dict(schema="TITAN_ISOLATED_SCOPE_3", job=identity.ISOLATED_JOB,
                project=PROJECT, service_account=ACCOUNT, root=e[ROOT], control=e[CONTROL],
                ledger=e["TITAN_P0_DURABLE_STAGE_LEDGER"],
                permission_id=e["TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID"],
                withdrawals_id=e[WITHDRAWN], client_id=e["GDRIVE_CLIENT_ID"],
                parent_id=e[PARENT], scope="https://www.googleapis.com/auth/drive.file")


@pytest.mark.parametrize("key", [PARENT, ROOT, CONTROL, WITHDRAWN])
def test_even_recalculated_pin_cannot_override_production_exclusion(env, key, monkeypatch):
    protected = "synthetic-protected-root"
    monkeypatch.setattr(identity, "_PROTECTED_ROOTS", {sha256(protected.encode()).hexdigest()})
    env[key] = protected
    env[PIN] = digest(plan(env))
    with patch.dict(os.environ, env, clear=True), patch.object(cli, "build_drive_service") as drive, \
            patch("titan.pipeline.stage_ledger.reserve_daily") as reserve, patch.object(cli, "_run_ingest_job") as ingest:
        assert cli.dispatch("run-evening", None, None, False) == 1
        for boundary in drive, reserve, ingest:
            boundary.assert_not_called()


@pytest.mark.parametrize("key,value", [
    (ROOT, "root"), (PARENT, "root"), (CONTROL, "fixture-parent"), (PARENT, "fixture-withdrawals"),
    ("GDRIVE_CLIENT_ID", "changed-client"), ("GDRIVE_CLIENT_ID", "fixture "),
    (PARENT, "other-parent"), (PARENT, ""),
])
def test_invalid_or_substituted_plan_is_rejected_before_drive(env, key, value):
    assert env[PIN] == digest(plan(env))
    env[key] = value
    if value in ("root", "fixture-parent", "fixture-withdrawals"):
        env[PIN] = digest(plan(env))
    service = Mock()
    with pytest.raises(ValueError):
        identity.require_isolated_drive(service, env)
    assert not service.mock_calls


def test_old_plan_cannot_authorize_a_new_client(env):
    old = plan(env)
    for k in ("client_id", "scope", "parent_id"):
        del old[k]
    old["schema"] = "TITAN_ISOLATED_SCOPE_2"
    env[PIN] = digest(old)
    with pytest.raises(ValueError):
        identity.require_daily_identity("run-evening", env)


def test_parent_marker_alone_cannot_fall_through_to_regular_cloud_job():
    e = {"CLOUD_RUN_JOB": "titan-run-evening", PARENT: "test-parent"}
    with patch.dict(os.environ, e, clear=True), patch.object(cli, "build_drive_service") as build:
        assert cli.dispatch("run-evening", None, None, False) == 1
        build.assert_not_called()


def folder(ident, parent, name="sample"):
    return dict(id=ident, name=name, parents=[parent], mimeType=FOLDER_MIME, trashed=False,
                capabilities={"canAddChildren": True}, shared=False, isAppAuthorized=True, ownedByMe=True)


@pytest.fixture
def fixture_drive(env):
    service = Mock()
    files = service.files.return_value
    service.about.return_value.get.return_value.execute.return_value = {
        "user": {"permissionId": env["TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID"]}}
    objects = {env[PARENT]: folder(env[PARENT], "my-drive"),
               env[ROOT]: folder(env[ROOT], env[PARENT]), env[CONTROL]: folder(env[CONTROL], env[PARENT]),
               env[WITHDRAWN]: dict(id=env[WITHDRAWN], name=WITHDRAWALS, parents=[env[CONTROL]],
                                    mimeType="application/json", trashed=False)}

    def read(*, fileId, **_):
        request = Mock()
        request.execute.return_value = objects[fileId]
        return request

    def discover(*, q, **_):
        name, parent = re.findall(r"'([^']+)'", q)
        key = sha256((parent + "/" + name).encode()).hexdigest()
        request = Mock()
        request.execute.return_value = dict(incompleteSearch=False, files=[folder(key, parent, name)])
        return request

    files.get.side_effect = read
    files.list.side_effect = discover
    with patch.dict(os.environ, env, clear=True):
        yield service, objects
    for method in (files.create, files.update, files.delete, files.copy):
        method.assert_not_called()


def test_valid_siblings_and_every_planned_stage_visible_before_reservation(fixture_drive, env):
    service, _ = fixture_drive
    client = GoogleDriveClient(service, env[ROOT])
    require_isolated_folders(client, env, DAY)
    assert [c.kwargs["fileId"] for c in service.files.return_value.get.call_args_list] == [
        env[PARENT], env[ROOT], env[CONTROL]]
    expected = {path[:i+1] for path in evening_paths(DAY) for i in range(len(path))}
    assert {("execution_identity",), ("filing_evidence", "bse_v1"),
            ("staging", "ingest-eod", DAY, "bse_data", "announcements"),
            ("staging", "pipeline-evening", DAY)} <= expected
    assert service.files.return_value.list.call_count == len(expected) == len(client._folder_cache)


@pytest.mark.parametrize("key,changes", [
    (PARENT, {"shared": True}), (PARENT, {"isAppAuthorized": False}),
    (ROOT, {"id": "other"}), (ROOT, {"trashed": True}), (ROOT, {"parents": []}),
    (ROOT, {"shortcutDetails": {}}), (ROOT, {"ownedByMe": False}), (ROOT, {"shared": None}),
    (CONTROL, {"parents": ["other"]}), (CONTROL, {"mimeType": "text/plain"}),
    (CONTROL, {"capabilities": {}}), (CONTROL, {"capabilities": {"canAddChildren": False}}),
])
def test_wrong_boundary_holds_before_child_discovery(env, fixture_drive, key, changes):
    service, objects = fixture_drive
    objects[env[key]].update(changes)
    with pytest.raises(ValueError):
        require_isolated_folders(GoogleDriveClient(service, env[ROOT]), env, DAY)
    service.files.return_value.list.assert_not_called()


@pytest.mark.parametrize("hidden", ["root", "control", "execution_identity", "announcements"])
def test_hidden_destinations_stop_before_reserving_or_ingesting(env, fixture_drive, hidden):
    service, objects = fixture_drive
    files = service.files.return_value
    if hidden in ("root", "control"):
        del objects[env[ROOT if hidden == "root" else CONTROL]]
    else:
        find = files.list.side_effect

        def hide(**kwargs):
            request = find(**kwargs)
            if f"'{hidden}'" in kwargs["q"]:
                request.execute.return_value["files"] = []
            return request

        files.list.side_effect = hide
    with patch.object(cli, "build_drive_service", return_value=service), \
            patch("titan.pipeline.stage_ledger.reserve_daily") as reserve, patch.object(cli, "_run_ingest_job") as ingest:
        assert cli.dispatch("run-evening", None, None, False) == 1
        reserve.assert_not_called()
        ingest.assert_not_called()
        if hidden in ("root", "control"):
            assert files.get.call_args.kwargs["fileId"] == env[ROOT if hidden == "root" else CONTROL]
        else:
            assert f"'{hidden}'" in files.list.call_args.kwargs["q"]


def test_startup_readback_failure_blocks_sync_even_with_visible_folders(env, fixture_drive):
    service, _ = fixture_drive
    with patch.object(cli, "build_drive_service", return_value=service), \
            patch("titan.pipeline.stage_ledger.reserve_daily") as reserve, \
            patch("titan.pipeline.preliminary.put_once", side_effect=ValueError) as put, \
            patch.object(cli, "GoogleDriveStateSync") as sync, patch.object(cli, "_run_ingest_job") as ingest:
        assert cli.dispatch("run-evening", None, None, False) == 1
        reserve.assert_called_once()
        put.assert_called_once()
        sync.assert_not_called()
        ingest.assert_not_called()
