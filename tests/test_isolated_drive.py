"""Read-only preflight with synthetic Cloud Run metadata and Drive service."""
from unittest.mock import Mock, call, patch

import pytest

from test_isolated_identity import env, metadata
from titan.pipeline import execution_identity as identity
from titan.pipeline.review_delivery import WITHDRAWALS


@pytest.fixture
def service(env):
    drive = Mock()
    drive.about.return_value.get.return_value.execute.return_value = {
        'user': {'permissionId': env['TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID']}}
    drive.files.return_value.get.return_value.execute.return_value = {
        'id': env['TITAN_P0_WITHDRAWALS_ID'], 'name': WITHDRAWALS,
        'parents': [env['TITAN_P0_CONTROL_FOLDER_ID']], 'mimeType': 'application/json', 'trashed': False}
    return drive


def test_isolation_reads_only_two_metadata_records_once(service, env):
    identity.require_isolated_drive(service, env)
    assert service.mock_calls == [
        call.about(), call.about().get(fields='user(permissionId)'), call.about().get().execute(num_retries=0),
        call.files(), call.files().get(fileId=env['TITAN_P0_WITHDRAWALS_ID'], supportsAllDrives=True,
                                      fields='id,name,mimeType,parents,trashed,shortcutDetails'),
        call.files().get().execute(num_retries=0)]


def test_scope_binds_user_and_withdrawals_before_any_drive_call(service, env):
    with pytest.raises(ValueError):
        identity.require_daily_identity('run-evening', dict(
            CLOUD_RUN_JOB='titan-run-evening', TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID='fixture-user'))
    for key in ('TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID', 'TITAN_P0_WITHDRAWALS_ID'):
        for altered in ({k: v for k, v in env.items() if k != key}, dict(env, **{key: 'other'})):
            with pytest.raises(ValueError):
                identity.require_isolated_drive(service, altered)
    assert not service.mock_calls


def test_isolation_forbids_legacy_parent_overrides_before_access(service, env, metadata):
    for key in ('TITAN_P0_PARENT_INDEX', 'TITAN_P0_PARENT_INDEX_SHA256'):
        for value in ('', 'even-if-pinned'):
            with pytest.raises(ValueError):
                identity.require_isolated_drive(service, dict(env, **{key: value}))
    assert not service.mock_calls
    metadata.assert_not_called()


def test_foreign_or_missing_oauth_user_stops_before_file_access(service, env):
    for response in ({'user': {'permissionId': 'other'}}, {'user': {}}, {}, None):
        service.about.return_value.get.return_value.execute.return_value = response
        with pytest.raises(ValueError):
            identity.require_isolated_drive(service, env)
    service.files.assert_not_called()


@pytest.mark.parametrize('changes', [
    {'id': 'foreign'}, {'name': 'renamed.json'}, {'trashed': True}, {'trashed': 0},
    {'mimeType': 'application/vnd.google-apps.shortcut'}, {'mimeType': 'text/plain'},
    {'shortcutDetails': {'targetId': 'foreign'}}, {'parents': ['other-control']}, {'parents': []},
])
def test_wrong_withdrawal_resource_rejected(service, env, changes):
    read = service.files.return_value.get.return_value.execute
    read.return_value.update(changes)
    with pytest.raises(ValueError):
        identity.require_isolated_drive(service, env)
    read.assert_called_once_with(num_retries=0)


@pytest.mark.parametrize('endpoint', ['about', 'files'])
def test_drive_denial_never_retries(service, env, endpoint):
    request = getattr(service, endpoint).return_value.get.return_value.execute
    request.side_effect = PermissionError()
    with pytest.raises(PermissionError):
        identity.require_isolated_drive(service, env)
    request.assert_called_once_with(num_retries=0)


def test_wrong_drive_user_blocks_dispatch_before_gcs_or_drive_write(service, env):
    from titan import cli
    service.about.return_value.get.return_value.execute.return_value = {'user': {'permissionId': 'other'}}
    with patch.dict('os.environ', env, clear=True), \
            patch.object(cli, 'build_drive_service', return_value=service) as build, \
            patch('titan.pipeline.stage_ledger.reserve_daily', side_effect=AssertionError) as reserve, \
            patch.object(cli, 'GoogleDriveClient', side_effect=AssertionError) as client, \
            patch.object(cli, '_run_ingest_job', side_effect=AssertionError) as ingest:
        assert cli.dispatch('run-evening', None, None, False) == 1
        build.assert_called_once()
        service.about.return_value.get.return_value.execute.assert_called_once_with(num_retries=0)
        for boundary in (service.files, reserve, client, ingest):
            boundary.assert_not_called()
