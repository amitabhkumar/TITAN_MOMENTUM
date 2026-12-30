"""Synthetic isolation plan. Metadata requests are intercepted before any network access."""
from datetime import datetime
import json
from unittest.mock import Mock, call, patch

import pytest

from titan.pipeline import execution_identity as identity
from titan.pipeline.stage_ledger import reserve_daily

PROJECT = 'fixture-lab'
ACCOUNT = 'fixture-run@fixture-lab.iam.gserviceaccount.com'
ROOT = 'fixture-data'
CONTROL = 'fixture-selection'
LEDGER = 'gs://fixture-sandbox/test/private'


@pytest.fixture
def env():
    user, withdrawals = 'fixture-user', 'fixture-withdrawals'
    pin = identity.isolated_scope_sha256(PROJECT, ACCOUNT, ROOT, CONTROL, LEDGER, user, withdrawals,
                                         client_id='fixture', parent_id='fixture-parent')
    return dict(TITAN_P0_ISOLATED_PARENT_ID='fixture-parent',
                CLOUD_RUN_JOB=identity.ISOLATED_JOB, CLOUD_RUN_EXECUTION=identity.ISOLATED_JOB+'-abcd2',
                CLOUD_RUN_TASK_COUNT='1', CLOUD_RUN_TASK_ATTEMPT='0', CLOUD_RUN_TASK_INDEX='0',
                TITAN_P0_ISOLATED='1', TITAN_P0_PRIVATE_REVIEW='1', TITAN_P0_ISOLATED_SCOPE_SHA256=pin,
                TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID=user, TITAN_P0_WITHDRAWALS_ID=withdrawals,
                TITAN_P0_DURABLE_STAGE_LEDGER=LEDGER, TITAN_P0_CONTROL_FOLDER_ID=CONTROL,
                GDRIVE_ROOT_FOLDER_ID=ROOT, GDRIVE_CLIENT_ID='fixture', GDRIVE_CLIENT_SECRET='fixture',
                GDRIVE_REFRESH_TOKEN='fixture')


@pytest.fixture(autouse=True)
def metadata():
    identity._runtime_identity.cache_clear()
    with patch.object(identity, 'HTTPConnection') as connection:
        reply = Mock(status=200)
        reply.getheader.return_value = 'Google'
        reply.read.side_effect = [PROJECT.encode(), ACCOUNT.encode()]
        connection.return_value.getresponse.return_value = reply
        yield connection
    identity._runtime_identity.cache_clear()


def test_exact_scope_startup_only_accesses_identity_endpoints_once(env, metadata):
    started = datetime.fromisoformat('2026-03-02T20:45:00+05:30')
    with patch('titan.pipeline.cloud_ledger.reserve') as reserve:
        reserve_daily('run-evening', started, environ=env)
        reserve.assert_called_once_with(LEDGER, 'run-evening', started.isoformat(timespec='microseconds'),
                                        env['CLOUD_RUN_EXECUTION'])
    name, raw = identity.startup_record('run-evening', environ=env)
    assert name == 'STARTUP-titan-run-evening-isolated-abcd2-0-0.json'
    row = json.loads(raw)
    assert row['job'] == identity.ISOLATED_JOB and row['execution_image_verified'] is False
    assert b'fixture' not in raw and env['TITAN_P0_ISOLATED_SCOPE_SHA256'].encode() not in raw
    assert metadata.call_args_list == [call('metadata.google.internal', timeout=3)] * 2
    assert metadata.return_value.request.call_args_list == [
        call('GET', '/computeMetadata/v1/' + key, headers={'Metadata-Flavor': 'Google'})
        for key in ('project/project-id', 'instance/service-accounts/default/email')]
    assert metadata.return_value.close.call_count == 2


def test_changing_only_the_canonical_name_is_not_an_opt_in(env, metadata):
    regular = dict(CLOUD_RUN_JOB='titan-run-evening', CLOUD_RUN_EXECUTION='titan-run-evening-q1',
                   CLOUD_RUN_TASK_ATTEMPT='0', CLOUD_RUN_TASK_INDEX='0')
    identity.startup_record('run-evening', environ=regular)
    with pytest.raises(ValueError):
        identity.startup_record('run-evening', environ=dict(regular, CLOUD_RUN_JOB=identity.ISOLATED_JOB,
                                                           CLOUD_RUN_EXECUTION=env['CLOUD_RUN_EXECUTION']))
    for setting in ('TITAN_P0_ISOLATED', 'TITAN_P0_ISOLATED_SCOPE_SHA256'):
        with pytest.raises(ValueError):
            identity.require_daily_identity('run-evening', dict(regular, **{setting: env[setting]}))
    metadata.assert_not_called()


def test_isolated_requires_one_first_task_and_explicit_approval(env, metadata):
    for key, value in [('CLOUD_RUN_JOB', 'titan-run-evening-other'), ('TITAN_P0_ISOLATED', '0'),
                       ('TITAN_P0_PRIVATE_REVIEW', '0'), ('TITAN_P0_ISOLATED_SCOPE_SHA256', ''),
                       ('CLOUD_RUN_EXECUTION', 'titan-run-evening-x'), ('CLOUD_RUN_TASK_COUNT', '2'),
                       ('CLOUD_RUN_TASK_ATTEMPT', '1'), ('CLOUD_RUN_TASK_INDEX', '1'),
                       ('GDRIVE_REFRESH_TOKEN', ''), ('GOOGLE_APPLICATION_CREDENTIALS', '/foreign.json')]:
        with pytest.raises(ValueError):
            identity.require_daily_identity('run-evening', dict(env, **{key: value}))
    with pytest.raises(ValueError):
        identity.require_daily_identity('run-morning', env)
    metadata.assert_not_called()


def test_changed_project_identity_or_storage_cannot_use_approved_pin(env):
    for key, value in [('GDRIVE_ROOT_FOLDER_ID', 'other-root'), ('TITAN_P0_CONTROL_FOLDER_ID', 'elsewhere'),
                       ('TITAN_P0_CONTROL_FOLDER_ID', ROOT), ('TITAN_P0_DURABLE_STAGE_LEDGER', LEDGER+'x'),
                       ('TITAN_P0_DURABLE_STAGE_LEDGER', '/tmp/file.db'), ('GOOGLE_CLOUD_PROJECT', 'wrong'),
                       ('TITAN_P0_ISOLATED_SCOPE_SHA256', 'a'*64)]:
        with pytest.raises(ValueError):
            identity.require_daily_identity('run-evening', dict(env, **{key: value}))
    for pair in [('other-lab', ACCOUNT.replace(PROJECT, 'other-lab')),
                 (PROJECT, ACCOUNT.replace('fixture-run', 'foreign-run'))]:
        with patch.object(identity, '_runtime_identity', return_value=pair), pytest.raises(ValueError):
            identity.require_daily_identity('run-evening', env)


def test_metadata_denial_stops_without_redirect_or_retry(env, metadata):
    metadata.return_value.getresponse.return_value.status = 302
    with pytest.raises(ValueError):
        identity.require_daily_identity('run-evening', env)
    metadata.return_value.request.assert_called_once()
    metadata.return_value.close.assert_called_once()


def test_untrusted_metadata_response_rejected(env, metadata):
    metadata.return_value.getresponse.return_value.getheader.return_value = ''
    with pytest.raises(ValueError):
        identity.require_daily_identity('run-evening', env)
    metadata.return_value.request.assert_called_once()


@pytest.mark.parametrize('job,day,dry,changes', [
    ('run-evening', '2026-03-02', False, {}),
    ('run-evening', None, True, {}),
    ('run-morning', None, False, {}),
    ('run-evening', None, False, {'TITAN_P0_PRIVATE_REVIEW': '0'}),
    ('run-evening', None, False, {'TITAN_P0_ISOLATED': '0'}),
    ('run-evening', None, False, {'CLOUD_RUN_JOB': 'titan-run-evening'}),
    ('run-evening', None, False, {'GDRIVE_ROOT_FOLDER_ID': 'foreign-root'}),
    ('run-evening', None, False, {'TITAN_P0_CONTROL_FOLDER_ID': 'foreign-control'}),
    ('run-evening', None, False, {'TITAN_P0_DURABLE_STAGE_LEDGER': LEDGER + '-other'}),
])
def test_invalid_dispatch_holds_before_reservation_drive_and_ingestion(env, job, day, dry, changes):
    from titan import cli
    with patch.dict('os.environ', dict(env, **changes), clear=True), \
            patch('titan.pipeline.stage_ledger.reserve_daily', side_effect=AssertionError) as reserve, \
            patch.object(cli.GDriveConfig, 'from_env', side_effect=AssertionError) as config, \
            patch.object(cli, 'GoogleDriveStateSync', side_effect=AssertionError) as sync, \
            patch.object(cli, '_run_ingest_job', side_effect=AssertionError) as ingest:
        assert cli.dispatch(job, day, None, dry) == 1
        for boundary in (reserve, config, sync, ingest):
            boundary.assert_not_called()
