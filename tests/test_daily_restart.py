"""Private restart controls using synthetic packets and process-local fake storage."""
from datetime import datetime, timedelta
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pytest

from test_preliminary import case
from titan import cli
from titan.pipeline import preliminary
from titan.pipeline.stage_ledger import reserve_daily


NOW = datetime.fromisoformat('2026-03-02T20:45:00+05:30')


def test_reservation_survives_crashed_process_and_stops_before_ingestion(tmp_path, monkeypatch):
    path = tmp_path/'stages.db'
    monkeypatch.setenv('TITAN_P0_PRIVATE_REVIEW', '1')
    monkeypatch.setenv('TITAN_P0_DURABLE_STAGE_LEDGER', str(path))
    monkeypatch.delenv('CLOUD_RUN_JOB', raising=False)
    monkeypatch.delenv('CLOUD_RUN_EXECUTION', raising=False)
    script = """
import os, sys
from datetime import datetime
from titan.pipeline.stage_ledger import reserve_daily
reserve_daily('run-evening', datetime.fromisoformat(sys.argv[1]))
os._exit(13)
"""
    result = subprocess.run([sys.executable, '-B', '-c', script, NOW.isoformat()],
                            cwd=Path(__file__).resolve().parents[1], timeout=15, check=False)
    assert result.returncode == 13
    with patch.object(cli, 'datetime', wraps=datetime) as stamp, \
            patch.object(cli.GDriveConfig, 'from_env') as drive, \
            patch.object(cli, '_run_ingest_job') as ingest:
        stamp.now.return_value = NOW + timedelta(minutes=1)
        assert cli.dispatch('run-evening', None, None, False) == 1
        drive.assert_not_called()
        ingest.assert_not_called()
    reserve_daily('run-morning', NOW)
    reserve_daily('run-evening', NOW + timedelta(days=1))


def test_live_guard_requires_persistent_file_and_first_attempt(tmp_path, monkeypatch):
    from test_cloud_ledger import MemoryGCS, URI
    from titan.pipeline import cloud_ledger
    path = tmp_path/'stages.db'
    env = dict(CLOUD_RUN_JOB='titan-run-evening', CLOUD_RUN_EXECUTION='titan-run-evening-one',
               CLOUD_RUN_TASK_INDEX='0', CLOUD_RUN_TASK_ATTEMPT='0')
    with pytest.raises(ValueError):
        reserve_daily('run-evening', NOW, environ=env)
    env['TITAN_P0_DURABLE_STAGE_LEDGER'] = str(path)
    with pytest.raises(ValueError):
        reserve_daily('run-evening', NOW, environ=env)
    path.touch()
    # Even an existing local file is unsuitable for a Cloud Run reservation.
    with pytest.raises(ValueError):
        reserve_daily('run-evening', NOW, environ=env)
    env['TITAN_P0_DURABLE_STAGE_LEDGER'] = URI
    store = MemoryGCS()
    monkeypatch.setattr(cloud_ledger, 'GCS', lambda path: store)
    with pytest.raises(ValueError):
        reserve_daily('run-evening', NOW, environ=dict(env, CLOUD_RUN_TASK_ATTEMPT='1'))
    assert not store.objects
    reserve_daily('run-evening', NOW, environ=env)
    # Neither a second execution that day nor a rollover of the first execution is new work.
    with pytest.raises(ValueError, match="duplicate daily reservation"):
        reserve_daily('run-evening', NOW, environ=dict(env, CLOUD_RUN_EXECUTION='titan-run-evening-two'))
    with pytest.raises(ValueError, match="generation conflict"):
        reserve_daily('run-evening', NOW+timedelta(days=1), environ=env)


def test_exact_index_reuse_is_read_only_and_never_recreates_lost_members(case, tmp_path):
    store, body, now = case
    def execute():
        return preliminary.checkpointed_commit(store, body, clock=lambda: now,
                                               ledger_path=tmp_path/'stages.db', with_index=True)
    ref = execute()
    assert len(store.files) == 3
    original = store.files.copy()
    with patch.object(store, 'create_bytes', side_effect=AssertionError), \
            patch.object(store, 'ensure_folder', side_effect=AssertionError):
        assert execute() == ref
        for key in original:
            store.files[key] += b' '
            with pytest.raises(ValueError):
                execute()
            del store.files[key]
            with pytest.raises(ValueError):
                execute()
            store.files[key] = original[key]
    assert store.files == original


def test_interrupted_index_never_earns_a_delivery_checkpoint(case, tmp_path):
    store, body, now = case
    create = store.create_bytes
    def fail_index(parent, *args, **kwargs):
        if parent == 'preliminary_index':
            raise PermissionError
        return create(parent, *args, **kwargs)

    def execute():
        return preliminary.checkpointed_commit(store, body, clock=lambda: now,
                                               ledger_path=tmp_path/'stages.db', with_index=True)
    with patch.object(store, 'create_bytes', side_effect=fail_index), pytest.raises(PermissionError):
        execute()
    assert len(store.files) == 2
    with patch.object(store, 'create_bytes', side_effect=AssertionError), pytest.raises(ValueError, match='DENIED'):
        execute()
