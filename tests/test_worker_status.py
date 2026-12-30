"""Exercise the real empty post-market worker and the task reader with synthetic data."""
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

import test_postmarket_observed as sample
from test_preliminary import case
from titan.ingest import postmarket_filings as pm
from titan.pipeline import preliminary as pr
from titan.pipeline.observation_register import register
from titan.pipeline.publication_sync import preliminary_capture
from titan.pipeline.scheduled_reader import read_snapshot


@pytest.fixture
def pickup(tmp_path, case):
    # The test capture includes one link that prior work already handled.
    capture = sample.ObservedCapture()
    capture.setUp()
    try:
        capture.summary['staging_dir'] = str(capture.directory)
        capture.summary['steps'][pm.ROOT]['staging_dir'] = str(capture.folder.parent)
        capture.write()
        rows, binding = capture.observed()
        store = Mock(files={}, shared_sources={}, recovered=SimpleNamespace(by_key={}))
        store.previous.return_value = ([], None)
        completed = sample.NOW + timedelta(seconds=20)
        retained = {pm.archive.request_key(r) for r in rows if r['url']}
        with patch.object(pm, 'datetime', wraps=datetime) as clock, \
                patch('titan.storage.gdrive.GDriveConfig.from_env'), \
                patch('titan.storage.gdrive.build_drive_service'), \
                patch('titan.storage.gdrive.GoogleDriveClient'), \
                patch.object(pm.archive, 'Archive', return_value=store), \
                patch.object(pm.archive, 'read_isolated_sources', return_value={}), \
                patch.object(pm.archive, 'retained_batch_keys', return_value=retained), \
                patch.object(pm.archive, 'stamp', return_value=completed.isoformat()), \
                patch('titan.ingest.filing_browser.Browser') as browser:
            clock.now.return_value = completed
            assert pm.run(capture.folder, sample.DAY, sample.START, 90, recovery=binding)
            browser.assert_not_called()
        store.put.assert_called_once()
        file_name, raw = store.put.call_args.args
        worker = tmp_path / file_name
        worker.write_bytes(raw)
        drive, body, _ = case
        stamp, cutoff = sample.NOW.isoformat(), sample.DAY+'T16:30:00+05:30'
        slot = body['slot']
        slot.update(mode='POST_MARKET_REVIEW', session=sample.DAY, target=sample.DAY,
                    observed=stamp, cutoff=cutoff)
        doc = dict(handoff=dict(queue_sha256=pr.digest([]), target=sample.DAY, observed=stamp),
                   postmarket_bse_observations=dict(summary_sha256=binding['summary'],
                                                    session=sample.DAY, cutoff_ist=stamp),
                   generated_at_ist=stamp, triage_summary=dict(pending_items=[]),
                   incoming_evidence=dict(bse_announcements=dict(acquisition=dict(status='UNAVAILABLE'),
                                                                 rows=[], total_unique=0)),
                   run_metadata=dict(mode=slot['mode'], session_date=sample.DAY, run_id=slot['run'],
                                     source_coverage=dict(observed_at=stamp, through_cutoff_verified=False,
                                                          scheduled_cutoff=cutoff),
                                     cutoff_time_ist=cutoff, completion_time_ist=stamp))
        body.update(metrics={}, snapshot=doc['postmarket_bse_observations'],
                    observations=register(doc, current=preliminary_capture(doc, capture.root)))
        ref = pr.commit(drive, body, clock=lambda: sample.NOW)
        name = 'PIN-{session}-{mode}-{run}.json'.format(**slot)
        (tmp_path/name).write_bytes(pr.encode(ref))
        for path, data in drive.files.items():
            (tmp_path/Path(path).name).write_bytes(data)
        trust = dict(schema='TITAN_REVIEW_SELECTION_1', slot=slot, index_sha256=pr.digest(ref), withdrawn=[],
                     worker=dict(slot=dict(slot), started=sample.START.isoformat(), sha256=pr.sha(raw),
                                 binding=binding))

        def read():
            result = read_snapshot(tmp_path, control=pr.encode(trust), control_sha256=pr.digest(trust),
                                   mode=slot['mode'], target=sample.DAY, as_of=datetime.fromisoformat(cutoff))
            assert result['status'] == 'PRELIMINARY' and not result['complete']
            assert not result['forecast_credit'] and not result['pdf_delivery_verified']
            return result['worker']

        yield read, trust, worker
    finally:
        capture.doCleanups()


def test_completed_empty_plan_and_absent_worker_are_distinct(pickup):
    read, trust, worker = pickup
    verified = read()
    assert verified['status'] == 'VERIFIED_ZERO_WORK' and verified['eligible'] == 0
    assert verified['receipt_sha256'] == trust['worker']['sha256']
    worker.unlink()
    assert read() == dict(status='MISSING_WORKER_RECEIPT')
    trust.pop('worker')
    assert read() == dict(status='MISSING_WORKER_RECEIPT')


def test_worker_hash_slot_and_withdrawal(pickup):
    read, trust, worker = pickup
    ref = trust['worker']
    with patch.dict(ref['slot'], run='different'):
        assert read()['status'] == 'UNVERIFIED'
    with patch.dict(trust, withdrawn=[ref['sha256']]):
        assert read()['status'] == 'UNVERIFIED'
    worker.write_bytes(worker.read_bytes()+b' ')
    assert read()['status'] == 'UNVERIFIED'


def test_rebound_zero_receipt_requires_matching_source_time_and_empty_plan(pickup):
    read, trust, worker = pickup
    record = pr.parse(worker.read_bytes())
    for changes in (dict(eligible=1), dict(stored_candidates=1), dict(saved=False), dict(requests=2),
                    dict(publishable=True), dict(zero_eligible_links=False), dict(skipped={}),
                    dict(completed=sample.DAY+'T16:31:00+05:30'), dict(binding=dict(record['binding'], manifest='d'*64)),
                    dict(binding=dict(record['binding'], summary='e'*64))):
        trace = dict(record, **changes)
        worker.write_bytes(pr.encode(trace))
        trust['worker'].update(binding=trace['binding'], sha256=pr.digest(trace))
        assert read()['status'] == 'UNVERIFIED'
