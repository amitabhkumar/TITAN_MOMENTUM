"""Synthetic private delivery. The producer, not the test, creates the selection."""
from datetime import datetime, timedelta
import json
import subprocess
import sys
from unittest.mock import patch

import pytest

from test_preliminary import case
from titan.pipeline import preliminary as p, review_delivery as rd
from titan.pipeline.connector_pickup import read_export
from titan.pipeline.review_contract import parse
from tools.build_review_reader import build


class Drive:
    def __init__(self, stamp):
        self.stamp = stamp
        self.files = {}
        self.records = {}

    def ensure_folder(self, name):
        return name

    def create_bytes(self, parent, name, data, *, mimetype='application/json'):
        assert (parent, name) not in self.records
        ident = 'obj' + str(len(self.records))
        self.records[parent, name] = dict(id=ident, name=name, parents=[parent],
            modifiedTime=self.stamp.isoformat(), version='1', sha256Checksum=p.sha(data))
        self.files[ident] = data
        return ident, ''

    def find_file(self, parent, name, *, require_unique):
        assert require_unique
        return self.records.get((parent, name))

    def download_bytes(self, key):
        if key not in self.files:
            raise FileNotFoundError
        return self.files[key]


@pytest.fixture
def published(case):
    _, body, now = case
    drive = Drive(now)
    slot = body['slot']
    slot.update(target='2026-03-03', cutoff=slot['session'] + 'T22:00:00+05:30')
    stem = 'TITAN_V3.0_{session}_{mode}_{run}'.format(**slot)
    raw = p.encode(dict(run_id=slot['run'], mode=slot['mode'], calendar_gate=dict(session_date=slot['session']),
                        freeze_record=dict(artifact_basename=stem)))
    slot['parent'] = p.sha(raw)
    ident, _ = drive.create_bytes('frozen', stem + '.json', raw)
    seal = dict(artifact_basename=stem, json_state='Verified', durably_frozen=True,
                json_file_id=ident, json_sha256=p.sha(raw), verified_at_ist=now.isoformat())
    drive.create_bytes('frozen', stem + '.freeze_receipt.json', p.encode(seal))
    revocations, _ = drive.create_bytes('control', rd.WITHDRAWALS, p.encode(dict(
        schema='TITAN_REVIEW_WITHDRAWALS_1', withdrawn=[])))
    drive.create_bytes('processed', rd.ORDINARY,
                       p.encode(dict(run=dict(session_date='2026-02-27', mode='MORNING_SCAN'))))
    ref = p.checkpointed_commit(drive, body, clock=lambda: now, with_index=True)
    selection = rd.publish_selection(drive, 'control', ref, clock=lambda: now)
    folders = dict(control='control', frozen='frozen', processed='processed',
                   evidence='preliminary_reviews', index='preliminary_index')
    args = dict(folders=folders, withdrawals_id=revocations, mode=slot['mode'],
                target=slot['target'], as_of=datetime.fromisoformat(slot['cutoff']))
    return drive, args, ref, selection


def test_automatic_selection_readback_and_three_claims(published):
    drive, args, ref, selection = published
    with patch.object(drive, 'create_bytes', side_effect=AssertionError):
        assert rd.publish_selection(drive, 'control', ref, clock=lambda: drive.stamp) == selection
        row = rd.read_delivery(drive, **args)
    assert row['status'] == 'PRELIMINARY' and row['ordinary_receipt'] == 'STALE_REJECTED'
    assert row['selection_id'] == selection and row['slot'] == ref['slot']
    assert row['claims'] == dict(research_completeness='PRELIMINARY',
                                 original_forecast_record='Unverified', pdf_delivery='Pending')
    assert row['packet_sha256'] == p.sha(drive.files[row['packet_id']])
    assert row['missing_positions'] == [2] and not row['unaccounted_observed']
    assert row['metrics']['rvol20']['provisional_count'] == 17


@pytest.mark.parametrize('missing', ['selection', 'withdrawals', 'receipt', 'packet', 'frozen', 'freeze_receipt'])
def test_no_previous_slot_on_missing_member(published, missing):
    drive, args, ref, selection = published
    trust = parse(drive.files[selection])
    key = dict(selection=selection, withdrawals=args['withdrawals_id'], receipt=ref['receipt_id'],
               packet=parse(drive.files[ref['receipt_id']])['data_id'],
               frozen=trust['freeze']['source_id'], freeze_receipt=trust['freeze']['receipt_id'])[missing]
    del drive.files[key]
    row = rd.read_delivery(drive, **args)
    assert row['status'] == 'MISSING_OR_UNCONFIRMED' and 'packet_id' not in row


@pytest.mark.parametrize('change', ['scope', 'control', 'late', 'wrong_file', 'target', 'withdrawn', 'mutation'])
def test_reject_untrusted_delivery(published, change):
    drive, args, ref, selection = published
    meta = next(v for v in drive.records.values() if v['id'] == selection)
    if change == 'scope':
        args['folders']['index'] = 'different-private-folder'
    if change == 'control':
        args['folders']['processed'] = args['folders']['control']
    if change == 'late':
        meta['modifiedTime'] = (args['as_of']+timedelta(seconds=1)).isoformat()
    if change == 'wrong_file':
        args['withdrawals_id'] = selection
    if change == 'target':
        args['target'] = '2026-03-04'
    if change == 'withdrawn':
        revoked = p.encode(dict(schema='TITAN_REVIEW_WITHDRAWALS_1', withdrawn=[ref['receipt_sha256']]))
        drive.files[args['withdrawals_id']] = revoked
        drive.records['control', rd.WITHDRAWALS]['sha256Checksum'] = p.sha(revoked)
    if change == 'mutation':
        download = drive.download_bytes
        def changed(key):
            if key == ref['receipt_id']:
                meta['version'] = '2'
            return download(key)
        drive.download_bytes = changed
    row = rd.read_delivery(drive, **args)
    assert row['status'] == 'REJECTED' and 'metrics' not in row
    assert row['claims']['research_completeness'] == 'UNASSESSED'


def export(root, drive, args):
    (root / 'objects').mkdir()
    records = []
    for (folder, name), metadata in drive.records.items():
        records.append(dict(folder=folder, name=name, complete=True, matches=[metadata]))
        (root / 'objects' / metadata['id']).write_bytes(drive.files[metadata['id']])
    for phase in ('before', 'after'):
        (root / (phase + '.json')).write_bytes(p.encode(records))
    cfg = p.encode(dict(folders=args['folders'], withdrawals_id=args['withdrawals_id']))
    return dict(bindings=cfg, bindings_sha256=p.sha(cfg), mode=args['mode'],
                target=args['target'], as_of=args['as_of'])


def test_connector_reader_without_installed_packages(published, tmp_path):
    drive, args, ref, selection = published
    opts = export(tmp_path, drive, args)
    app = tmp_path / 'reader.pyz'
    build(app)
    script = """
import sys,json,datetime
sys.path.insert(0,sys.argv[1])
from titan.pipeline.connector_pickup import read_export
r=read_export(sys.argv[2],bindings=sys.argv[3].encode(),bindings_sha256=sys.argv[4],mode=sys.argv[5],
              target=sys.argv[6],as_of=datetime.datetime.fromisoformat(sys.argv[7]))
assert not set(sys.modules).intersection({'requests','pandas','google.auth','titan.cli'})
print(json.dumps(r))
"""
    row = json.loads(subprocess.check_output([sys.executable, '-I', '-S', '-B', '-c', script,
        str(app), str(tmp_path), opts['bindings'].decode(), opts['bindings_sha256'], opts['mode'],
        opts['target'], opts['as_of'].isoformat()], text=True))
    assert row['status'] == 'PRELIMINARY' and row['selection_id'] == selection


@pytest.mark.parametrize('change', ['duplicate', 'missing_lookup', 'partial', 'other_folder', 'changed', 'bindings'])
def test_connector_requires_authenticated_complete_snapshot(published, tmp_path, change):
    drive, args, _, _ = published
    opts = export(tmp_path, drive, args)
    path = tmp_path / 'after.json'
    rows = parse(path.read_bytes())
    if change == 'bindings':
        opts['bindings_sha256'] = 'f'*64
    if change == 'partial':
        rows[0]['complete'] = False
    if change == 'duplicate':
        rows[0]['matches'] *= 2
    if change == 'missing_lookup':
        rows[:] = [r for r in rows if r['name'] != rd.ORDINARY]
    if change == 'other_folder':
        rows[0]['matches'][0]['parents'] = ['wrong-folder']
    if change == 'changed':
        rows[0]['matches'][0]['version'] = '2'
    path.write_bytes(p.encode(rows))
    assert read_export(tmp_path, **opts)['status'] == 'REJECTED'


@pytest.mark.parametrize('state', ['verified', 'withdrawn', 'late', 'missing'])
def test_prior_answer_receipt_must_precede_current_capture(state):
    from test_observation_register import stamp
    key = 'ANSWERS-2026-03-02.json'
    now = stamp(21 if state == 'late' else 19)
    drive = Drive(datetime.fromisoformat(now))
    record = dict(receipt_time=stamp(19), bundle_sha256='c'*64)
    raw = p.encode(record)
    hashes = [p.sha(raw)] if state == 'withdrawn' else []
    wid, _ = drive.create_bytes('control', rd.WITHDRAWALS, p.encode(dict(
        schema='TITAN_REVIEW_WITHDRAWALS_1', withdrawn=hashes)))
    current = dict(session='2026-03-02', observed=stamp(20))
    if state != 'missing':
        drive.create_bytes('control', key, raw)
    if state in ('withdrawn', 'late'):
        with pytest.raises(ValueError):
            rd.prior_answers(drive, 'control', current, wid)
    else:
        expected = (record, p.sha(raw)) if state == 'verified' else (None, None)
        assert rd.prior_answers(drive, 'control', current, wid) == expected
