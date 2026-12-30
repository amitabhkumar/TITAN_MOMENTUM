"""Synthetic substitutions at the scheduled reader boundary, with valid file hashes."""
from datetime import datetime
from pathlib import Path

import pytest

from test_preliminary import case
from test_scheduled_reader import selection
from titan.pipeline.preliminary import encode, sha
from titan.pipeline.review_contract import parse
from titan.pipeline.scheduled_reader import read_snapshot


def _install(root, kw, slot, ref, receipt, body):
    """Rebind every content hash while keeping the independently selected slot."""
    stem = '{session}-{mode}-{run}'.format(**slot)
    proof = encode(dict(receipt, data_bytes=len(body), data_sha256=sha(body)))
    index = encode(dict(ref, slot=slot, receipt_sha256=sha(proof)))
    control = encode(dict(parse(kw['control']), slot=slot, index_sha256=sha(index)))
    (root / f'RESEARCH-{stem}.json').write_bytes(body)
    (root / f'RESEARCH-{stem}.receipt.json').write_bytes(proof)
    (root / f'PIN-{stem}.json').write_bytes(index)
    return dict(kw, control=control, control_sha256=sha(control), mode=slot['mode'],
                target=slot['target'], as_of=datetime.fromisoformat(slot['cutoff']))


def _reject(root, kw):
    result = read_snapshot(root, **kw)
    assert result['status'] == 'REJECTED'
    assert 'metrics' not in result and 'slot' not in result
    assert not any(result[k] for k in ('complete', 'forecast_credit', 'pdf_delivery_verified'))


@pytest.mark.parametrize(('field', 'foreign'), [
    ('mode', 'MORNING_SCAN'),
    ('target', '2026-03-04'),
    ('session', '2026-03-01'),
    ('revision', 'c' * 64),
    ('run', 'another-run'),
])
def test_receipt_only_wrong_field_with_consistent_hashes(selection, field, foreign):
    root, kw, ref = selection
    slot = ref['slot']
    receipt = parse((root / Path(ref['receipt_id']).name).read_bytes())
    data = (root / Path(receipt['data_id']).name).read_bytes()
    assert read_snapshot(root, **kw)['status'] == 'PRELIMINARY'
    assert slot[field] != foreign
    # Only the internal receipt identity changes. Packet and selection stay current.
    receipt['slot'][field] = foreign
    pinned = _install(root, kw, slot, ref, receipt, data)
    assert parse(pinned['control'])['slot'] == slot
    _reject(root, pinned)


def test_evening_receipt_in_next_morning_slot_with_same_target(selection):
    root, kw, ref = selection
    evening = parse((root / Path(ref['receipt_id']).name).read_bytes())
    data = (root / Path(evening['data_id']).name).read_bytes()
    assert read_snapshot(root, **kw)['status'] == 'PRELIMINARY'
    day = ref['slot']['target']
    morning = dict(ref['slot'], session=day, mode='MORNING_SCAN', run='morning',
                   observed=day+'T07:25:00+05:30', cutoff=day+'T08:30:00+05:30',
                   revision='d'*64, parent='e'*64)
    stamp = day+'T07:30:00+05:30'
    current = dict(ref, slot=morning, committed_at=stamp, receipt_id='morning-receipt')
    proof = dict(evening, slot=morning, checked_at=stamp, data_id='morning-packet')
    packet = encode(dict(parse(data), slot=morning))
    selected = _install(root, kw, morning, current, proof, packet)
    assert read_snapshot(root, **selected)['status'] == 'PRELIMINARY'
    # A valid evening receipt covers the same target, but cannot authorize morning.
    _reject(root, _install(root, selected, morning, current, evening, data))


def test_ordinary_conflicting_run_blocks_preliminary_fallback(selection):
    root, kw, ref = selection
    slot = ref['slot']
    normal = dict(run=dict(session_date=slot['session'], mode=slot['mode'], run_id='other-run'),
                  revision_sha256=slot['revision'], frozen_sha256=slot['parent'])
    (root / 'sop_v3_publication_receipt.json').write_bytes(encode(normal))
    _reject(root, kw)


@pytest.mark.parametrize('foreign', ['9'*64, None])
def test_receipt_from_different_or_unidentified_producer(selection, foreign):
    root, kw, ref = selection
    receipt = parse((root / Path(ref['receipt_id']).name).read_bytes())
    data = (root / Path(receipt['data_id']).name).read_bytes()
    assert receipt.pop('producer_source_sha256') != foreign
    if foreign is not None:
        receipt['producer_source_sha256'] = foreign
    # Identical slot, run, document revision and data. Only source identity differs.
    _reject(root, _install(root, kw, ref['slot'], ref, receipt, data))
