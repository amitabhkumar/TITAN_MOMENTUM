"""Simulate the handoff to a task with no third-party packages installed."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys

import pytest

from test_preliminary import case
from titan.pipeline import preliminary as pr
from titan.pipeline.scheduled_reader import read_snapshot
from tools.build_review_reader import build


@pytest.fixture
def selection(case, tmp_path):
    store, body, now = case
    slot = body['slot']
    slot.update(target='2026-03-03', cutoff=slot['session']+'T22:00:00+05:30')
    ref = pr.commit(store, body, clock=lambda: now)
    pin = pr.encode(ref)
    stem = '{session}-{mode}-{run}'.format(**slot)
    (tmp_path/f'PIN-{stem}.json').write_bytes(pin)
    for name, data in store.files.items():
        (tmp_path/Path(name).name).write_bytes(data)
    old = dict(run=dict(session_date='2026-02-27', mode='POST_MARKET_REVIEW'))
    (tmp_path/'sop_v3_publication_receipt.json').write_bytes(pr.encode(old))
    trust = dict(schema='TITAN_REVIEW_SELECTION_1', slot=slot, index_sha256=pr.sha(pin), withdrawn=[])
    control = pr.encode(trust)
    kw = dict(control=control, control_sha256=pr.sha(control), mode=slot['mode'],
              target=slot['target'], as_of=datetime.fromisoformat(slot['cutoff']))
    return tmp_path, kw, ref


def test_fresh_preliminary_wins_over_old_ordinary_receipt(selection):
    root, kw, _ = selection
    result = read_snapshot(root, **kw)
    assert result['status'] == 'PRELIMINARY' and result['ordinary_receipt'] == 'STALE_REJECTED'
    assert result['observed_ids'] == 1 and result['missing_positions'] == [2]
    assert result['metrics']['ma50']['verified_count'] == 0
    assert result['metrics']['ma50']['provisional_count'] == 17 and result['metrics']['ma50']['reason']
    assert result['metrics']['ma50']['availability'] == 'N/A'
    assert not result['provisional_values_usable_as_verified'] and not result['coverage_complete']


def test_no_substitution_when_current_missing_or_replaced(selection):
    root, kw, ref = selection
    receipt = root/Path(ref['receipt_id']).name
    receipt.write_bytes((root/'sop_v3_publication_receipt.json').read_bytes())
    assert read_snapshot(root, **kw)['status'] == 'REJECTED'
    receipt.unlink()
    row = read_snapshot(root, **kw)
    assert row['status'] == 'MISSING_OR_UNCONFIRMED' and 'metrics' not in row
    assert row['ordinary_receipt'] == 'STALE_REJECTED'


def test_no_lookup_based_on_untrusted_selection(selection):
    root, kw, ref = selection
    for change in (dict(mode='MORNING_SCAN'), dict(target='2026-03-04'),
                   dict(control_sha256='f'*64), dict(control=kw['control']+b' ')):
        result = read_snapshot(root, **dict(kw, **change))
        assert result['status'] == 'REJECTED' and 'metrics' not in result
    assert read_snapshot(root, **dict(kw, control=None))['status'] == 'MISSING_OR_UNCONFIRMED'
    trust = json.loads(kw['control'])
    for key in (trust['index_sha256'], ref['receipt_sha256'], ref['slot']['parent'], ref['slot']['revision']):
        raw = pr.encode(dict(trust, withdrawn=[key]))
        assert read_snapshot(root, **dict(kw, control=raw, control_sha256=pr.sha(raw)))['status'] == 'REJECTED'


def test_never_downgrade_current_ordinary_publication(selection):
    root, kw, ref = selection
    s = ref['slot']
    row = dict(run=dict(session_date=s['session'], mode=s['mode'], run_id=s['run']),
               revision_sha256=s['revision'], frozen_sha256=s['parent'])
    (root/'sop_v3_publication_receipt.json').write_bytes(pr.encode(row))
    assert read_snapshot(root, **kw)['status'] == 'STANDARD_REVIEW_REQUIRED'
    (root/'sop_v3_publication_receipt.json').write_bytes(pr.encode(dict(row, revision_sha256='c'*64)))
    assert read_snapshot(root, **kw)['status'] == 'REJECTED'


def test_clean_python_reader(selection):
    root, kw, ref = selection
    app = root/'reader.pyz'
    build(app)
    (root/'control.json').write_bytes(kw['control'])
    script = """
import sys, datetime, json, pathlib
sys.path.insert(0, sys.argv[1])
from titan.pipeline.scheduled_reader import read_snapshot
folder=pathlib.Path(sys.argv[2])
row=read_snapshot(folder, control=(folder/'control.json').read_bytes(), control_sha256=sys.argv[3],
                  mode=sys.argv[4], target=sys.argv[5], as_of=datetime.datetime.fromisoformat(sys.argv[6]))
assert not set(sys.modules).intersection({'requests','pydantic','pandas','titan.cli'})
print(json.dumps(row))
"""
    result = subprocess.check_output([sys.executable, '-I', '-S', '-B', '-c', script,
                                      str(app), str(root), kw['control_sha256'], kw['mode'],
                                      kw['target'], kw['as_of'].isoformat()], text=True)
    assert json.loads(result)['status'] == 'PRELIMINARY'


def test_ordinary_receipt_appears_during_read(selection, monkeypatch):
    root, kw, _ = selection
    ordinary = root/'sop_v3_publication_receipt.json'
    original = ordinary.read_bytes()
    ordinary.unlink()
    load = Path.read_bytes

    def changed(path):
        if path.name.startswith('RESEARCH-') and not ordinary.exists():
            ordinary.write_bytes(original)
        return load(path)

    monkeypatch.setattr(Path, 'read_bytes', changed)
    assert read_snapshot(root, **kw)['status'] == 'REJECTED'
