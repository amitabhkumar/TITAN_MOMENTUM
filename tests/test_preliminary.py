"""Exercise the opt-in outer gate. Storage, timestamps and all observations are synthetic."""
from datetime import datetime, timedelta
from unittest.mock import Mock, patch
from types import SimpleNamespace

import pytest

from test_observation_register import example
from titan.pipeline import preliminary as pr, reviewer_input as reader, filing_publication as fp
from titan.pipeline.review_contract import digest, parse
from titan.pipeline.observation_register import register


class PrivateDrive:
    def __init__(self):
        self.files = {}

    def ensure_folder(self, name):
        return name

    def find_file(self, parent, name, *, require_unique):
        key = parent + '/' + name
        if key in self.files:
            return dict(name=name, id=key, sha256Checksum=pr.sha(self.files[key]), version=1)

    def create_bytes(self, parent, name, body, *, mimetype):
        key = parent+'/'+name
        assert key not in self.files
        self.files[key] = body
        return key, ''

    def download_bytes(self, key):
        if key not in self.files:
            raise FileNotFoundError
        return self.files[key]


@pytest.fixture
def case():
    doc, cap = example()
    stamp = datetime.fromisoformat(cap['observed']) + timedelta(minutes=2)
    slot = dict(session=cap['session'], mode=cap['mode'], run=cap['run_id'], target=cap['target'],
                cutoff=cap['cutoff'], observed=cap['observed'], parent='a'*64, revision='b'*64)
    body = dict(status='PRELIMINARY', schema=pr.VERSION, slot=slot, original='WITHHELD',
                archive_sha256='a'*64, failure_stage='UPSTREAM', gaps=['Partial BSE'],
                observations=register(doc,current=cap),
                routes=[dict(route_id=i,status='Partial') for i in range(1,10)],
                warnings=[], queue=dict(active=[], recorded_active_count=0, recorded_active_sha256=digest([]),
                retained_only=[], retained_sha256=digest([]), no_work_claim_allowed=False,continuity='NO_CREDIT'),
                snapshot=None,signals=[],price_session=cap['session'],
                metrics={k:dict(availability='N/A', verified_count=0, provisional_count=17,
                                reason='Missing adjustment verification') for k in ('ma50','rvol20')}, **pr.FLAGS)
    return PrivateDrive(), body, stamp


def read(store, ref, expected, stamp, **kw):
    return reader.read_private_slot(store,'preliminary_reviews',reference=ref,expected=expected,as_of=stamp,**kw)


def test_distinct_evidence_then_missing_receipt(case):
    store, body, now = case
    ref = pr.commit(store,body,clock=lambda:now)
    assert list(store.files)[-1] == ref['receipt_id']
    result = read(store,ref,body['slot'],now)
    assert result['status']=='PRELIMINARY' and result['evidence']==body
    assert not any(result[k] for k in ('issuance_verified','forecast_credit','watermark_advance','complete'))
    summary = reader.research_summary(result)
    assert summary['observed_ids']==1 and summary['missing_positions']==[2]
    del store.files[ref['receipt_id']]
    assert read(store,ref,body['slot'],now)['status']=='MISSING_OR_UNCONFIRMED'


def test_never_read_from_held_or_missing_ref(case):
    _, body, now = case
    fetch = Mock(side_effect=AssertionError)
    for ref in (None,dict(state='WITHHELD')):
        r=reader.read_preliminary(fetch,reference=ref,expected=body['slot'],as_of=now)
        assert r['status']=='MISSING_OR_UNCONFIRMED' and r['evidence'] is None
    fetch.assert_not_called()


def test_exit_zero_cannot_override_corrupt_payload(case):
    store, body, now = case
    ref=pr.commit(store,body,clock=lambda:now)
    key=next(iter(store.files))
    store.files[key]+=b' '
    assert read(store,ref,body['slot'],now)['status']=='REJECTED'


def test_replacing_both_members_does_not_replace_pin(case):
    store, body, now = case
    ref=pr.commit(store,body,clock=lambda:now)
    receipt=parse(store.files[ref['receipt_id']])
    body['metrics']['ma50']['provisional_count']=999
    raw=pr.encode(body)
    store.files[receipt['data_id']]=raw
    store.files[ref['receipt_id']]=pr.encode(dict(receipt,data_sha256=pr.sha(raw),data_bytes=len(raw)))
    assert read(store,ref,body['slot'],now)['status']=='REJECTED'


def test_presence_without_separate_reference_never_consumed(case):
    store, body, now = case
    pr.commit(store,body,clock=lambda:now)
    assert read(store,None,body['slot'],now)['evidence'] is None


def test_withdrawal_and_stale_slot(case):
    store, body, now=case
    ref=pr.commit(store,body,clock=lambda:now)
    assert read(store,ref,body['slot'],now,withdrawn=[ref['receipt_sha256']])['status']=='REJECTED'
    assert read(store,ref,dict(body['slot'],run='other'),now)['status']=='REJECTED'
    assert read(store,ref,body['slot'],now+timedelta(days=1))['status']=='REJECTED'


def test_bad_readback_never_writes_receipt(case):
    store, body, now=case
    store.download_bytes=lambda _: b'unrelated'
    with pytest.raises(ValueError):
        pr.commit(store,body,clock=lambda:now)
    assert len(store.files)==1 and not next(iter(store.files)).endswith('.receipt.json')


def test_receipt_readback_after_cutoff_never_returns_a_pin(case):
    store, body, now=case
    late=iter([now,now,datetime.fromisoformat(body['slot']['cutoff'])+timedelta(seconds=1)])
    with pytest.raises(ValueError):
        pr.commit(store,body,clock=lambda:next(late))
    assert read(store,None,body['slot'],now)['evidence'] is None


def test_changed_coverage_or_omitted_id_is_blocked(case):
    store, body, now=case
    for bad in (dict(body,complete=True), dict(body,observations=dict(body['observations'],rows=[])),
                dict(body,forecast_credit=True), dict(body,metrics={})):
        with pytest.raises((ValueError,KeyError)):
            pr.commit(store,bad,clock=lambda:now)
    assert not store.files


def test_identical_stage_reuses_only_verified_readback(case,tmp_path):
    store, body, now=case
    def execute():
        return pr.checkpointed_commit(store,body,clock=lambda:now,ledger_path=tmp_path/'local.db')
    ref=execute()
    assert execute()==ref and len(store.files)==2
    store.files[ref['receipt_id']]=b'{}'
    with pytest.raises(ValueError):
        execute()


def test_observation_task_independent_of_publication_validation(tmp_path,monkeypatch):
    monkeypatch.setenv('TITAN_P0_PRIVATE_REVIEW','1')
    with patch('titan.ingest.postmarket_filings.scheduled_observations',return_value='HELD') as child, \
            patch.object(fp,'_stage',side_effect=ValueError('staging integrity')):
        now=datetime.fromisoformat('2026-03-02T16:02:00+05:30')
        with pytest.raises(ValueError,match='staging integrity'):
            fp.release(SimpleNamespace(), 'run-postmarket', tmp_path, '2026-03-02', now, True, False, True)
        child.assert_called_once()


def test_production_default_retains_old_hold(monkeypatch):
    monkeypatch.delenv('TITAN_P0_PRIVATE_REVIEW',raising=False)
    assert not pr.enabled()
    with patch('titan.pipeline.publication_sync.publish_preliminary') as submit:
        fp._offer(Mock(),Mock(),'run-evening',Mock(),'day',Mock(),True,'hold','UPSTREAM')
        submit.assert_not_called()


def test_index_requires_independent_current_pin(case):
    store, body, now = case
    ref = pr.commit(store, body, clock=lambda: now)
    name = 'PIN-{session}-{mode}-{run}.json'.format(**body['slot'])
    key = pr.put_once(store, 'preliminary_index', name, pr.encode(ref))
    pin = pr.sha(store.files[key])

    def query(provided):
        return reader.read_indexed_slot(store, 'preliminary_index', 'preliminary_reviews',
                                        index_sha256=provided, expected=body['slot'], as_of=now)['status']

    assert query(None) == 'MISSING_OR_UNCONFIRMED'
    assert query(pin) == 'PRELIMINARY'
    store.files[key] += b' '
    assert query(pin) == 'REJECTED'


def test_partial_worker_does_not_delay_offer(tmp_path, monkeypatch):
    from threading import Event
    monkeypatch.setenv('TITAN_P0_PRIVATE_REVIEW', '1')
    offered, times = Event(), []

    def child(*args):
        times.append(offered.wait(3))

    with patch('titan.ingest.postmarket_filings.scheduled_observations', child), \
            patch.object(fp, '_stage', return_value=None), \
            patch('titan.pipeline.withheld_review.preserve', return_value='b'*64), \
            patch.object(fp, '_offer', side_effect=lambda *args: offered.set()):
        now = datetime.fromisoformat('2026-03-02T16:02:00+05:30')
        fp.release(SimpleNamespace(), 'run-postmarket', tmp_path, '2026-03-02', now, True, False, True)
        assert times == [True]
