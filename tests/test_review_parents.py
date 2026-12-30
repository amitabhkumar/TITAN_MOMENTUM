"""Independent pins for earlier observations. No external storage."""
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from test_observation_register import example, stamp
from titan.pipeline.observation_register import register
from titan.pipeline.preliminary import encode, sha
from titan.pipeline.review_contract import digest
from titan.pipeline.review_parents import binding, resolve


@pytest.fixture
def setup(tmp_path):
    doc, current = example()
    _, earlier = example(16)
    earlier.update(mode='POST_MARKET_REVIEW', peak=3)
    earlier['rows'].append(dict(earlier['rows'][0], news_id='previous'))
    answer = dict(question='Earlier terms?', keep_open='Check updates', original_closed=False,
                  event_id='e', reviewed_ist=stamp(17), member_sha256='c'*64, reference='assessment/1')
    link = dict(answer=answer, prior_ref='one', status='Scoped answer', original_question_closed=False)
    prior = dict(as_of=stamp(18), receipt_time=stamp(19), bundle_sha256='f'*64, observations={'one': link})
    objects = {'capture': encode(earlier), 'answers': encode(prior)}
    sync = SimpleNamespace(client=SimpleNamespace(download_bytes=Mock(side_effect=objects.__getitem__)))
    meta = dict(schema='TITAN_P0_PARENTS_1', current=binding(current, digest(doc)),
                earlier={'id': 'capture', 'sha256': sha(objects['capture'])},
                prior={'id': 'answers', 'sha256': sha(objects['answers'])})
    path = tmp_path / 'sources.json'

    def pin():
        path.write_bytes(encode(meta))
        return dict(TITAN_P0_PARENT_INDEX=str(path), TITAN_P0_PARENT_INDEX_SHA256=sha(path.read_bytes()))

    def get(env):
        return resolve(sync, doc, current, digest(doc), env=env)

    return SimpleNamespace(**locals())


def test_independent_index_selects_exact_bytes_without_closing_questions(setup, monkeypatch):
    s = setup
    env = s.pin()
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    earlier, prior, evidence = s.get(None)
    assert evidence == dict(status='VERIFIED', index_sha256=env['TITAN_P0_PARENT_INDEX_SHA256'],
                            earlier_sha256=digest(s.earlier), prior_sha256=digest(s.prior))
    rows = register(s.doc, current=s.current, earlier=earlier, prior=prior)
    assert rows['earlier_only'][0]['news_id'] == 'previous'
    assert rows['scoped_links'] == 1 and rows['rows'][0]['state'] == 'pending'
    assert [c.args[0] for c in s.sync.client.download_bytes.call_args_list] == ['capture', 'answers']


def test_missing_or_changed_index_never_reads_remote_sources(setup):
    s = setup
    assert s.get({})[2]['status'] == 'UNCONFIRMED'
    env = s.pin()
    s.path.write_bytes(s.path.read_bytes() + b' ')
    for settings in (env, dict(TITAN_P0_PARENT_INDEX=str(s.path)), dict(TITAN_P0_PARENT_INDEX_SHA256='0'*64)):
        assert s.get(settings) == (None, None, dict(status='UNVERIFIED'))
    s.sync.client.download_bytes.assert_not_called()


def test_wrong_session_run_revision_and_capture_cannot_be_reused(setup):
    s = setup
    for field, value in s.meta['current'].copy().items():
        s.meta['current'][field] = 'foreign'
        assert s.get(s.pin())[2]['status'] == 'UNVERIFIED'
        s.meta['current'][field] = value
    s.sync.private_review_parents = {'earlier': ('other', 'e'*64)}
    assert s.get(s.pin())[2]['status'] == 'UNVERIFIED'
    s.sync.client.download_bytes.assert_not_called()


def test_changed_unavailable_or_conflicting_earlier_capture_preserves_no_parent_credit(setup):
    s = setup
    s.objects['capture'] += b' '
    assert s.get(s.pin())[2]['status'] == 'UNVERIFIED'
    del s.objects['capture']
    assert s.get(s.pin())[2]['status'] == 'UNVERIFIED'
    for patch in (dict(mode='MORNING_SCAN'), dict(target='2026-03-01'), dict(session='2026-03-01'),
                  dict(run_id=s.current['run_id']), dict(observed=stamp(21)),
                  dict(rows=[dict(s.earlier['rows'][0], code='999999'), s.earlier['rows'][1]])):
        s.objects['capture'] = encode(dict(s.earlier, **patch))
        s.meta['earlier']['sha256'] = sha(s.objects['capture'])
        assert s.get(s.pin()) == (None, None, dict(status='UNVERIFIED'))
    assert all(c.args == ('capture',) for c in s.sync.client.download_bytes.call_args_list)


def test_missing_or_wrong_prior_cannot_suppress_valid_earlier_capture(setup):
    s = setup
    del s.objects['answers']
    assert s.get(s.pin())[2]['status'] == 'PRIOR_UNVERIFIED'
    for patch in (dict(receipt_time=stamp(21)), dict(as_of='2026-03-01T19:00:00+05:30'),
                  dict(observations={'one': dict(s.link, original_question_closed=True)})):
        s.objects['answers'] = encode(dict(s.prior, **patch))
        s.meta['prior']['sha256'] = sha(s.objects['answers'])
        earlier, prior, evidence = s.get(s.pin())
        assert earlier == s.earlier and prior is None and evidence['status'] == 'PRIOR_UNVERIFIED'
    del s.meta['prior']
    earlier, prior, evidence = s.get(s.pin())
    assert earlier == s.earlier and prior is None and evidence['status'] == 'VERIFIED'
