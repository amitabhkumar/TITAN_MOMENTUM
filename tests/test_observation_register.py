"""Synthetic review-only examples. No portal or archive access."""
from unittest import TestCase
from titan.pipeline.observation_register import register
from titan.pipeline.review_contract import digest

DAY = '2026-03-02'


def stamp(hour):
    return f'{DAY}T{hour:02}:00:00+05:30'


def example(hour=20):
    observed, cutoff = stamp(hour), stamp(hour + 1)
    queue = []
    run = dict(session_date=DAY, mode='EVENING_DISCOVERY', run_id='a' + str(hour),
               cutoff_time_ist=cutoff, source_coverage=dict(observed_at=observed))
    ann = dict(rows=[], total_unique=0, acquisition=dict(status='UNAVAILABLE'))
    doc = dict(run_metadata=run, triage_summary=dict(pending_items=queue),
               handoff=dict(target=DAY, observed=observed, queue_sha256=digest(queue)),
               incoming_evidence=dict(bse_announcements=ann))
    source = dict(index=0, sha256='a'*64, retrieved_at=stamp(hour - 1),
                  url='https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w')
    row = dict(news_id='one', code='123456', issuer='Example', public_ist=stamp(10), file_name='a.pdf',
               question='What changed?', source_index=0, subject_sha256='b'*64)
    cap = dict(session=DAY, target=DAY, run_id=run['run_id'], mode=run['mode'], observed=observed,
               cutoff=cutoff, queue_sha256=digest(queue), current_frozen_count=0, sources=[source],
               peak=2, positions_unobserved=[2], manifest_sha256='c'*64, rows=[row])
    return doc, cap


def detail(cap):
    return dict(status='PARTIAL', scope='OBSERVED_ROWS_ONLY', session=DAY, run_id=cap['run_id'],
                observed_at=cap['observed'], observed_count=1, reported_peak=2, unobserved_position_count=1,
                unobserved_positions=[2], manifest_sha256=cap['manifest_sha256'], quarantined_count=0,
                watermark_advance=False, coverage_complete=False, detail='ALL_OBSERVED',
                sources=cap['sources'], questions=['What changed?'], rows=[['one','123456',stamp(10),0,0]])


class RegisterTests(TestCase):
    def test_export_requires_one_question_per_id(self):
        doc, _ = example()
        raw = dict(news_id='one', scrip_code='123456', company_name='Example', news_dt=stamp(11),
                   attachment='x.pdf')
        acq = dict(status='VERIFIED_EXPORT', source_rows=1, public_by_cutoff=1,
                   excluded_unknown_time=0, excluded_after_cutoff=0, cutoff=stamp(20))
        doc['incoming_evidence']['bse_announcements'].update(rows=[raw], total_unique=1, acquisition=acq)
        pending = dict(pending_id='p', source_record_id='one', source='BSE_ANNOUNCEMENTS',
                       attachment='x.pdf', public_time=stamp(11), exact_unanswered_question='Terms?',
                       why_it_matters='Verify terms', next_checkpoint='Read original')
        for queue in [[pending], [], [pending,pending], [dict(pending, next_checkpoint='')],
                      [dict(pending, attachment='y.pdf')]]:
            doc['triage_summary']['pending_items'] = queue
            doc['handoff']['queue_sha256'] = digest(queue)
            if queue == [pending]:
                row, = register(doc)['rows']
                self.assertEqual(row['evidence']['row_sha256'], digest(raw))
                self.assertEqual(row['question'], 'Terms?')
            else:
                with self.assertRaises(ValueError):
                    register(doc)

    def test_unknown_is_not_success(self):
        doc, cap = example()
        result = register(doc)
        self.assertEqual(result['status'], 'UNAVAILABLE')
        self.assertTrue(result['gaps'])
        self.assertFalse(result['watermark_advance'])
        doc['partial_announcement_review'] = detail(cap)
        with self.assertRaises(ValueError):
            register(doc)

    def test_partial_requires_binding_and_exact_accounting(self):
        doc, cap = example()
        doc['partial_announcement_review'] = detail(cap)
        r = register(doc, current=cap)
        self.assertEqual((r['status'],r['unaccounted'],r['positions_unobserved']), ('PARTIAL',0,[2]))
        self.assertFalse(r['coverage_complete'] or r['watermark_advance'])
        self.assertEqual((r['observed_count'],r['inventory_sha256']), (1,digest(['one'])))
        for change in [dict(rows=[]),dict(queue_sha256='0'*64),dict(target='wrong'),dict(observed=stamp(19)),
                       dict(positions_unobserved=[1]),dict(manifest_sha256='d'*64),
                       dict(peak=3,rows=cap['rows']*2),dict(sources=[dict(cap['sources'][0],retrieved_at=stamp(22))])]:
            with self.assertRaises(ValueError):
                register(doc, current=dict(cap,**change))
        for change in [dict(news_id='invented'),dict(code='234567'),dict(question=''),dict(question='other'),
                       dict(source_index=-1),dict(public_ist=stamp(20))]:
            with self.assertRaises(ValueError):
                register(doc, current=dict(cap,rows=[dict(cap['rows'][0],**change)]))

    def test_earlier_only_keeps_its_clock(self):
        doc, cap = example()
        _, old = example(15)
        old['rows'].append(dict(old['rows'][0],news_id='two'))
        old['peak'] += 1
        r = register(doc, current=cap, earlier=old)
        self.assertEqual(len(r['rows']),1)
        self.assertEqual(r['rows'][0]['provenance'],'BOTH')
        separate, = r['earlier_only']
        self.assertEqual((separate['news_id'],separate['evidence']['received_ist']),('two',stamp(14)))
        old['rows'][0]['code'] = '987654'
        with self.assertRaises(ValueError):
            register(doc, current=cap, earlier=old)

    def test_prior_answer_does_not_close_pending(self):
        doc, cap = example()
        answer = dict(question='Earlier terms?', keep_open='Check updates', original_closed=False,
                      event_id='e', reviewed_ist=stamp(11), member_sha256='c'*64, reference='assessment/1')
        link = dict(answer=answer, prior_ref='one', status='Scoped answer', original_question_closed=False)
        prior = dict(as_of=stamp(12),receipt_time=stamp(13),bundle_sha256='f'*64,observations={'one':link})
        r = register(doc, current=cap, prior=prior)
        self.assertEqual((r['scoped_links'],r['rows'][0]['state']), (1,'pending'))
        self.assertEqual(r['rows'][0]['question'],'What changed?')
        for bad in [dict(prior,receipt_time=stamp(22)),dict(prior,observations={'two':link}),
                    dict(prior,observations={'one':dict(link,original_question_closed=True)})]:
            with self.assertRaises(ValueError):
                register(doc, current=cap, prior=bad)
