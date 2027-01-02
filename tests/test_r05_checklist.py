"""Synthetic, offline-only SOP V3 scan accounting and non-credit controls."""
from copy import deepcopy
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import json

from titan.ingest.filing_archive import receipt_path
from titan.pipeline import scan_checklist as sc
from titan.pipeline.review_contract import digest

DAY = '2025-01-06'
START = datetime.fromisoformat(DAY + 'T20:45:00+05:30')
AT = DAY + 'T21:01:00+05:30'
HASH = 'a' * 64


def _summary():
    records = [dict(dataset='announcements', status='VALIDATED_DATED_RECORDS',
                    requested_report_date=DAY, source_url='https://example.org/news?unused=private',
                    exports=[dict(files=[dict(file='news.csv', sha256=HASH)])]),
               dict(dataset='regulatory_files', status='PARTIAL', observed_edition='2025-01-03',
                    requested_report_date=DAY, edition_state='PENDING_PUBLICATION')]
    master = dict(filename='security.csv', status='FAILED', error='Master HTTP/source validation failed: 404')
    return dict(job='ingest-eod', date_tag=DAY, is_trading_day=True,
                started_at_ist=START.isoformat(), finished_at_ist=AT,
                steps=dict(bse_data=dict(manifest=dict(datasets=records)),
                           nse_reports=dict(manifest=dict(datasets=[master]))))


def _make(n=1):
    active, notices, observations, links = [], [], [], []
    for i in range(n):
        key = 'n' + str(i)
        file = key + '.pdf'
        q = dict(source=sc.BSE, source_record_id=key, exact_unanswered_question='What is the value?',
                 pending_id='p'+key, event_id='e'+key, decision_id='d'+key, research_priority='Priority',
                 next_checkpoint='Read the order terms', why_it_matters='Incremental amount unknown',
                 attachment=file, security=dict(isin='INE000A00000'), public_time=AT, event_summary='Order')
        original = dict(news_id=key, scrip_code='123456', isin=q['security']['isin'], news_dt=AT,
                        subject='Order terms', exchange_summary='Order', attachment=file)
        observations.append(dict(news_id=key, code='123456', file_name=file, public_ist=AT,
                                 evidence=dict(row_sha256=digest(original))))
        links.append(dict(news_id=key, decision_id=q['decision_id'], url='https://example.org/'+file))
        active.append(q)
        notices.append(original)
    run = dict(mode='EVENING_DISCOVERY', run_id='test', session_date=DAY, is_trading_day=True,
               cutoff_time_ist=DAY+'T22:00:00+05:30')
    doc = dict(run_metadata=run, incoming_evidence=dict(bse_announcements=dict(rows=notices)),
               triage_summary=dict(pending_items=active), handoff=dict(observed=AT),
               routes_coverage=[dict(route_id=i, status='Partial') for i in range(1, 10)])
    packet = dict(slot=dict(session=DAY, mode=run['mode'], run='test', observed=AT,
                            cutoff=run['cutoff_time_ist'], revision=digest(doc)),
                  routes=doc['routes_coverage'], archive_sha256=HASH, queue=dict(active=active),
                  research_handoff=dict(parents=[], missing_parents=[], technical=[], ownership=[]),
                  observations=dict(status='VERIFIED_EXPORT', rows=observations, positions_unobserved=[]),
                  filing_subset=dict(links=links, pending={'Missing original': [x['decision_id'] for x in active]},
                                     read_window=dict(snapshot=DAY+'T21:15:00+05:30')))
    return doc, packet


class Checklist(TestCase):
    def test_manifest_separates_access_prior_edition_and_unknown_404(self):
        summary = _summary()
        summary['steps']['nse_deals'] = dict(manifest=dict(status='BLOCKED_PRIOR_NSE_DENIAL',
                                                         network_attempted=False))
        rows = {r['name']:r for r in sc.datasets(summary)}
        self.assertEqual(rows['announcements']['status'], 'Done')
        self.assertEqual(rows['announcements']['source'], 'https://example.org/news')
        self.assertEqual(rows['announcements']['routes'], [5])
        self.assertEqual(rows['security.csv']['status'], 'Unavailable')
        self.assertIn('unknown', rows['security.csv']['reason'])
        self.assertEqual(rows['regulatory_files']['status'], 'Pending')
        self.assertEqual(rows['regulatory_files']['observed_edition'], '2025-01-03')
        self.assertFalse(rows['nse_deals']['attempted'])
        for code in [401, 403, 429, 500]:
            summary['steps']['bse_data']['manifest']['datasets'][0]['http_status'] = code
            self.assertEqual(sc.datasets(summary)[0]['status'], 'Unavailable')

    def test_projection_does_not_block_independent_evidence(self):
        summary = _summary()
        summary['steps']['bad'] = dict(manifest=dict(datasets=[None]))
        summary['deferred_feeds'] = dict(NSE_BHAVCOPY_EOD=dict(status='DEFERRED_TO_EVENING',
                                                                 attempted=False))
        manifest = sc.ingest_inputs(summary)
        self.assertEqual(len(manifest['datasets']), 5)
        self.assertEqual(manifest['datasets'][0]['status'], 'Unavailable')
        self.assertEqual(manifest['datasets'][1]['status'], 'Done')
        self.assertFalse(manifest['datasets'][-1]['attempted'])
        self.assertEqual(manifest['datasets'][-1]['status'], 'Pending')
        self.assertFalse(manifest['route_credit'] or manifest['watermark_advance'])

    def test_all_leads_are_retained_without_receipt_or_forecast_credit(self):
        doc, p = _make(305)
        before = deepcopy(doc)
        idx = sc.attach(p, doc, summary=_summary(), started=START)
        sc.validate(p)
        self.assertEqual(doc, before)
        self.assertEqual(idx['counts']['fresh_matched_links'], 305)
        self.assertEqual(idx['counts']['fresh_attempt_unknown'], 305)
        self.assertEqual(idx['counts']['dataset_status'], dict(Done=1, Pending=1, Unavailable=1))
        self.assertEqual(idx['counts']['route_status'], dict(Partial=9))
        self.assertFalse(idx['review_credit'] or idx['forecast_credit'] or idx['watermark_advance'])
        self.assertTrue(all(r['status']=='Pending' and r['attempted'] is None for r in idx['filings']))
        idx['filings'].pop()
        idx['content_sha256'] = digest({k:v for k,v in idx.items() if k!='content_sha256'})
        with self.assertRaises(ValueError):
            sc.validate(p)

    def test_prior_wording_and_missing_parent(self):
        doc, p = _make(2)
        old = dict(p['queue']['active'][0], exact_unanswered_question='When is the effective date?')
        older = dict(old, source_record_id='retained')
        p['research_handoff']['parents'] = [dict(run='prior', rows=[old, older])]
        idx = sc.attach(p, doc)
        self.assertEqual(idx['counts']['fresh_priority'], 1)
        self.assertEqual(idx['counts']['earlier_only'], 1)
        self.assertEqual(idx['counts']['question_versions'], 4)
        self.assertEqual(idx['counts']['distinct_sources'], 3)
        p['research_handoff']['missing_parents'] = ['MORNING_SCAN']
        idx = sc.attach(p, doc)
        self.assertIsNone(idx['counts']['fresh_priority'])
        self.assertIsNone(idx['counts']['fresh_matched_links'])
        self.assertEqual(idx['counts']['priority_links'], 2)

    def test_issuer_not_in_original_never_matches_from_symbol_alone(self):
        doc, p = _make()
        item = doc['incoming_evidence']['bse_announcements']['rows'][0]
        item['isin'] = ''
        p['slot']['revision'] = digest(doc)
        p['observations']['rows'][0]['evidence']['row_sha256'] = digest(item)
        self.assertEqual(sc.attach(p, doc)['counts']['fresh_identity_open'], 1)
        self.assertFalse(p['scan_checklist']['filings'][0]['identity'])

    def test_missing_late_or_unrelated_summary_is_disclosed(self):
        doc, p = _make()
        for mutate in [dict(job='ingest-morning'), dict(started_at_ist=AT),
                       dict(finished_at_ist=DAY+'T21:59:00+05:30'), dict(scan_inputs={})]:
            idx = sc.attach(p, doc, started=START, summary=dict(_summary(), **mutate))
            sc.validate(p)
            self.assertEqual(idx['inputs']['state'], 'Unavailable')
            self.assertEqual(idx['counts']['current_items'], 1)

    def test_ordinary_paths_with_legacy_and_stale_inputs(self):
        doc, p = _make()
        sc.validate(p)
        self.assertEqual(sc.ordinary(doc)['inputs']['state'], 'Unavailable')
        with TemporaryDirectory() as td:
            for mode, job in sc.JOBS.items():
                summary = dict(_summary(), job=job)
                summary['scan_inputs'] = sc.ingest_inputs(summary)
                run = doc['run_metadata']
                run['mode'] = mode
                path = Path(td) / job / DAY / 'ingest_summary.json'
                path.parent.mkdir(parents=True)
                path.write_text(json.dumps(summary))
                doc['scan_inputs'] = sc.ordinary_inputs(path, run, datetime.fromisoformat(AT))
                out = sc.ordinary(doc)
                self.assertEqual(out['inputs']['state'], 'Recorded')
                self.assertIsNone(out['filings'][0]['attempted'])
                self.assertEqual(out['filings'][0]['status'], 'Pending')
                doc['scan_inputs']['datasets'].clear()
                self.assertEqual(sc.ordinary(doc)['inputs']['state'], 'Unavailable')
                summary['date_tag'] = '2025-01-03'
                path.write_text(json.dumps(summary))
                self.assertEqual(sc.ordinary_inputs(path, run, datetime.fromisoformat(AT))['state'], 'Unavailable')

    def test_bound_receipt_outside_scope_and_negative_controls(self):
        doc, p = _make()
        key = sc._request(p['observations']['rows'][0])
        raw = json.dumps(doc).encode()
        stamp = DAY+'T21:03:00+05:30'
        event = dict(news='n0', key=key, attempted=True, attempted_at=stamp, reason='Bound download',
                     returned_at=stamp, readback_at=stamp, result='ARCHIVED', archive=key+'.zip',
                     sha256=HASH, original_sha256=HASH)
        receipt = dict(schema='TITAN_FILING_RESEARCH_AUDIT_1', day=DAY, start=START.isoformat(),
                       withheld_sha256=HASH, publishable=False, trade_clearance=False, forecast_credit=False,
                       watermark_advance=False, run_id='test', source_digest_sha256=sha256(raw).hexdigest(),
                       finished=stamp, reason='Timed out before research', status='PENDING',
                       research=None, research_sha256=None, outcomes={key:event, 'b'*64:dict(news='other')})
        with TemporaryDirectory() as td:
            processed = Path(td) / 'processed'
            processed.mkdir()
            (processed/'sop_v3_latest_session_digest.json').write_bytes(raw)
            path = receipt_path(processed, START.isoformat())
            for fields in [{}, dict(run_id='prior'), dict(source_digest_sha256='c'*64),
                           dict(withheld_sha256=None), dict(withheld_sha256='d'*64), dict(finished=DAY+'T21:46:00+05:30'),
                           dict(outcomes={key:dict(event, news='other')}),
                           dict(outcomes={key:dict(event, attempted_at=AT, returned_at=START.isoformat())})]:
                path.write_text(json.dumps(dict(receipt, **fields)))
                idx = sc.attach(p, doc, started=START, staging=Path(td)/'staging', summary=_summary())
                sc.validate(p)
                if not fields:
                    self.assertEqual(idx['capture']['state'], 'Recorded')
                    self.assertEqual(idx['capture']['outside_scope'], 1)
                    self.assertTrue(idx['filings'][0]['attempted'])
                    self.assertEqual(idx['filings'][0]['readback_at'], stamp)
                    self.assertEqual(idx['filings'][0]['status'], 'Pending')
                    self.assertEqual(idx['counts']['fresh_archive_reads'], 0)
                else:
                    self.assertEqual(idx['capture']['state'], 'Quarantined')
                    self.assertIsNone(idx['filings'][0]['attempted'])

            p['failure_stage'] = 'FILING'
            path.write_text(json.dumps(dict(receipt, withheld_sha256=None)))
            idx = sc.attach(p, doc, started=START, staging=Path(td)/'staging', summary=_summary())
            sc.validate(p)
            self.assertEqual(idx['capture']['binding'], 'Original capture before filing hold')
            self.assertEqual(idx['filings'][0]['status'], 'Pending')
