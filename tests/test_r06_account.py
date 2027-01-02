"""SOP V3 filing accountability across both paths. Synthetic offline data only."""
from copy import deepcopy
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from titan.ingest.filing_archive import new_stages, receipt_path
from titan.pipeline import filing_subset, scan_checklist, review_batches
from titan.pipeline.review_contract import digest
import test_r05_checklist as fixtures
import test_r05_filing_reads as originals


def _read(n, *, alias=False):
    p, doc, store, _, _, _ = originals.simulate(n)
    p['research_handoff'] = dict(parents=[], missing_parents=[], technical=[], ownership=[])
    p['routes'] = [dict(route_id=i, status='Partial') for i in range(1, 10)]
    p['observations']['positions_unobserved'] = []
    p['slot'].update(session=originals.DAY, mode="EVENING_DISCOVERY", revision=digest(doc))
    for row in p['observations']['rows']:
        row.update(code="123456", public_ist=originals.PUB + "+05:30")
    urls = {}
    for record in originals.fixture(n)[2]:
        url = record['url']
        if alias:
            url = url.replace('/AttachLive/', '/AttachHis/')
        urls[record['news']] = dict(
            news_id=record['news'], url=url, file=record['attachment'], received=originals.OBS,
            body_verified=False, **{k+'_sha256': 'a'*64 for k in ('page', 'dom', 'manifest', 'summary')})
    with patch('titan.pipeline.filing_links.observed_links', return_value=urls):
        filing_subset.enrich(p, doc, store, clock=lambda: datetime.fromisoformat(originals.SNAP),
                             staging=Path('/unused'), started=datetime.fromisoformat(originals.OBS))
    filing_subset.validate(p)
    return p, doc, urls


def _event(row, stages, result='UNAVAILABLE', attempted=True):
    key = scan_checklist._request(row)
    item = dict(news=row['news_id'], key=key, attempted=attempted, result=result, stages=stages)
    if attempted:
        item['attempted_at'] = fixtures.AT
    return key, item


def _capture(p, doc, received, *, private=False, **changes):
    start = fixtures.START
    source = json.dumps(doc).encode()
    raw = sha256(source).hexdigest()
    if not private:
        p['failure_stage'] = 'ORDINARY'
        p.pop('archive_sha256', None)
        p.setdefault('raw_source_sha256', raw)
    data = dict(schema='TITAN_FILING_RESEARCH_AUDIT_1', day=fixtures.DAY, start=start.isoformat(),
                withheld_sha256=fixtures.HASH if private else None, publishable=False,
                trade_clearance=False, forecast_credit=False, watermark_advance=False,
                run_id='test', source_digest_sha256=raw, finished=fixtures.AT, reason='Research only',
                status='PENDING', research=None, research_sha256=None, outcomes=dict(received))
    data.update(changes)
    with TemporaryDirectory() as td:
        processed = Path(td)/'processed'
        processed.mkdir()
        (processed/'sop_v3_latest_session_digest.json').write_bytes(source)
        receipt_path(processed, start.isoformat()).write_text(json.dumps(data))
        index = scan_checklist.attach(p, doc, started=start, staging=Path(td)/'staging')
    scan_checklist.validate(p)
    return index


class ReferenceAccounting(TestCase):
    def test_completed_witnessed_references_survive_empty_pending_on_both_paths(self):
        p, doc, witnessed = _read(78)
        by_url = {(r['url'], r['news_id']) for r in witnessed.values()}
        for kind in ('ORDINARY', 'UPSTREAM'):
            packet = dict(p, failure_stage=kind)
            if kind == 'UPSTREAM':
                packet['archive_sha256'] = fixtures.HASH
            index = scan_checklist.attach(packet, doc)
            scan_checklist.validate(packet)
            counts = index['counts']
            self.assertEqual(counts['fresh_priority_links'], 0)
            self.assertEqual(counts['fresh_priority_references'], 78)
            self.assertEqual(counts['priority_witnessed_links'], 78)
            self.assertEqual(counts['priority_reference_urls'], 78)
            self.assertEqual(counts['priority_reference_states'], {'Assessed': 78})
            self.assertEqual(counts['priority_without_reference'], {})
            self.assertEqual({(r['reference_url'], r['news_id']) for r in index['filings']}, by_url)
            self.assertEqual(counts['stages']['request'], {'UNKNOWN':78})
            self.assertFalse(index['review_credit'] or index['forecast_credit'])
            batches = review_batches.build(packet, scan_checklist.worklist(packet))
            self.assertEqual(sum(bool(r['evidence']['quotes']) for r in batches['items']), 78)

    def test_two_urls_one_notice_keeps_both_origins_without_double_counting(self):
        p, doc, _ = _read(1, alias=True)
        idx = scan_checklist.attach(p, doc)
        scan_checklist.validate(p)
        self.assertEqual(idx['counts']['priority_reference_urls'], 2)
        self.assertEqual(idx['counts']['priority_references'], 1)
        origins = idx['filings'][0]['reference_origins']
        self.assertNotEqual(origins['worker'], origins['listing'])
        self.assertEqual(origins['worker'], origins['readback'])
        sub = p['filing_subset']
        sub['links'] = sub['completed_links']
        sub['completed_links'] = []
        sub['content_sha256'] = digest({k:v for k,v in sub.items() if k != 'content_sha256'})
        with self.assertRaises(ValueError):
            filing_subset.validate(p)

    def test_unknown_parents_do_not_hide_current_references_or_claim_freshness(self):
        doc, p = fixtures._make(3)
        p['research_handoff']['missing_parents'] = ['MORNING_SCAN']
        p['filing_subset']['links'].pop()
        idx = scan_checklist.attach(p, doc)
        scan_checklist.validate(p)
        self.assertIsNone(idx['counts']['fresh_priority_references'])
        self.assertIsNone(idx['counts']['fresh_priority_stages'])
        self.assertEqual(idx['counts']['priority_without_reference'], {'Pending': 1})
        self.assertEqual(idx['counts']['priority_reference_states'], {'Pending': 2})
        self.assertEqual(idx['unresolved_parents'], ['MORNING_SCAN'])
        idx['filings'][0]['reference_url'] = None
        idx['content_sha256'] = digest({k:v for k,v in idx.items() if k != 'content_sha256'})
        with self.assertRaises(ValueError):
            scan_checklist.validate(p)

    def test_stages_and_per_notice_dispositions_for_ordinary_and_held_receipts(self):
        doc, packet = fixtures._make(4)
        a,b,c,_ = packet['observations']['rows']
        listing = dict(new_stages(), listing='FAILED', listing_http=403)
        denied = dict(new_stages(), listing='OK', listing_http=200, request='OK', response='FAILED',
                      attachment_http=403, download='FAILED')
        events = [_event(a, listing), _event(b, denied), _event(c, new_stages(), 'QUARANTINED', False)]
        for held in (False, True):
            idx = _capture(deepcopy(packet), doc, events, private=held)
            self.assertEqual(idx['capture']['state'], 'Recorded')
            self.assertEqual(idx['filings'][0]['stages']['request'], 'NOT_RUN')
            self.assertEqual(idx['filings'][1]['stages']['request'], 'OK')
            counts = idx['counts']
            self.assertEqual(counts['fresh_priority_reference_states'], {'Pending':1, 'Quarantined':1, 'Unavailable':2})
            self.assertEqual(counts['fresh_attempted'], 2)
            self.assertEqual(counts['stages']['request'], {'NOT_RUN':2, 'OK':1, 'UNKNOWN':1})
            self.assertEqual(counts['http']['attachment_http'], {'403':1})
            self.assertEqual(counts['http']['listing_http'], {'200':1, '403':1})

    def test_no_cross_path_receipt_or_false_http_result(self):
        doc, p = fixtures._make()
        row = p['observations']['rows'][0]
        item = _event(row, dict(new_stages(), listing='FAILED', listing_http=401))
        for held, wrong, expected in ((False, fixtures.HASH, 'Quarantined'), (True, None, 'Quarantined'),
                                      (False, None, 'Recorded'), (True, fixtures.HASH, 'Recorded')):
            idx = _capture(deepcopy(p), doc, [item], private=held, withheld_sha256=wrong)
            self.assertEqual(idx['capture']['state'], expected)
        for changes in (dict(listing_http=700), dict(listing_http=True), dict(attachment_http=200),
                        dict(readback='OK'), dict(response='FAILED'), dict(extra='unsafe')):
            bad = [_event(row, dict(new_stages(), **changes))]
            self.assertEqual(_capture(deepcopy(p), doc, bad)['capture']['state'], 'Quarantined')
        p['raw_source_sha256'] = 'b'*64
        self.assertEqual(_capture(p, doc, [item])['capture']['state'], 'Quarantined')
