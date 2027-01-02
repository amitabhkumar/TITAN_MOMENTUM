"""Portable contract, budget and negative checks using a synthetic closure worker."""
from datetime import datetime
from unittest import TestCase
from unittest.mock import Mock, patch
import json

from tests import test_r06_closure as closure
from titan.ingest import filing_archive as archive
from titan.pipeline import filing_publication as gate, ordinary_evidence as ordinary
from titan.pipeline.review_contract import digest


class OrdinaryIsolation(TestCase):
    def fixture(self):
        case = closure.ClosureNews()
        self.addCleanup(case.doCleanups)
        case.fixture(carried=True)
        case.collect()
        raw = case.release()
        receipt = json.loads(raw[gate.RECEIPT])
        doc = json.loads(raw[gate.DIGEST])
        return case, receipt, doc, raw[gate.DIGEST]

    def test_unavailable_worker_evidence_never_counts_as_delivered(self):
        case, receipt, doc, raw = self.fixture()
        with patch('titan.pipeline.filing_subset._assess', side_effect=PermissionError):
            released = case.release()
        proof = json.loads(released[gate.RECEIPT])
        result = ordinary.consume(doc,raw,proof,case.now)
        self.assertEqual(result['filing_exposure']['unverified_ids'],['D'])
        self.assertEqual(result['filing_exposure']['same_run_delivered'],0)
        self.assertEqual(result['filing_subset']['scope'],'UNAVAILABLE')
        self.assertTrue(all(not x['evidence']['quotes'] for x in result['review_queue']['items']))
        self.assertTrue(any('current filing dispositions' in v for v in result['research_gaps']))

    def test_rehashed_worker_substitution_rejected(self):
        case, receipt, doc, raw = self.fixture()
        body = receipt['ordinary_research']['body']
        sub = body['evidence']['filing_subset']
        sub['bound_worker']['name'] = 'research-other.json'
        sub['content_sha256'] = digest({k:v for k,v in sub.items() if k!='content_sha256'})
        receipt['ordinary_research']['sha256'] = digest(body)
        with self.assertRaises(ValueError):
            ordinary.consume(doc,raw,receipt,case.now)

    def test_rehashed_foreign_source_rejected(self):
        case, receipt, doc, raw = self.fixture()
        body = receipt['ordinary_research']['body']
        body['producer_source_sha256'] = '0'*64
        receipt['ordinary_research']['sha256'] = digest(body)
        with self.assertRaises(ValueError):
            ordinary.consume(doc,raw,receipt,case.now)

    def test_reserve_ordinary_publication_time_with_recovery_off_or_on(self):
        case, _, _, _ = self.fixture()
        for flag in (False,True):
            with patch('titan.pipeline.preliminary.enabled',return_value=flag), \
                    patch.object(archive,'datetime',wraps=datetime) as clock, \
                    patch.object(archive,'filing_limit',return_value=500), \
                    patch.object(archive.subprocess,'run',return_value=Mock(returncode=0)) as proc:
                clock.now.return_value=case.now
                self.assertTrue(archive.after_sync('run-evening',case.root/'staging',case.day,case.started))
                self.assertEqual(proc.call_args.kwargs['timeout'],500-archive.RECOVERY_RESERVE)
