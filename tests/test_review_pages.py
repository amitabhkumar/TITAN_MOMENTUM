"""Synthetic tests of the optional read-only private worklist view."""
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from titan.pipeline.preliminary import FLAGS, encode, producer_source_sha256, sha
from titan.pipeline.review_contract import digest, parse
from titan.pipeline.review_worklist import inventory, worklist
from tools.build_review_reader import build
from tools import review_pages as views


def question(n, text=None):
    return dict(source='EXAMPLE', source_record_id=str(n), decision_id=f'event-{n}',
                why_it_matters='Verify', next_checkpoint='Read attachment',
                exact_unanswered_question=text or f'Date for {n}?',
                research_priority='Priority' if n in (1, 2, 3) else 'Standard',
                event_summary='Sample', security=dict(issuer_name=f'Issuer {n}'))


def fixture(question_b=None):
    body = dict(slot=dict(run='example'), observations=dict(status='VERIFIED_EXPORT', positions_unobserved=[]),
                queue=dict(active=[question(1,question_b),question(2),question(3)]),
                research_handoff=dict(technical=[], ownership=[], missing_parents=[],
                                      parents=[dict(run='other',rows=[question(1,'Prior wording'),question(4)])]),
                filing_subset=dict(links=[dict(decision_id='event-3',body_verified=False)],
                                   completed=[dict(result=dict(decision_id='event-1',status='Assessed')),
                                              dict(result=dict(decision_id='event-2',status='Routine'))]))
    raw = encode(body)
    source = dict(status='PRELIMINARY', slot=body['slot'], claims=views._pickup_claims(preliminary=True),
                  packet_sha256=sha(raw), packet_id='packet', producer_source_sha256=producer_source_sha256(),
                  research_inventory=inventory(body), route_status={}, warnings=0, gaps=['Unverified'], **FLAGS)
    return body,raw,source,dict(run='example',packet_sha256=sha(raw))


class TestReviewPages(TestCase):
    def test_index_preserves_versions_without_credit(self):
        body,raw,source,opts = fixture()
        result = views._view(source,raw,**opts)
        self.assertEqual(result['inventory']['total_question_versions'],5)
        self.assertEqual(result['topics'],dict(all=4,Assessed=1,Routine=1,Pending=1,Retained=1,
                                              priority=3,lead=1,current_only=2,current_only_priority=2,changed=1))
        self.assertTrue(result['view_only'] and result['topics_overlap'])
        for k,v in FLAGS.items():
            self.assertIs(result[k],v)

    def test_disjoint_pages_exact_pointers(self):
        body,raw,source,opts = fixture()
        first = views._view(source,raw,topic='all',count=2,**opts)
        second = views._view(source,raw,topic='all',offset=first['next_offset'],count=2,**opts)
        self.assertIsNone(second['next_offset'])
        rows = worklist(body)['rows']
        for i,item in enumerate(first['items'] + second['items']):
            self.assertEqual(item['worklist_row_sha256'],digest(rows[i]))
            self.assertEqual(item['work'],rows[i])
            for finding in item['findings']:
                self.assertEqual(finding['value'],views._read(body,finding['pointer']))
                self.assertIn(finding['pointer'],item['packet_pointers'])
        self.assertIn('/filing_subset/completed/0',first['items'][0]['packet_pointers'])

    def test_oversized_body_has_exact_source_address(self):
        body,raw,source,opts = fixture('Huge question '*3000)
        result = views._view(source,raw,topic='changed',**opts)
        row, = result['items']
        self.assertTrue(row['pointer_only'])
        self.assertLess(len(encode(result)),16384)
        self.assertEqual(views._read(body,row['packet_pointers'][0]),question(1,'Huge question '*3000))
        self.assertNotIn('findings',row)

    def test_reject_substituted_context(self):
        _,raw,source,opts = fixture()
        for changes in (dict(status='REJECTED'),dict(packet_sha256='e'*64),dict(complete=True),
                        dict(producer_source_sha256='b'*64),dict(research_inventory={}),dict(claims={})):
            with self.assertRaises(ValueError):
                views._view(dict(source,**changes),raw,**opts)
        with self.assertRaises(ValueError):
            views._view(source,raw+b' ',**opts)

    def test_reject_scope_drift(self):
        _,raw,source,opts = fixture()
        for changes in (dict(run='other'),dict(packet_sha256='d'*64),dict(count=True),dict(offset=-1),
                        dict(count=0),dict(count=26),dict(topic='absent'),dict(offset=4)):
            with self.assertRaises(ValueError):
                views._view(source,raw,**dict(dict(opts,topic='all'),**changes))

    def test_cli_unverified_export_has_no_rows(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            app=root/'reader.pyz'
            build(app)
            data=encode(dict(metadata_profile=views.REVISION_PROFILE))
            bindings=root/'bindings.json'
            bindings.write_bytes(data)
            for flag,extra in (('--drive',[]),('--drive-index',['test','f'*64]),
                               ('--drive-page',['test','f'*64,'all','0','1'])):
                cp=subprocess.run([sys.executable,'-ISB',str(app),flag,str(root),str(bindings),
                                   sha(data),'EVENING_DISCOVERY','2025-03-07',*extra],capture_output=True)
                self.assertEqual(cp.returncode,1)
                output=parse(cp.stdout)
                self.assertEqual(output['status'],'REJECTED')
                self.assertNotIn('items',output)
                self.assertNotIn('topics',output)

    def test_binding_drift_precedes_reader(self):
        from types import SimpleNamespace
        with TemporaryDirectory() as tmp:
            path=Path(tmp)/'bindings.json'
            data=encode(dict(metadata_profile='drive-version'))
            path.write_bytes(data)
            with patch.object(views,'read_export',side_effect=AssertionError):
                for expected in (sha(data),'d'*64):
                    with self.assertRaises(ValueError):
                        views._checked(SimpleNamespace(bindings=path,bindings_sha256=expected))
