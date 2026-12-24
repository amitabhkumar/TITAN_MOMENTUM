"""Synthetic coverage of receipt handling and distinct sources of a reported trade."""
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import unittest
import tempfile
import zipfile

from titan.pipeline import bse_delivery as b
from titan.pipeline import primary_evidence as pe

T = datetime(2024, 1, 17, 15, tzinfo=timezone.utc)
D = T.date()
K = ('BSE', '999901', 'B', 'INE000000001')


@dataclass
class Bar:
    volume: int = 12
    deliverable_qty: int | None = None

    def model_copy(self, update):
        return replace(self, **update)


def make(folder):
    folder.mkdir(parents=True, exist_ok=True)
    body = (b"DATE|SCRIP CODE|DAY'S VOLUME|DELIVERY QTY|DELV. PER.\n"
            b"17012024|999901|12|3|25.00\n")
    name = '00_SCBSEALL1701.zip'
    with zipfile.ZipFile(folder / name, 'w') as z:
        z.writestr('SCBSEALL1701.TXT', body)
    raw = (folder / name).read_bytes()
    meta = dict(status='VALIDATED_DATED_RECORDS', dataset='delivery', requested_report_date=str(D),
                finished_at=T.isoformat(),
                downloads=[dict(file=name, sha256=b.digest(raw), bytes=len(raw), retrieved_at=T.isoformat(),
                                source_url='https://www.bseindia.com/BSEDATA/gross/2024/SCBSEALL1701.zip')],
                archive_members=[dict(member='SCBSEALL1701.TXT', sha256=b.digest(body), bytes=len(body))])
    (folder / 'manifest.json').write_text(json.dumps(meta))
    return meta


class TestDelivery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.folder = self.root / 'bse_data' / 'delivery'
        self.meta = make(self.folder)
        self.data = b.prepare(None, self.root, T)
        self.daily = {K: (None, Bar(), 1.0), ('NSE', *K[1:]): (None, Bar(), 1.0)}

    def attach(self):
        b.attach(self.data, self.root, D, T, self.daily)
        return self.data['status'][str(D)]['state']

    def test_exact_day_and_venue(self):
        self.assertEqual(self.attach(), 'Matched')
        self.assertEqual(self.daily[K][1].deliverable_qty, 3)
        self.assertIsNone(self.daily['NSE', *K[1:]][1].deliverable_qty)

    def test_wrong_volume(self):
        self.daily[K] = (None, Bar(13), 1.0)
        self.assertEqual(self.attach(), 'Partial')
        self.assertIsNone(self.daily[K][1].deliverable_qty)

    def test_future_and_corruption(self):
        with self.assertRaises(ValueError):
            b.read_download(self.folder, D, T.replace(hour=14))
        self.meta['archive_members'][0]['sha256'] = '0' * 64
        (self.folder / 'manifest.json').write_text(json.dumps(self.meta))
        self.assertEqual(self.attach(), 'Held')
        self.assertIsNone(self.daily[K][1].deliverable_qty)

    def test_missing_does_not_become_zero(self):
        (self.folder / 'manifest.json').unlink()
        self.assertEqual(self.attach(), 'Unavailable')
        self.assertIsNone(self.daily[K][1].deliverable_qty)

    def test_roll_forward_and_mismatch(self):
        self.attach()
        cache = b.export(self.data)
        path = self.root / 'prior.json'
        path.write_text(json.dumps(dict(bse_delivery_history=cache)))
        self.assertEqual(b._previous(path, T), self.data['recent'])
        cache['sha256'] = '0' * 64
        path.write_text(json.dumps(dict(bse_delivery_history=cache)))
        with self.assertRaises(ValueError):
            b._previous(path, T)

    def test_seed_arriving_after_cutoff(self):
        row = b.read_download(self.folder, D, T)
        raw = gzip.compress(json.dumps(dict(schema=1, scope='BSE_DELIVERY_ONLY',
                                            days={str(D): row})).encode())
        class Archive:
            def ensure_folder(self, name):
                return name

            def list_files(self, folder):
                return [dict(name=b.PREFIX + b.digest(raw) + '.json.gz', id='fixture',
                             modifiedTime=T.isoformat())]

            def download_bytes(self, file_id):
                return raw

        with self.assertRaises(ValueError):
            b.seed(Archive(), T.replace(hour=14))
        self.assertEqual(b.seed(Archive(), T)[0][str(D)]['rows'][K[1]], [12, 3])

    def test_conflicting_sources(self):
        record = b.read_download(self.folder, D, T)
        record['source'] = '0' * 64
        self.data['seed'][str(D)] = record
        self.assertEqual(self.attach(), 'Held')
        self.assertIsNone(self.daily[K][1].deliverable_qty)

    def test_invalid_seed(self):
        row = b.read_download(self.folder, D, T)
        for qty in (13, -1, True, 1.1):
            row['rows']['999901'][1] = qty
            with self.assertRaises(ValueError):
                b.validate(row, str(D), T)


class TestProof(unittest.TestCase):
    def setUp(self):
        a, c, d = (str(D) + '/' + n for n in ('bulk_deals/7', 'block_deals/5', 'BSE/bulk/1'))
        record = dict(id=a, client='EXAMPLE', venue='NSE', isin=K[-1], symbol='DEMO',
                      matched_original_scope='True', covered_by=c, use_once='False',
                      side='BUY', price='1.10', qty='7')
        reports = [record, dict(record, id=c, covered_by='', use_once='True'),
                   dict(record, id=d, covered_by='', use_once='True', symbol=K[1], venue='BSE', qty='1')]
        self.task = dict(id='case', isin=K[-1], trade_date=str(D), kind='Ownership', ticker='DEMO',
                         historical_bse_code=K[1], original_event=a+'|'+c,
                         parties=[dict(party='EXAMPLE', source_legs=[c, d], quantity_bought=8, quantity_sold=0)],
                         reconciled_reports=reports)
        self.record = dict(id='case', isin=K[-1], trade_date=str(D), kind='Ownership',
                           published=T.isoformat(), retrieved=T.isoformat(), verified=T.isoformat(),
                           source_locator='https://example.org/file', source_page_or_row='2',
                           original_event=a+'|'+c, request_hash=pe.digest(self.task),
                           source_type='reconciled_beneficial_positions',
                           positions=[dict(party='EXAMPLE', beneficial_id_reference='holder',
                                           external_reconciliation='proof', legs=[c, d],
                                           before=11, after=19, other_movements=0, effective_net=8)])

    def test_both_proofs(self):
        self.assertEqual(pe.verify(self.task, self.record, T), 'reconciled')

    def test_missing_proof(self):
        self.record['positions'][0]['external_reconciliation'] = ''
        with self.assertRaises(ValueError):
            pe.verify(self.task, self.record, T)

    def test_tampering(self):
        for field, value in [('qty','8'), ('price','2'), ('isin','BAD'), ('client','OTHER'),
                             ('covered_by',''), ('use_once','True')]:
            task = deepcopy(self.task)
            task['reconciled_reports'][0][field] = value
            with self.assertRaises(ValueError):
                pe.verify(task, dict(self.record, request_hash=pe.digest(task)), T)

    def test_unexplained_leg(self):
        del self.task['reconciled_reports']
        with self.assertRaises(ValueError):
            pe.verify(self.task, dict(self.record, request_hash=pe.digest(self.task)), T)
