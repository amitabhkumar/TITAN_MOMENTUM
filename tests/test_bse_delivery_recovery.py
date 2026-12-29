"""Synthetic receipt tests. No exchange connection, storage client or real bars."""
from datetime import date, datetime, timedelta, timezone
from io import BytesIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from titan.pipeline import bse_delivery as bd


class Bar:
    def __init__(self, volume=100, qty=None):
        self.volume, self.deliverable_qty = volume, qty

    def model_copy(self, *, update):
        return Bar(self.volume, update['deliverable_qty'])


class TestDeliveryRecovery(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        root = Path(self.scratch.name)
        self.day = date(2020, 2, 3)
        self.key = str(self.day)
        self.accepted = datetime(2020, 2, 5, 8, tzinfo=timezone.utc)
        self.live = root / 'live'
        self.history = root / 'history'
        mock = patch.object(bd, '_HISTORY', self.history)
        mock.start()
        self.addCleanup(mock.stop)
        self.folder = self.history / self.key / 'bse_data' / 'delivery'
        self.approval = self.folder / 'recovery.json'
        self.inputs = bd.prepare(None, self.live, self.accepted)
        self.bar_key = ('BSE', '123456')
        self.bars = {self.bar_key: (None, Bar(), None)}
        self.build(self.folder, 60)

    def build(self, folder, quantity):
        folder.mkdir(parents=True, exist_ok=True)
        name = f'SCBSEALL{self.day:%d%m}'
        filename = '00_' + name + '.zip'
        member = name + '.TXT'
        header = "DATE|SCRIP CODE|DAY'S VOLUME|DELIVERY QTY|DELV. PER."
        body = f'{header}\n{self.day:%d%m%Y}|123456|100|{quantity}|{quantity}\n'.encode()
        data = BytesIO()
        with zipfile.ZipFile(data, 'w') as z:
            z.writestr(member, body)
        raw = data.getvalue()
        (folder / filename).write_bytes(raw)
        ts = (self.accepted - timedelta(days=1)).isoformat()
        url = f'https://www.bseindia.com/BSEDATA/gross/{self.day.year}/{name}.zip'
        item = dict(file=filename, source_url=url, retrieved_at=ts, bytes=len(raw),
                    sha256=bd.digest(raw))
        part = dict(member=member, bytes=len(body), sha256=bd.digest(body))
        meta = dict(status='VALIDATED_DATED_RECORDS', requested_report_date=self.key,
                    dataset='delivery', finished_at=ts, downloads=[item], archive_members=[part])
        manifest = json.dumps(meta).encode()
        (folder / 'manifest.json').write_bytes(manifest)
        proof = dict(scope='BSE_DELIVERY_ONLY', day=self.key, accepted_at=self.accepted.isoformat(),
                     manifest_sha256=bd.digest(manifest), archive_sha256=bd.digest(raw))
        (folder / 'recovery.json').write_text(json.dumps(proof))

    def attach(self, cutoff=None):
        bd.attach(self.inputs, self.live, self.day, cutoff or self.accepted, self.bars)
        return self.bars[self.bar_key][1].deliverable_qty

    def test_export_keeps_recovery_time(self):
        self.assertEqual(self.attach(), 60)
        meta = self.inputs['status'][self.key]
        self.assertEqual(meta['recovery'], 'packaged')
        self.assertEqual(meta['state'], 'Matched')
        out = bd.export(self.inputs)
        self.assertEqual(bd.decode_history(out, self.accepted)[self.key]['available'],
                         self.accepted.isoformat())
        with self.assertRaises(ValueError):
            bd.decode_history(out, self.accepted - timedelta(seconds=1))

    def test_cutoff_before_recovery(self):
        self.assertIsNone(self.attach(self.accepted - timedelta(microseconds=1)))
        self.assertFalse(self.inputs['recent'])

    def test_live_beats_packaged(self):
        self.build(self.live / 'bse_data' / 'delivery', 20)
        self.assertEqual(self.attach(), 20)

    def test_seed_or_recent_always_wins(self):
        for store in ('seed', 'recent'):
            with self.subTest(store=store):
                self.inputs = bd.prepare(None, self.live, self.accepted)
                self.bars[self.bar_key] = (None, Bar(), None)
                self.inputs[store][self.key] = dict(rows={'123456': [100, 25]}, source='a' * 64)
                self.assertEqual(self.attach(), 25)
                self.assertNotIn('recovery', self.inputs['status'][self.key])

    def test_incomplete_live_is_not_absent(self):
        place = self.live / 'bse_data' / 'delivery'
        place.mkdir(parents=True)
        self.assertIsNone(self.attach())
        (place / 'manifest.json').write_text('{}')
        self.assertIsNone(self.attach())
        self.assertEqual(self.inputs['status'][self.key]['state'], 'Held')

    def test_prior_error_not_absent(self):
        self.inputs['errors'].append('prior ValueError')
        self.assertIsNone(self.attach())

    def test_bad_archive_or_manifest_holds(self):
        for path in list(self.folder.iterdir()):
            with self.subTest(path=path.name):
                data = path.read_bytes()
                path.write_bytes(b'{}')
                self.assertIsNone(self.attach())
                self.assertEqual(self.inputs['status'][self.key]['state'], 'Held')
                self.assertFalse(self.inputs['recent'])
                path.write_bytes(data)

    def test_date_scope_hash_and_time(self):
        good = json.loads(self.approval.read_bytes())
        for k, v in [('day', '1998-01-01'), ('scope', 'WRONG'), ('manifest_sha256', 'b'*64),
                     ('archive_sha256', 'b'*64), ('accepted_at', '2020-02-03T09:00:00+00:00'),
                     ('accepted_at', '2020-02-05T00:00:00')]:
            with self.subTest(field=k, value=v):
                self.approval.write_text(json.dumps(dict(good, **{k: v})))
                self.assertIsNone(self.attach())
                self.assertFalse(self.inputs['recent'])

    def test_partial_never_cached_or_overwritten(self):
        self.bars[self.bar_key] = (None, Bar(99), None)
        self.assertIsNone(self.attach())
        self.assertFalse(self.inputs['recent'])
        self.bars[self.bar_key] = (None, Bar(qty=4), None)
        self.assertEqual(self.attach(), 4)
        self.assertFalse(self.inputs['recent'])

    def test_no_venue_mix(self):
        self.bars[('NSE', '123456')] = (None, Bar(), None)
        self.assertEqual(self.attach(), 60)
        self.assertIsNone(self.bars[('NSE', '123456')][1].deliverable_qty)

    def test_symlink_refused(self):
        path = self.approval.with_suffix('.copy')
        self.approval.rename(path)
        self.approval.symlink_to(path)
        self.assertIsNone(self.attach())


class TestHistoryIsolation(unittest.TestCase):
    def test_dated_delivery_cannot_mutate_nse_manifest_tree(self):
        calendars = Path(bd.__file__).resolve().parents[1] / "calendars"
        self.assertEqual(bd._HISTORY, calendars / "bse_history")
        self.assertNotIn(calendars / "history", bd._HISTORY.parents)
        self.assertNotEqual(calendars / "history", bd._HISTORY)
