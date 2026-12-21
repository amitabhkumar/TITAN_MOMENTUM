"""Synthetic, isolated regression cases for the pre-publication validation step."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from test_r44_restore import CUTOFF, DAY, TARGET, sample, session_window, bundle_paths
from titan.pipeline import momentum, momentum_history
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.scan_validation import factor, monitor
from titan.pipeline.staged_loader import StagedSessionData, load_staged_session_data


def replace(path, manifest, feed, before, after):
    raw = path.read_bytes()
    assert before in raw
    raw = raw.replace(before, after)
    path.write_bytes(raw)
    receipt = json.loads(manifest.read_bytes())
    record = receipt['fetches'][feed] if feed else receipt['datasets'][0]
    record['sha256'] = sha256(raw).hexdigest()
    manifest.write_text(json.dumps(receipt))


class Validation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.root = Path(cls.temp.name) / 'staging'
        cls.days = session_window(DAY, 51)
        for day in cls.days:
            sample(cls.root / 'ingest-eod', day)
        folder, _ = sample(cls.root / 'ingest-morning', TARGET, morning=True)
        cls.staged = StagedSessionData(str(TARGET), folder)

    def scan(self):
        return momentum.scan_momentum(self.staged, cutoff=CUTOFF)[0]

    def test_two_modes(self):
        for job, day in [('ingest-eod', DAY), ('ingest-morning', TARGET)]:
            staged = StagedSessionData(str(day), self.root/job/str(day))
            s, pending = momentum.scan_momentum(staged, cutoff=CUTOFF)
            self.assertEqual(s.validation['verified'], 1)
            self.assertEqual(s.validation['held'], {})
            self.assertEqual(s.validation['matched_counts'], dict(ma50=1, delivery_pct=1, rvol20=1))
            self.assertEqual(len(pending), 1)
            self.assertEqual(s.model_dump(mode='json')['validation'], s.validation)
            self.assertNotIn('listings', s.model_dump())

    def test_all_signal_paths_are_guarded(self):
        original = momentum._listing_evidence
        for field, value in [('ma50', 0.), ('rvol20', None), ('delivery_pct', float('nan')),
                             ('isin', 'INE001A01026'), ('series', 'BE'), ('ticker','OTHER'),
                             ('signal_session','2026-12-17'), ('ma50_cross','up'),
                             ('volume_20d_high', False), ('prior_high_50d', 0)]:
            def faulty(item):
                return original(item).model_copy(update={field: value})
            with self.subTest(field=field), patch.object(momentum, '_listing_evidence', faulty):
                s, pending = momentum.scan_momentum(self.staged, cutoff=CUTOFF)
                self.assertTrue(s.validation['held'])
                self.assertFalse(s.listings or s.observations or pending or s.verified_rvol20_by_listing)
                self.assertFalse(any(s.metric_counts.values()))

    def test_missing_and_duplicate_do_not_cancel(self):
        for count in (0, 2):
            history = momentum_history.read_momentum_history(self.staged, cutoff=CUTOFF)
            history.listings *= count
            with patch.object(momentum, 'read_momentum_history', return_value=history):
                s = self.scan()
            self.assertEqual(len(s.validation['held']), 1)
            self.assertEqual(s.listing_count, 0)

    def test_no_reference_cannot_release_candidates(self):
        history = momentum_history.read_momentum_history(self.staged, cutoff=CUTOFF)
        history.reference = None
        with patch.object(momentum, 'read_momentum_history', return_value=history):
            s = self.scan()
        self.assertEqual(s.validation['status'], 'Unavailable')
        self.assertFalse(s.listings or s.observations)

    def test_unexpected_history_dates_are_blocked(self):
        history = momentum_history.read_momentum_history(self.staged, cutoff=CUTOFF)
        history.listings[0].prior[0].session_date = str(DAY)
        with patch.object(momentum, 'read_momentum_history', return_value=history):
            s = self.scan()
        self.assertIn('history dates', next(iter(s.validation['held'].values())))

    def test_mover_cannot_reintroduce_failed_stock(self):
        stage = load_staged_session_data(staging_root=self.root, ingest_job='ingest-eod', session_date=str(DAY))
        self.assertTrue(stage.build_market_mover_entries())
        with patch.object(momentum, '_listing_evidence', return_value=None):
            triage = run_discovery_triage(stage, session_date=str(DAY), run_id='synthetic', cutoff=CUTOFF)
        self.assertTrue(triage.momentum_scan.validation['held'])
        self.assertFalse(stage.momentum_by_listing or stage.build_market_mover_entries() or stage.build_baseline_candidates())

    def test_coverage_only_uses_earlier_available_same_mode(self):
        s = self.scan()
        monitor(s, None, 'MORNING_SCAN', CUTOFF)
        self.assertIn('No earlier', s.validation['comparison'])
        h = SimpleNamespace(scan_counts={},freeze_records=[])
        for k, mode, when, day in [
                ('good','MORNING_SCAN','2026-12-17T10:00:00+05:30',self.days[1]),
                ('late','MORNING_SCAN','2027-01-15T08:00:00+05:30',self.days[1]),
                ('other','EVENING_DISCOVERY','2026-12-18T07:30:00+05:30',self.days[1]),
                ('same','MORNING_SCAN','2026-12-18T07:30:00+05:30',DAY)]:
            h.freeze_records.append(SimpleNamespace(artifact_basename=k, verified_at_ist=when))
            h.scan_counts[k] = SimpleNamespace(mode=mode, signal_session=day, listings=3, ma50=3, rvol20=2, delivery_pct=1)
        monitor(s, h, 'MORNING_SCAN', CUTOFF)
        self.assertEqual(s.validation['baseline'], 'good')
        self.assertEqual(s.validation['declines'], {'ma50':[3,1], 'rvol20':[2,1], 'listings':[3,1]})
        self.assertEqual(s.listing_count,1)

    def test_source_action_calculation_detects_omitted_bonus(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / 'staging'
            for day in self.days:
                sample(root/'ingest-eod', day)
            folder, action = sample(root/'ingest-morning', TARGET, morning=True)
            replace(action, action.parent/'fetch_reference_data_summary.json', 'ca_feed',
                    b'needs_manual_review\n', b'needs_manual_review,purpose\n' +
                    f'EXAMPLE,INE001A01026,{self.days[9]},0.5,bonus,False,Bonus 1:1\n'.encode())
            staged = StagedSessionData(str(TARGET), folder)
            s, _ = momentum.scan_momentum(staged, cutoff=CUTOFF)
            self.assertEqual(s.listings[0].ma50, 60)
            with patch.object(momentum_history, '_reconcile_actions', return_value=None):
                wrong, pending = momentum.scan_momentum(staged, cutoff=CUTOFF)
            self.assertIn('ma50', next(iter(wrong.validation['held'].values())))
            self.assertFalse(wrong.listings or pending)

    def test_unmapped_series_has_visible_gap(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)/'staging'
            folder, _ = sample(root/'ingest-eod', DAY)
            name, receipt = [folder / x for x in bundle_paths(DAY,'NSE')[:2]]
            replace(name, receipt, None, b'EXAMPLE,EQ,', b'EXAMPLE,SM,')
            s, _ = momentum.scan_momentum(StagedSessionData(str(DAY), folder), cutoff=CUTOFF)
            self.assertEqual(s.validation['unmatched_symbols_by_series'], {'SM':1})
            self.assertEqual(s.validation['status'], 'Unavailable')

    def test_frozen_counts_require_same_verified_bytes(self):
        from tests.test_frozen_history import Drive, seed
        from titan.schemas.sop_v3_models import JsonFreezeState
        from titan.storage.frozen_history import load_frozen_history, save_final_frozen_summary, sync_frozen_history
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            drive = Drive()
            report = seed(drive, str(DAY), 'TEST')
            report.momentum_scan = self.scan()
            stem = report.freeze_record.artifact_basename
            name = stem + '.json'
            raw = report.model_dump_json().encode()
            drive.upsert_bytes('frozen', name, raw)
            args = dict(client=drive, frozen_folder_id='frozen', frozen_dir=folder, as_of_date=TARGET)
            sync_frozen_history(**args)
            self.assertFalse(load_frozen_history(folder).scan_counts)
            report.freeze_record = report.freeze_record.model_copy(update={
                'json_state': JsonFreezeState.VERIFIED, 'durably_frozen': True,
                'verified_at_ist': '2026-12-18T22:00:00+05:30',
                'json_file_id': 'frozen/' + name, 'json_sha256': sha256(raw).hexdigest()})
            report.momentum_scan.metric_counts['ma50'] = 99
            self.assertTrue(save_final_frozen_summary(drive, folder, report))
            sync_frozen_history(**args)
            counts = load_frozen_history(folder).scan_counts[stem]
            self.assertEqual((counts.mode, counts.ma50, counts.signal_session), ('EVENING_DISCOVERY', 1, DAY))
            drive.upsert_bytes('frozen', name, raw + b' ')
            sync_frozen_history(**args, limit=0)
            self.assertFalse(load_frozen_history(folder).scan_counts)

    def test_ratio_uses_declared_terms(self):
        action = dict(ca_type='bonus', purpose='Bonus 3:2', price_factor='0.4', needs_manual_review='False')
        self.assertEqual(factor(action, True), .4)
        for bad in [dict(price_factor='0.5'), dict(purpose='Scheme Bonus 3:2'), dict(needs_manual_review='True')]:
            self.assertIsNone(factor({**action, **bad}, True))
