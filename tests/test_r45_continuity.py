"""Offline continuity experiment, synthetic prices and dated receipts only."""
from unittest.mock import patch
from titan.pipeline import momentum_history as history_module
from test_r44_restore import (CUTOFF, DAY, TARGET, StagedSessionData, TemporaryDirectory,
                             Path, sample, session_window, json, date, bundle_paths,
                             sha256, scan_momentum, unittest)
SPECIAL = date(2026,11,8)
AFTER = date(2026,11,9)


def alter(path, receipt, old, new, late=False, invalid=False):
    raw = path.read_bytes()
    assert old in raw
    path.write_bytes(raw.replace(old, new))
    meta = json.loads(receipt.read_bytes())
    ref = meta['datasets'][0] if 'datasets' in meta else meta['fetches']['equity_l']
    if not invalid:
        ref['sha256'] = sha256(path.read_bytes()).hexdigest()
    if late:
        meta['finished_at'] = '2026-12-21T08:31:00+05:30'
    receipt.write_text(json.dumps(meta))


def simulate(mode):
    with TemporaryDirectory() as tmp:
        stage = Path(tmp) / 'staging'
        raw = stage / 'ingest-eod'
        for day in session_window(DAY):
            folder, _ = sample(raw, day)
            if day == AFTER and mode != 'direct':
                path, receipt = [folder / p for p in bundle_paths(day,'NSE')[:2]]
                alter(path, receipt, b',100,100,105,', b',103,100,105,')
        if mode not in ('direct','missing'):
            folder,_ = sample((Path(tmp)/'support') if mode in ('packaged','packed_late') else raw, SPECIAL)
            path, receipt, master, evidence = [folder / p for p in bundle_paths(SPECIAL,'NSE')[:4]]
            prior = b'99' if mode == 'wrong_first' else b'100'
            close = b'101' if mode == 'wrong_final' else b'103'
            alter(path, receipt, b',100,100,105,95,100,1000,500',
                  b','+prior+b',100,105,95,'+close+b',900000,500', mode in ('late','packed_late'), mode=='corrupt')
            if mode == 'wrong_isin':
                alter(master, evidence, b'INE001A01018', b'INE002A01018')
        morning, _ = sample(stage / 'ingest-morning', TARGET, morning=True)
        with patch.object(history_module, "_CONTINUITY_ROOT", Path(tmp)/"support"):
            scan,_ = scan_momentum(StagedSessionData(str(TARGET),morning), cutoff=CUTOFF,observed_at=CUTOFF)
        row, = scan.listings
        return dict(mode=mode, ma50=row.ma50, rvol20=row.rvol20, prior=row.prior_sessions,
                    previous_ma50=row.previous_ma50, range50=row.prior_high_50d,
                    mismatch=[s for s in scan.gaps if 'previous-close' in s])


class Continuity(unittest.TestCase):
    def test_ordinary(self):
        self.assertEqual(simulate('direct')['ma50'], 100)

    def test_full_price_chain(self):
        x = simulate('verified')
        self.assertEqual((x['ma50'],x['previous_ma50'],x['range50'],x['rvol20'],x['prior']),
                         (100,100,105,4,50))

    def check_hold(self, mode):
        x = simulate(mode)
        self.assertIsNone(x['ma50'])
        self.assertEqual(x['rvol20'],4)
        self.assertTrue(any('2026-11-06 to 2026-11-09 NSE' in y for y in x['mismatch']))

    def test_packaged_evidence(self):
        self.assertEqual(simulate('packaged')['ma50'], 100)
        self.check_hold('packed_late')

    def test_missing(self): self.check_hold('missing')
    def test_first_close(self): self.check_hold('wrong_first')
    def test_final_close(self): self.check_hold('wrong_final')
    def test_identity(self): self.check_hold('wrong_isin')
    def test_hash(self): self.check_hold('corrupt')
    def test_after_cutoff(self): self.check_hold('late')


class ActionCoverage(unittest.TestCase):
    def read_actions(self, fault=''):
        from titan.pipeline.momentum_history import _bse_actions, MomentumHistory
        from types import SimpleNamespace
        with TemporaryDirectory() as tmp:
            stage=Path(tmp)
            folder=stage/'bse_data/corporate_actions'
            folder.mkdir(parents=True)
            data=b'scrip_code,exdate,Purpose\n545000,20261110,Bonus\n545001,20261001,Split\n545002,20261224,Right\n'
            (folder/'corporate_actions.csv').write_bytes(data)
            url=('https://api.bseindia.com/BseIndiaAPI/api/DefaultData/w?scripcode=&Fdate=20250901'
                 '&Purposecode=&TDate=20270120&ddlcategorys=E&ddlindustrys=&segment=0&strSearch=S')
            if fault=='filter':
                url+='&scripcode=545000'
            if fault=='scope':
                url=url.replace('20250901','20261201')
            file=dict(file='corporate_actions.csv',sha256=sha256(data).hexdigest() if fault!='hash' else 'bad')
            stamp='2026-12-21T08:31:00+05:30' if fault=='late' else '2026-12-21T08:01:00+05:30'
            req=dict(http_status=200,retrieved_at=stamp,url=url)
            exp=dict(files=[file],rows=3 if fault!='rows' else 4,source_url=url)
            rec=dict(dataset='corporate_actions',requests=[req],exports=[exp],finished_at=stamp,
                     window_dates_match=True,status='VALIDATED_DATED_RECORDS',requested_report_date=str(TARGET))
            run=dict(date_tag=str(TARGET),steps=dict(bse_data=dict(manifest=dict(datasets=[rec]))))
            (stage/'ingest_summary.json').write_text(json.dumps(run))
            staged=SimpleNamespace(staging_dir=stage,session_date=str(TARGET))
            return _bse_actions(staged,DAY,CUTOFF,MomentumHistory(str(DAY)))

    def test_action_inside_window_only(self):
        self.assertEqual(self.read_actions()[1], {'545000'})

    def test_bad_coverage_never_confers_verification(self):
        for fault in ('scope','hash','rows','late','filter'):
            with self.subTest(fault=fault),self.assertRaises(ValueError):
                self.read_actions(fault)


class ChangedIdentity(unittest.TestCase):
    def reconcile(self, source='INE001A01018', factor=.4, purpose='Bonus 3:2', listed=False, duplicate=False):
        from collections import defaultdict
        report = history_module.MomentumHistory(str(DAY))
        current = 'INE001A01026'
        events = defaultdict(list)
        if duplicate:
            events[current].append((DAY, factor))
        master = {current}
        if listed:
            master.add(source)
        history_module._reconcile_actions(
            events, {'EXAMPLE':[(source,DAY,factor,purpose)]},
            {('NSE','EXAMPLE','EQ',current):None}, master, report)
        return events[current]

    def test_old_ordinary_bonus(self):
        self.assertEqual(self.reconcile(),[(DAY,.4)])

    def test_changed_security_cannot_borrow_unproven_factor(self):
        for kw in [dict(source='INE002A01018'),dict(source='INE001A02018'),
                   dict(factor=.5),dict(purpose='Rights 3:2'),dict(listed=True),
                   dict(purpose='Bonus 3:2 and other issue'),dict(duplicate=True),
                   dict(purpose='Special Dividend', factor=None)]:
            with self.subTest(kw=kw):
                self.assertIn((DAY,None),self.reconcile(**kw))

    def test_same_isin_never_duplicated(self):
        self.assertEqual(self.reconcile(source='INE001A01026'),[])
