"""No network or user data. Synthetic NSE archive and consumer regressions."""
from datetime import date, datetime
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as Obj
import unittest


from titan.common.calendar_gate import IST
from titan.common.nse_sources import corporate_action_source
from titan.pipeline.digest_exporter import _build_market_movers
from titan.pipeline.momentum import _listing_evidence, scan_momentum
from titan.pipeline.momentum_history import read_momentum_history
from titan.pipeline.staged_loader import StagedSessionData
from titan.storage.eod_history import build_eod_bundle, bundle_paths, session_window
from titan.storage.eod_sync import hydrate_eod_history

_BSE_CSV = (
    "TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,XpryDt,"
    "FininstrmActlXpryDt,StrkPric,OptnTp,FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,"
    "LastPric,PrvsClsgPric,UndrlygPric,SttlmPric,OpnIntrst,ChngInOpnIntrst,"
    "TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd,SsnId,NewBrdLotQty,Rmks,Rsvd1,Rsvd2,Rsvd3,Rsvd4\n"
    "2026-12-07,2026-12-07,CM,BSE,STK,500325,INE002A01018,RELIANCE,A,,,,,"
    "Reliance Industries Ltd,1305.0,1320.0,1300.0,1315.0,1315.0,1300.0,,,0,0,"
    "20000,26200000.0,1200,F1,1,,,,,\n"
).encode("utf-8")

DAY = date(2026, 12, 18)
TARGET = date(2026, 12, 21)
CUTOFF = datetime(2026, 12, 21, 8, 30, tzinfo=IST)


class Store:
    root_folder_id = 'drive'

    def __init__(self):
        self.data = {}
        self.reads = []

    def ensure_folder(self, name):
        return name

    def list_files(self, folder):
        return [dict(name=n, id=n) for n in self.data]

    def list_folders(self, folder):
        return []

    def download_bytes(self, name):
        self.reads.append(name)
        return self.data[name]

    def upsert_bytes(self, *args, **kwargs):
        raise AssertionError('unexpected archive write')


def sample(root, day, variant='', morning=False):
    directory = root / str(day)
    directory.mkdir(parents=True, exist_ok=True)
    clock = str(day) + ('T07:00:00+05:30' if morning else 'T19:00:00+05:30')
    names = bundle_paths(day, 'NSE')
    price = ('SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY\n'
             f'EXAMPLE,EQ,{day:%d-%b-%Y},100,100,105,95,100,{4000 if day==DAY else 1000},500\n')
    master = 'SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER\nEXAMPLE,Example Limited,EQ,INE001A01018\n'
    ca = f'reference_data/ca_feed_{day:%d%m%Y}.csv'
    actions = 'symbol,isin,ex_date,price_factor,ca_type,needs_manual_review\n'

    def write(k, data):
        f = directory / k
        f.parent.mkdir(exist_ok=True)
        f.write_text(data, encoding='utf-8')
        return dict(file=f.name, sha256=sha256(f.read_bytes()).hexdigest(), status='ok')

    p = write(names[0], price)
    p['status'] = 'VALIDATED_DATED_CSV'
    write(names[1], json.dumps(dict(finished_at=clock, datasets=[p])))
    a = write(ca, actions)
    a['source_url'] = ('https://www.nseindia.com/api/corporates-corporateActions?index=equities&'
                       'from_date=01-08-2026&to_date=25-12-2026')
    m = write(names[2], master)
    write(names[3], json.dumps(dict(generated_at_ist=clock, fetches=dict(equity_l=m, ca_feed=a))))
    write(names[4], json.dumps(dict(finished_at_ist=clock, test_revision=variant)))
    return directory, directory / ca


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.drive = Store()
        self.staging = self.root / 'work/staging'

    def add(self, day=DAY, pair=True, different=False):
        directory, ca = sample(self.root / 'producer', day)
        name, raw = build_eod_bundle(directory, 'NSE')
        self.drive.data[name] = raw
        if pair:
            if different:
                sample(self.root / 'producer', day, 'changed')
            ca.unlink()
            thin, body = build_eod_bundle(directory, 'NSE')
            self.drive.data[thin] = body
        return name

    def add_bse(self, day):
        d = self.root / 'bse' / str(day)
        price, receipt = [d / f for f in bundle_paths(day, 'BSE')]
        price.parent.mkdir(parents=True)
        payload = _BSE_CSV.replace(b'2026-12-07', str(day).encode())
        price.write_bytes(payload)
        receipt.write_text(json.dumps(dict(finished_at=str(day)+'T20:00:00+05:30',
                                            status='VALIDATED_DOWNLOAD', filename=price.name,
                                            sha256=sha256(payload).hexdigest())))
        name, raw = build_eod_bundle(d, 'BSE')
        self.drive.data[name] = raw

    def test_reserved_capacity(self):
        for i,d in enumerate(session_window(DAY)):
            self.add(d, pair=i<8)
            self.add_bse(d)
        restored = self.run_restore()
        self.assertEqual(restored['restored_by_exchange'], {'NSE':60,'BSE':60})
        self.assertEqual(restored['archive_packages_read'], 128)
        self.assertEqual(restored['twin_reads'], 8)
        self.assertFalse(restored['missing'])

    def run_restore(self, cutoff=CUTOFF):
        return hydrate_eod_history(self.drive, staging_dir=self.staging, signal_session=DAY, cutoff=cutoff)

    def test_twins_and_morning_metrics(self):
        days = session_window(DAY)
        for i, d in enumerate(days):
            self.add(d, pair=i < 8)
        self.assertEqual(len(self.drive.data), 68)
        receipt = self.run_restore()
        self.assertEqual(receipt['restored_by_exchange']['NSE'], 60)
        self.assertEqual(receipt['conflicts'], {})
        self.assertEqual(len(set(self.drive.reads)), len(self.drive.reads))
        self.assertEqual(receipt['archive_packages_read'], 68)
        self.assertTrue((self.root / 'work/eod_history/NSE/2026-12-18/reference_data/ca_feed_18122026.csv').is_file())
        morning, _ = sample(self.staging / 'ingest-morning', TARGET, morning=True)
        restore = dict(job_session_date=str(TARGET), mode='morning', cutoff=CUTOFF.isoformat(), window=receipt)
        (self.root / 'work/eod_history/.restore.json').write_text(json.dumps(restore))
        staged = StagedSessionData(str(TARGET), morning)
        history = read_momentum_history(staged, cutoff=CUTOFF)
        self.assertEqual(len(history.listings), 1, history.gaps[:3])
        evidence = _listing_evidence(history.listings[0])
        self.assertTrue(evidence.adjustment_verified)
        self.assertEqual(evidence.rvol20, 4)
        self.assertEqual(evidence.previous_ma50, 100)
        self.assertEqual(evidence.delivery_pct, 12.5)
        scan, _ = scan_momentum(staged, cutoff=CUTOFF, observed_at=CUTOFF)
        self.assertEqual([scan.metric_counts[k] for k in ('rvol20','ma50','delivery_pct')],[1,1,1])

    def test_two_valid_but_different_receipts_remain_a_conflict(self):
        self.add(different=True)
        self.assertIn('NSE', self.run_restore()['conflicts'][str(DAY)])

    def test_bad_hash_blocks_sibling(self):
        key = self.add()
        self.drive.data[key] = self.drive.data[key][:-5]
        self.assertIn('NSE', self.run_restore()['conflicts'][str(DAY)])
        self.assertFalse((self.root / 'work/eod_history/NSE' / str(DAY)).exists())

    def test_cutoff_prevents_later_copy(self):
        self.add()
        result = self.run_restore(datetime(2026,12,18,18,0,tzinfo=IST))
        self.assertEqual(result['restored_by_exchange']['NSE'],0)
        self.assertFalse(self.drive.reads)

    def test_wrong_host_or_path(self):
        for host in ['www.nseindia.in', 'www.nseindia.com']:
            self.assertTrue(corporate_action_source(f'https://{host}/api/corporates-corporateActions?index=equities'))
        for host in ['www.nseindia.in.invalid', 'x@www.nseindia.in', 'www.nseindia.com:7777']:
            self.assertFalse(corporate_action_source(f'https://{host}/api/corporates-corporateActions?index=equities'))


def mover(symbol, code, close=105., venue='NSE', series='EQ'):
    return Obj(ticker=symbol, exchange=venue, series=series, isin=code, issuer_name=symbol,
               prev_close=100., signal_bar=Obj(close=close,session_date=str(DAY),volume=1000),rvol20=None)


def review(rows, prices=(), evidence=None, access=None):
    staged=Obj(build_market_mover_entries=lambda:rows,nse_equity_rows=prices,bse_equity_rows=[],
               symbol_sector_map={},momentum_by_listing=evidence,access_by_symbol_series=access or {})
    return _build_market_movers(staged)[0]


class MoverTests(unittest.TestCase):
    def test_rights_and_non_equity(self):
        result=review([mover('WCART-RE','INE0Q9620016',series='ST'),
                       mover('NCD','INE911L07147',venue='BSE',series='F'),mover('SME','INE001A01018',series='ST')])
        self.assertEqual(len(result['outside_ordinary_equity']),2)
        self.assertEqual(result['top_gainers'][0]['symbol'],'SME')

    def test_exact_ranking_before_rounding(self):
        result=review([mover('LOWER','INE001A01018',105.001),mover('HIGHER','INE002A01018',105.004)])
        self.assertEqual(result['top_gainers'][0]['symbol'],'HIGHER')

    def test_ambiguous_delivery_or_wrong_series(self):
        e=mover('EXAMPLE','INE001A01018')
        p=Obj(symbol=e.ticker,series='EQ',validation=Obj(is_valid=True),bar=e.signal_bar,
              prev_close=100,delivery_pct=72,turnover_lacs=None)
        rows=review([e],[p,p],access={('EXAMPLE','BE'):'Unavailable'})['top_gainers']
        self.assertIsNone(rows[0]['delivery_pct'])
        self.assertEqual(rows[0]['access_label'],'Unknown')
        self.assertTrue(rows[0]['turnover_is_proxy'])

    def test_source_and_mover_access_are_distinct(self):
        from titan.pipeline.digest_exporter import _access_label_str, _mover_access_label
        source = Obj(label="No known special constraint")
        self.assertEqual(_access_label_str(source), source.label)
        self.assertEqual(_mover_access_label(source), "Unknown")
        self.assertEqual(_mover_access_label(Obj(label="Unavailable")), "Unavailable")
        self.assertEqual(_mover_access_label(Obj(label=source.label, checks_complete=True)), source.label)

    def test_missing_or_ambiguous_identity(self):
        e=mover('SME','NSE:SME',series='SM')
        a={('NSE','SME','SM',v,str(DAY)):Obj(isin=v,close=105.) for v in ('INE001A01018','INE002A01018')}
        self.assertFalse(review([e],evidence=a)['top_gainers'])
        a.popitem()
        self.assertEqual(review([e],evidence=a)['top_gainers'][0]['isin'],'INE001A01018')
        self.assertFalse(review([e])['top_gainers'])
