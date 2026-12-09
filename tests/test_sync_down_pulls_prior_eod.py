from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from titan.pipeline.staged_loader import load_staged_session_data
from titan.storage.gdrive import FOLDER_MIME, GoogleDriveClient, GoogleDriveStateSync

_NSE_CSV = (
    "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,LAST_PRICE,"
    "CLOSE_PRICE,AVG_PRICE,TTL_TRD_QNTY,TURNOVER_LACS,NO_OF_TRADES,DELIV_QTY,DELIV_PER\n"
    "RELIANCE,EQ,07-Dec-2026,1300.0,1305.0,1320.0,1300.0,1315.0,1315.0,1310.0,100000,1310.0,5000,60000,60.0\n"
).encode("utf-8")

_IND_CSV = (
    "Index Name,Index Date,Open Index Value,High Index Value,Low Index Value,"
    "Closing Index Value,Points Change,Change(%)\n"
    "Nifty 50,07-12-2026,25700.0,25800.0,25650.0,25750.0,50.0,0.19\n"
).encode("utf-8")

_BSE_CSV = (
    "TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,XpryDt,"
    "FininstrmActlXpryDt,StrkPric,OptnTp,FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,"
    "LastPric,PrvsClsgPric,UndrlygPric,SttlmPric,OpnIntrst,ChngInOpnIntrst,"
    "TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd,SsnId,NewBrdLotQty,Rmks,Rsvd1,Rsvd2,Rsvd3,Rsvd4\n"
    "2026-12-07,2026-12-07,CM,BSE,STK,500325,INE002A01018,RELIANCE,A,,,,,"
    "Reliance Industries Ltd,1305.0,1320.0,1300.0,1315.0,1315.0,1300.0,,,0,0,"
    "20000,26200000.0,1200,F1,1,,,,,\n"
).encode("utf-8")

_EQUITY_L_CSV = (
    "SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE\n"
    "RELIANCE,Reliance Industries Ltd,EQ,29-NOV-1995,10,1,INE002A01018,10\n"
)


class _FakeHttpResp(dict):
    def __init__(self, status: int, content_len: int) -> None:
        super().__init__({"content-length": str(content_len)})
        self.status = status


class _FakeMediaReq:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload
        self.uri = "https://mock-drive.local/download"
        self.headers: dict[str, str] = {}
        self.http = self

    def execute(self) -> bytes:
        return self._payload

    def request(self, _uri: str, *_args: Any, **_kwargs: Any) -> tuple[_FakeHttpResp, bytes]:
        return _FakeHttpResp(200, len(self._payload)), self._payload


class _FakeExec:
    def __init__(self, result: Any) -> None:
        self._result = result

    def execute(self) -> Any:
        return self._result


class _NestedMockDriveService:
    """Mocks Drive v3 files().list/create/get_media with real parent-folder hierarchy."""

    def __init__(self, *, fail_list_times: int = 0) -> None:
        self.items: dict[str, dict[str, Any]] = {
            "root_id": {"id": "root_id", "name": "TITAN_MOMENTUM_STRATEGY", "mimeType": FOLDER_MIME, "parents": []},
        }
        self.blobs: dict[str, bytes] = {}
        self.downloaded_ids: list[str] = []
        self._counter = 0
        self._fail_list_times = fail_list_times
        self.list_attempts = 0

    def add_folder(self, parent_id: str, name: str) -> str:
        self._counter += 1
        fid = f"fld_{self._counter}"
        self.items[fid] = {"id": fid, "name": name, "mimeType": FOLDER_MIME, "parents": [parent_id]}
        return fid

    def add_file(self, parent_id: str, name: str, data: bytes) -> str:
        self._counter += 1
        fid = f"file_{self._counter}"
        self.items[fid] = {
            "id": fid,
            "name": name,
            "mimeType": "text/csv",
            "parents": [parent_id],
            "webViewLink": f"https://drive.google.com/file/d/{fid}/view",
        }
        self.blobs[fid] = data
        return fid

    def files(self) -> "_NestedMockDriveService":
        return self

    def list(self, q: str = "", **_kwargs: Any) -> _FakeExec:
        self.list_attempts += 1
        if self._fail_list_times > 0:
            self._fail_list_times -= 1
            raise RuntimeError("HTTP 503 Drive backend error")

        m_parent = re.search(r"'([^']+)' in parents", q)
        parent_id = m_parent.group(1) if m_parent else None
        m_name = re.search(r"name = '([^']+)'", q)
        want_name = m_name.group(1) if m_name else None
        want_folder = f"mimeType = '{FOLDER_MIME}'" in q
        want_non_folder = f"mimeType != '{FOLDER_MIME}'" in q

        out: list[dict[str, Any]] = []
        for item in self.items.values():
            if parent_id and parent_id not in item["parents"]:
                continue
            if want_name and item["name"] != want_name:
                continue
            if want_folder and item["mimeType"] != FOLDER_MIME:
                continue
            if want_non_folder and item["mimeType"] == FOLDER_MIME:
                continue
            out.append({k: v for k, v in item.items() if k != "parents"})
        return _FakeExec({"files": out})

    def create(self, body: dict[str, Any], **_kwargs: Any) -> _FakeExec:
        parent_id = (body.get("parents") or ["root_id"])[0]
        fid = self.add_folder(parent_id, body["name"])
        return _FakeExec({"id": fid})

    def get_media(self, fileId: str) -> _FakeMediaReq:
        self.downloaded_ids.append(fileId)
        return _FakeMediaReq(self.blobs[fileId])


def _seed_drive_with_6_eod_sessions() -> _NestedMockDriveService:
    svc = _NestedMockDriveService()
    staging_id = svc.add_folder("root_id", "staging")
    eod_id = svc.add_folder(staging_id, "ingest-eod")
    for dt_str, ddmmyyyy, yyyymmdd in [
        ("2026-12-01", "01122026", "20261201"),
        ("2026-12-02", "02122026", "20261202"),
        ("2026-12-03", "03122026", "20261203"),
        ("2026-12-04", "04122026", "20261204"),
        ("2026-12-05", "05122026", "20261205"),
        ("2026-12-07", "07122026", "20261207"),
    ]:
        day_id = svc.add_folder(eod_id, dt_str)
        nse_id = svc.add_folder(day_id, "nse_market_data")
        bse_id = svc.add_folder(day_id, "bse_bhavcopy")
        bse_data_id = svc.add_folder(day_id, "bse_data")
        ann_id = svc.add_folder(bse_data_id, "announcements")
        rep_id = svc.add_folder(day_id, "nse_reports")
        ref_id = svc.add_folder(day_id, "reference_data")

        svc.add_file(day_id, "ingest_summary.json", b"{}")
        svc.add_file(nse_id, f"sec_bhavdata_full_{ddmmyyyy}.csv", _NSE_CSV)
        svc.add_file(nse_id, f"ind_close_all_{ddmmyyyy}.csv", _IND_CSV)
        svc.add_file(nse_id, "manifest.json", b"{}")
        svc.add_file(bse_id, f"BhavCopy_BSE_CM_0_0_0_{yyyymmdd}_F_0000.csv", _BSE_CSV)
        svc.add_file(bse_id, "manifest.json", b"{}")
        svc.add_file(ref_id, "EQUITY_L.csv", _EQUITY_L_CSV.encode())
        svc.add_file(ref_id, "fetch_reference_data_summary.json", b"{}")
        svc.add_file(bse_id, "navigation_state.json", b"{}")
        svc.add_file(ann_id, "announcements.json", b"[]")
        svc.add_file(rep_id, "security_access_evidence.json", b"{}")
    return svc


def test_sync_down_pulls_prior_eod_files_for_morning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SYNC_EOD_LOOKBACK", "5")
    svc = _seed_drive_with_6_eod_sessions()
    sync = GoogleDriveStateSync(
        GoogleDriveClient(svc, "root_id"),
        ledger_dir=tmp_path / "data_local" / "ledger",
        frozen_dir=tmp_path / "output_local" / "frozen",
        staging_dir=tmp_path / "data_local" / "staging",
    )
    sync.RETRY_BASE_DELAY_SECONDS = 0.0

    dry_res = sync.sync_down(dry_run=True)
    assert dry_res["staging_eod_files"] == 40
    assert not (tmp_path / "data_local" / "staging" / "ingest-eod").exists()

    res = sync.sync_down()
    assert res["staging_eod_files"] == 40

    downloaded_names = {svc.items[fid]["name"] for fid in svc.downloaded_ids}
    assert "sec_bhavdata_full_07122026.csv" in downloaded_names
    assert "ind_close_all_07122026.csv" in downloaded_names
    assert "BhavCopy_BSE_CM_0_0_0_20261207_F_0000.csv" in downloaded_names
    assert "announcements.json" not in downloaded_names
    assert "navigation_state.json" not in downloaded_names
    assert "security_access_evidence.json" not in downloaded_names
    assert "sec_bhavdata_full_01122026.csv" not in downloaded_names

    staging_root = tmp_path / "data_local" / "staging"
    signal_dir = staging_root / "ingest-eod" / "2026-12-07"
    assert all((signal_dir / name).is_file() for name in (
        "nse_market_data/manifest.json", "bse_bhavcopy/manifest.json", "ingest_summary.json",
        "reference_data/EQUITY_L.csv", "reference_data/fetch_reference_data_summary.json",
    ))
    assert (staging_root / "ingest-eod" / "2026-12-07" / "nse_market_data" / "sec_bhavdata_full_07122026.csv").exists()
    assert (staging_root / "ingest-eod" / "2026-12-07" / "nse_market_data" / "ind_close_all_07122026.csv").exists()
    assert (staging_root / "ingest-eod" / "2026-12-07" / "bse_bhavcopy" / "BhavCopy_BSE_CM_0_0_0_20261207_F_0000.csv").exists()

    uploaded = []
    monkeypatch.setattr(sync.client, "upsert_bytes", lambda parent, name, raw, **kw: uploaded.append(name))
    assert sync.sync_up(retention_days=0)["staging_files_pushed"] == 0
    (signal_dir / "ingest_summary.json").write_text('{"status":"CORRECTED"}', encoding="utf-8")
    assert sync.sync_up(retention_days=0)["staging_files_pushed"] == 1
    assert uploaded == ["ingest_summary.json"]

    morn = staging_root / "ingest-morning" / "2026-12-08"
    (morn / "reference_data").mkdir(parents=True)
    (morn / "reference_data" / "EQUITY_L.csv").write_text(_EQUITY_L_CSV, encoding="utf-8")
    (morn / "bse_data" / "announcements").mkdir(parents=True)
    (morn / "bse_data" / "announcements" / "announcements.json").write_text(
        json.dumps([{"SCRIP_CD": "500325", "SLONGNAME": "Reliance Industries Ltd", "NEWSSUB": "Order win"}]),
        encoding="utf-8",
    )

    loaded = load_staged_session_data(
        staging_root=staging_root,
        ingest_job="ingest-morning",
        session_date="2026-12-08",
    )
    assert len(loaded.nse_equity_rows) == 1
    assert len(loaded.bse_equity_rows) == 1
    assert "NIFTY 50" in loaded.indices


def test_sync_down_pulls_only_the_nested_bse_security_master(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    svc = _NestedMockDriveService()
    client = GoogleDriveClient(svc, "root_id")
    bse = client.ensure_path(["staging", "ingest-eod", "2026-12-07", "bse_data"])
    master = svc.add_folder(bse, "security_master")
    data = b"SCRIP_CD,ISIN_NUMBER\n500325,INE002A01018\n"
    target = svc.add_file(master, "security_master.csv", data)
    svc.add_file(master, "security_master_part001.json", b"[]")
    svc.add_file(bse, "security_master.csv", b"wrong folder")
    monkeypatch.setattr(client, "download_bytes", lambda file_id: svc.get_media(file_id).execute())
    sync = GoogleDriveStateSync(
        client, ledger_dir=tmp_path / "ledger", frozen_dir=tmp_path / "frozen", staging_dir=tmp_path / "staging",
    )

    assert sync.sync_down(eod_lookback=1, dry_run=True)["staging_eod_files"] == 1
    assert svc.downloaded_ids == []
    assert sync.sync_down(eod_lookback=1)["staging_eod_files"] == 1
    assert svc.downloaded_ids == [target]
    local = sync.staging_dir / "ingest-eod/2026-12-07/bse_data/security_master/security_master.csv"
    assert local.read_bytes() == data


def test_sync_down_skips_eod_pull_when_lookback_is_zero(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SYNC_EOD_LOOKBACK", raising=False)
    svc = _seed_drive_with_6_eod_sessions()
    sync = GoogleDriveStateSync(
        GoogleDriveClient(svc, "root_id"),
        ledger_dir=tmp_path / "z_ledger",
        frozen_dir=tmp_path / "z_frozen",
        staging_dir=tmp_path / "z_staging",
    )
    res = sync.sync_down()
    assert res.get("staging_eod_files", 0) == 0
    assert svc.downloaded_ids == []
    assert not (tmp_path / "z_staging" / "ingest-eod").exists()


def test_sync_down_handles_missing_and_partial_eod_gracefully(tmp_path: Path) -> None:
    svc_empty = _NestedMockDriveService()
    sync_empty = GoogleDriveStateSync(
        GoogleDriveClient(svc_empty, "root_id"),
        ledger_dir=tmp_path / "e_ledger",
        frozen_dir=tmp_path / "e_frozen",
        staging_dir=tmp_path / "e_staging",
    )
    sync_empty.RETRY_BASE_DELAY_SECONDS = 0.0
    assert sync_empty.sync_down(eod_lookback=5)["staging_eod_files"] == 0

    svc_partial = _NestedMockDriveService()
    staging_id = svc_partial.add_folder("root_id", "staging")
    eod_id = svc_partial.add_folder(staging_id, "ingest-eod")
    day_id = svc_partial.add_folder(eod_id, "2026-12-07")
    nse_id = svc_partial.add_folder(day_id, "nse_market_data")
    svc_partial.add_file(nse_id, "sec_bhavdata_full_07122026.csv", _NSE_CSV)

    sync_partial = GoogleDriveStateSync(
        GoogleDriveClient(svc_partial, "root_id"),
        ledger_dir=tmp_path / "p_ledger",
        frozen_dir=tmp_path / "p_frozen",
        staging_dir=tmp_path / "p_staging",
    )
    sync_partial.RETRY_BASE_DELAY_SECONDS = 0.0
    assert sync_partial.sync_down(eod_lookback=5)["staging_eod_files"] == 1


def test_sync_down_retries_and_raises_fail_closed_on_drive_api_error(tmp_path: Path) -> None:
    svc_fail = _NestedMockDriveService(fail_list_times=10)
    sync_fail = GoogleDriveStateSync(
        GoogleDriveClient(svc_fail, "root_id"),
        ledger_dir=tmp_path / "f_ledger",
        frozen_dir=tmp_path / "f_frozen",
        staging_dir=tmp_path / "f_staging",
    )
    sync_fail.RETRY_BASE_DELAY_SECONDS = 0.0

    with pytest.raises(RuntimeError, match="HTTP 503"):
        sync_fail.sync_down(eod_lookback=5, dry_run=True)
    assert svc_fail.list_attempts == 3
