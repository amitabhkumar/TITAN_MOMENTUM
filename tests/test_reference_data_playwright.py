from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from titan.ingest import reference_data as ref_mod


class _FakePlaywrightApiResp:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    def body(self) -> bytes:
        return self._body


class _FakePlaywrightRequest:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []

    def get(self, url: str, *, headers: dict[str, str], timeout: int) -> _FakePlaywrightApiResp:
        self.calls.append((url, dict(headers)))
        if "EQUITY_L.csv" in url:
            csv_bytes = (
                b"SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE\n"
                b"RELIANCE,Reliance Industries Ltd,EQ,29-NOV-1995,10,1,INE002A01018,10\n"
            )
            return _FakePlaywrightApiResp(200, csv_bytes)
        if "/content/indices/" in url or url in {
            "https://www.niftyindices.com/IndexConstituent/ind_niftyfinancelist.csv",
            "https://www.niftyindices.com/IndexConstituent/ind_nifty_privatebanklist.csv",
        }:
            return _FakePlaywrightApiResp(200, b"Company Name,Industry,Symbol,Series,ISIN Code\nReliance,Energy,RELIANCE,EQ,INE002A01018\n")
        if "/api/etf" in url:
            return _FakePlaywrightApiResp(200, b'{"data": [{"symbol": "NIFTYBEES", "assets": "NIFTY 50", "meta": {"companyName": "Nippon ETF"}}]}')
        if "/api/corporates-corporateActions" in url:
            return _FakePlaywrightApiResp(
                200,
                b'[{"symbol": "RELIANCE", "isin": "INE002A01018", "exDate": "08-Dec-2026", "subject": "Bonus 1:1"}]',
            )
        return _FakePlaywrightApiResp(404, b"not found")


class _FakePlaywrightContext:
    def __init__(self) -> None:
        self.request = _FakePlaywrightRequest()


def test_reference_data_uses_playwright_session_and_preserves_native_ua(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_ctx = _FakePlaywrightContext()

    @contextmanager
    def _fake_live_session() -> Any:
        yield ref_mod._PlaywrightContextSession(fake_ctx)

    monkeypatch.setattr(ref_mod, "_open_live_nse_session", _fake_live_session)

    res = ref_mod.run_reference_data_ingest(
        now_ist=datetime(2026, 12, 7, 21, 0, tzinfo=ref_mod.IST),
        output_dir=tmp_path / "reference_data",
    )
    assert res["status"] == "COMPLETE"
    assert len(fake_ctx.request.calls) == 21  # EQUITY_L + 18 sector indices + ETF + CA
    for _url, hdrs in fake_ctx.request.calls:
        assert "user-agent" not in {k.lower() for k in hdrs}
