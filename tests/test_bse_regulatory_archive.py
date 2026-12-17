"""BSE SCRIP transport and report-edition checks with no exchange access."""
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from zipfile import ZipFile

import pytest
from playwright.sync_api import Error

from titan.ingest import bse_data as b

DAY = "2026-12-17"
URL = b.ROOT + "/downloads/Help/file/scrip.zip"
EQ = "BSE_EQ_SCRIP_17122026.csv"
REG = "REG_IND171226.csv"
REG1 = "REG1_IND171226.csv"
BAN = "BannedSecurities_17122026.csv"
REFERENCE = "ScripCode,GSM,ESM,Status\n500113,100,100,A\n"
BAN_HEADER = "Date,ISIN,Scrip Code\n"


def tables():
    return {
        EQ: "FinInstrmId,ISIN\n500113,INE114A01011\n", REG1: REFERENCE, REG: REFERENCE,
        BAN: BAN_HEADER + "17/12/2026,INE114A01011,500113\n",
        "INDEX18122026.csv": "IndexCode,IndexID\n1,SENSEX\n",
        "SYSBAS_181226.csv": "2026-12-17,0,79\n",
    }


def archive(d):
    data = BytesIO()
    with ZipFile(data, "w") as z:
        for name, payload in d.items():
            z.writestr("SCRIP/" + name, payload)
    return data.getvalue()


@pytest.fixture
def collect(tmp_path):
    def run(d, urls=(URL,), redirected=False, blocked=False, target=DAY):
        context, pg = MagicMock(), MagicMock()
        pg.url = b.ROOT + "/members/index.aspx"
        pg.goto.side_effect = Error("net::ERR_ABORTED") if not blocked else None
        pg.goto.return_value = SimpleNamespace(status=403)
        event = pg.expect_download.return_value.__enter__.return_value.value
        event.url = URL + "?wrong" if redirected else URL
        event.failure.return_value = None
        f = tmp_path / "original"
        f.write_bytes(archive(d) if isinstance(d, dict) else d)
        event.path.return_value = f
        snap = {"links": [{"text": "SCRIP.ZIP", "url": u} for u in urls]}
        result = {}
        with patch.object(b, "snapshot_page", return_value=snap):
            b.adapt(context, pg, "regulatory_files", target, tmp_path,
                    [{"url": b.ROOT + "/script", "file": "unrelated.json", "capture_error": "Not JSON"}], result)
        context.request.get.assert_not_called()
        assert pg.goto.call_count == int(URL in urls)
        if URL in urls:
            pg.expect_download.assert_called_once()
            pg.goto.assert_called_once_with(URL, referer=pg.url, wait_until="commit", timeout=30000)
        return result
    return run


def test_one_native_download_and_dated_rows(collect):
    d = tables()
    r = collect(d, (URL, URL))
    assert r["record_dates_match"] and r["status"] == "VALIDATED_DATED_RECORDS"
    assert len(r["exports"]) == 4 and len(r["archive_members"]) == len(d)
    assert r["trading_access"] == "Unknown"
    assert r["downloads"][0]["method"] == "browser_download"
    assert "http_status" not in r["downloads"][0]


def rejected(r):
    assert r["status"] == "PARTIAL" and not r["exports"]
    assert not r["record_dates_match"] and r["trading_access"] == "Unknown"
    assert r["download_errors"] or r["publication_gap"]


@pytest.mark.parametrize("urls", [(), ("https://invalid.example/scrip.zip",),
                                  (b.ROOT + "/wrong/scrip.zip",)])
def test_published_link_required(collect, urls):
    r = collect(tables(), urls)
    rejected(r)
    assert not r["downloads"]


@pytest.mark.parametrize("options", [{"blocked": True}, {"redirected": True}])
def test_no_fallback(collect, options):
    rejected(collect(tables(), **options))


@pytest.mark.parametrize("bad", [b"<html>denied", b"PKnot-a-zip", b""])
def test_invalid_transport(collect, bad):
    rejected(collect(bad))


@pytest.mark.parametrize("member", [REG, REG1, EQ, BAN])
def test_incomplete_archive(collect, member):
    d = tables()
    del d[member]
    rejected(collect(d))


@pytest.mark.parametrize("member", [REG, REG1, EQ, BAN])
def test_wrong_edition(collect, member, tmp_path):
    d = tables()
    d[member.replace("17", "15")] = d.pop(member)
    r = collect(d)
    rejected(r)
    assert r["downloads"] and not list(tmp_path.glob("*_records*"))


def test_prior_evening_pattern(collect):
    r = collect(tables(), target="2026-12-18")
    rejected(r)
    assert not r["archive_members"]


def test_header_only_ban_list(collect):
    r = collect({**tables(), BAN: BAN_HEADER})
    assert r["status"] == "VALIDATED_DATED_RECORDS"
    assert len(r["exports"]) == 3 and r["empty_members"][0]["rows"] == 0


@pytest.mark.parametrize("name,value", [
    (BAN, "Date,ISIN\n"), (BAN, BAN_HEADER + "15-12-2026,INE114A01011,500113"),
    (REG1, REFERENCE + "500113,100,100,A\n"), (REG, REFERENCE.splitlines()[0]),
    (REG, "ScripCode,GSM,ESM,Status,Effective_Date\n500113,100,100,A,2026-12-18"),
    (EQ, "FinInstrmId,ISIN\n500113\n"), (EQ, "FinInstrmId,ISIN,ISIN\n500113,x,x\n"),
    ("REG1_IND161226.csv", REFERENCE), ("sub/REG_IND171226.csv", REFERENCE),
    ("../test.txt", "extra"), (REG, "ScripCode,GSM,ESM,Status\n500113,100,,A\n")])
def test_bad_member(collect, name, value):
    rejected(collect({**tables(), name: value}))


def test_error_drops_call_log():
    with patch.object(b, "download_dated_report", side_effect=ValueError("bad header\ncookie: sample")):
        r = {}
        b.collect_regulatory(None, None, {"links": [{"text": "", "url": URL}]}, DAY, r)
        assert r["download_errors"][0]["error"] == "bad header"
