"""Exercise public controls on a local, synthetic page. No live exchange calls."""
from datetime import datetime, timedelta
import json
import os
from pathlib import Path

import pytest

from titan.common.industry import encode
from titan.common import industry_reference as rules
from titan.ingest import bse_industry as collector, industry_export as x, industry_watch
from titan.ingest.industry_membership import membership

NOW = datetime.fromisoformat("2026-12-16T19:00:00+05:30")
CAP = "List of Scrips - Cement \nAs on 16 Dec 2026 | 04:00 PM"
KEY = "IN010203001"
NAME = "Cement & Cement Products"
TAX = {KEY: ["IN01", "Commodities", "IN0102", "Construction Materials", "IN010203", NAME, KEY, NAME]}
TAG = KEY+"_2026-12-16"
INDUSTRY = x.DIRECTORY.removesuffix("list")+"?page="+KEY+"&scripname=Cement%20"
URL = x.WATCH+"?page="+KEY+"&scripname=Cement%20"
ROWS = [["510111", "AA", "16 Dec 2026 | 4:00 PM"],["510112","BB","14 Dec 2026"]]
RAW = (b"\xef\xbb\xbfIndustry View\r\nSecurity Code,Security Name,LTP,% Chg,Date\r\n"
       b"510112,BB,1,0,14 Dec 2026\r\n510111,AA,2,0,16 Dec 2026 | 4:00 PM\r\n")


@pytest.fixture(autouse=True)
def reference(monkeypatch):
    for target in (x, collector, rules, industry_watch):
        monkeypatch.setattr(target, "HIERARCHY", x.digest(encode(TAX)))


def example(**changes):
    p = dict(taxonomy=TAX, code=KEY, label=NAME, industry_url=INDUSTRY, list_url=URL,
             caption=CAP, rows=ROWS, observed=NOW, raw=RAW)
    return x.checked_report(**{**p, **changes})


def test_native_reorder_earlier_trade_ampersand_and_date():
    e = example()
    assert e["meta"]["file"] == TAG+".csv" and e["meta"]["file_sha256"] == x.digest(RAW)
    assert e["rows"][1][2] == "14 Dec 2026"
    assert "file_sha256" not in example(raw=None)["meta"]


@pytest.mark.parametrize("changes", [
    dict(list_url=URL.replace("Cement", "Banks")),
    dict(caption=CAP.replace("Cement","Bank")),
    dict(industry_url=INDUSTRY.replace("https:", "http:")),
    dict(list_url=URL.replace("bseindia.com","bseindia.com.invalid")),
    dict(list_url=URL+"&page="+KEY),dict(list_url=URL.replace(KEY,"IN010101001")),
    dict(raw=RAW.replace(b"510112",b"510111")),dict(raw=RAW.replace(b"510112",b"510113")),
    dict(raw=RAW.replace(b"BB",b"CC")),dict(raw=RAW.replace(b"14 Dec",b"17 Dec")),
    dict(raw=b"<html>download failed</html>"),dict(raw=b""), dict(raw=RAW.rsplit(b"510111",1)[0]),
    dict(raw=RAW+b"123456,AB\n"),dict(raw=RAW.replace(b"Security Name",b"X")),
    dict(observed=NOW-timedelta(hours=4)), dict(rows=ROWS+ROWS),dict(rows=[],raw=None),
    dict(raw=None, rows=[["510111","AA","17 Dec 2026"]]),
])
def test_mixed_or_unavailable_fails_closed(changes):
    with pytest.raises(ValueError):
        example(**changes)


def test_immutable_proof_and_actual_availability(tmp_path):
    collector.save(tmp_path,example(),CAP,RAW)
    assert x.read_checked(tmp_path,TAG,TAX,NOW)==example()
    with pytest.raises(ValueError):
        x.read_checked(tmp_path,TAG,TAX,NOW-timedelta(seconds=1))
    with pytest.raises(FileExistsError):
        collector.save(tmp_path,example(),CAP,RAW)
    raw=tmp_path/(TAG+".csv")
    raw.write_bytes(RAW.replace(b"AA",b"ZZ"))
    with pytest.raises(ValueError):
        x.read_checked(tmp_path,TAG,TAX,NOW)


def test_header_does_not_match_an_unexpected_shape():
    with pytest.raises(ValueError):
        x.parse_export(b"Security Code,Security Code,Security Name,Date\n511111,511111,A,2026-12-16")


def test_path_must_be_local(tmp_path):
    with pytest.raises(ValueError):
        x.read_checked(tmp_path,"../"+TAG,TAX,NOW)


def test_wrong_taxonomy_early():
    with pytest.raises(ValueError):
        collector.collect(None,{},[KEY],Path("unused"))


def test_directory_navigation_download_and_denial(tmp_path):
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        bundled = list(Path(os.getenv("PLAYWRIGHT_BROWSERS_PATH", "~/.cache/ms-playwright")).expanduser().glob("chromium_headless_shell-*/**/headless_shell"))
        executable = str(bundled[0]) if len(bundled)==1 else p.chromium.executable_path
        if not Path(executable).exists():
            pytest.skip("Chromium needed for local UI fixture")
        browser = p.chromium.launch(headless=True,executable_path=executable)
        class Local:
            fail = False
            requests = []
            def new_context(self, **options):
                c = browser.new_context(**options)
                def route(r):
                    self.requests.append(r.request.url)
                    if self.fail:
                        r.fulfill(status=403,content_type="text/html",body="Denied")
                        return
                    pages={
                        x.DIRECTORY:f'<a href="{INDUSTRY}" target="_blank">Cement</a>',
                        INDUSTRY:f'<select><option value="{KEY}">Cement &amp; Cement Products</option></select>'
                                 f'<a href="{URL}">View all</a>',
                        URL:f'<div style="white-space:pre">{CAP}</div><table><thead><tr><th>Security Code</th>'
                            '<th>Security Name</th><th>LTP</th><th>Chg</th><th>Date</th></tr></thead><tbody>'+
                            "".join(f"<tr><td>{s}</td><td>{name}</td><td>1</td><td>0</td><td>{d}</td></tr>"
                                    for s,name,d in ROWS)+'</tbody></table><a href="/mock.csv">'
                            '<i title="Download">Export</i></a>'}
                    if r.request.url.endswith("/mock.csv"):
                        r.fulfill(body=RAW,content_type="text/csv",headers={"Content-Disposition":
                            'attachment; filename="IndustryView16Dec2026.csv"'})
                    else:
                        r.fulfill(body=pages.get(r.request.url,""),content_type="text/html")
                c.route("**/*",route)
                return c
        local=Local()
        assert collector.collect(local,TAX,[KEY],tmp_path,clock=lambda:NOW)=={KEY:"Matched"}
        assert collector.collect(local,TAX,[KEY],tmp_path,clock=lambda:NOW)=={KEY:"Cached"}
        assert len([u for u in local.requests if u.endswith("/mock.csv")]) == 1
        local.fail=True
        local.requests.clear()
        with pytest.raises(PermissionError):
            collector.collect(local,TAX,[KEY],tmp_path,clock=lambda:NOW)
        assert local.requests == [x.DIRECTORY]
        assert json.loads((tmp_path/"collection.jsonl").read_text().splitlines()[-1])["denial"]==[403]
        browser.close()


def test_only_confirmed_listing_joins_and_no_lookahead():
    isin = "INE002A01018"
    master = dict(SCRIP_CD="510111", Issuer_Name="Example", scrip_id="AA",
                  ISIN_NUMBER=isin, GROUP="A", Segment="Equity", Status="Active")
    universe = {isin: {"BSE_Scrip_Code":"510111"}}
    result, = membership([example()], TAX, {"2026-12-15":[master]}, universe, NOW)
    assert result["matches"] == [[1, isin, "2026-12-16", x.digest(encode([KEY,"510111","aa","2026-12-16"]))]]
    assert sum(result["exclusions"].values()) == 1
    for day, row in (("2026-12-17", master), ("2026-12-15", dict(master, scrip_id="CC"))):
        blocked, = membership([example()], TAX, {day:[row]}, universe, NOW)
        assert blocked["matches"] == [] and sum(blocked["exclusions"].values()) == 2
    with pytest.raises(ValueError):
        membership([example(), example()], TAX, {"2026-12-15":[master]}, universe, NOW)
