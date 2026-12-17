"""Tests for non-EQ quote joins and display-only business notes."""
from datetime import datetime, timedelta
import pytest

from titan.common.industry import profile
from titan.common.industry_reconciliation import digest, review_records

NOW = datetime.fromisoformat("2026-12-16T23:00:00+05:30")
KEY = "INE431F01018"
NAME = "The Peria Karamalai Tea & Produce Company Limited"
URL = "https://www.nseindia.in/get-quote/equity/PKTEA/The-Peria-Karamalai-Tea-%26-Produce-Company-Limited"
DOC = "https://nsearchives.nseindia.com/corporate/ixbrl/INTEGRATED_FILING_INDAS_184093_08082026124505_iXBRL_WEB.html"
TAX = ["IN04", "Fast Moving Consumer Goods", "IN0401", "Fast Moving Consumer Goods",
       "IN040101", "Agricultural Food & other Products", "T", "Tea & Coffee"]
CELLS = [["Industry Classification"], ["Macro-Economic Sector", TAX[1]], ["Sector", TAX[3]],
         ["Industry", TAX[5]], ["Basic Industry", TAX[7]]]


def quote_case():
    title = f'- heading "{NAME}" [level=1]'
    q = dict(code="PKTEA", isin=KEY, venue="NSE", name=NAME, url=URL, heading=title, series='- text: "Series: BE"',
             fields=["- generic: PKTEA"], obs=dict(identity=[], cells=[CELLS], url=URL))
    row = {"SERIES": "BE", "SYMBOL": "PKTEA", "ISIN NUMBER": KEY, "NAME OF COMPANY": NAME}
    masters = [dict(date=f"2026-12-{i}", row=row.copy(), file_sha256=str(i)*32) for i in (14, 15, 16)]
    return dict(quote=q, quote_observed=NOW.isoformat(), filing=dict(url=DOC, isin=KEY, name=NAME.upper(),
                code="PKTEA"), series="BE", observed=NOW.isoformat(), masters=masters, type="NSE filing", basic_code="T")


def packet(record, state="Missing", key=KEY):
    items = {key: record}
    return dict(available=NOW.isoformat(), rows={key: dict(state=state)}, taxonomy={"T": TAX},
                review=dict(version=1, items=items, sha256=digest(items)))


def test_nse_join_preserves_missing_quote_identity():
    record = quote_case()
    ref = packet(record)
    a, notes = review_records(ref, NOW)
    assert not notes and a[KEY]["basic_industry"] == "Tea & Coffee"
    assert a[KEY]["corroboration_url"] == DOC
    assert record["quote"]["obs"]["identity"] == []
    assert review_records(ref, NOW+timedelta(days=91)) == ({}, {})
    assert review_records({}, NOW) == ({}, {})
    with pytest.raises(ValueError):
        review_records(ref, NOW-timedelta(seconds=1))


@pytest.mark.parametrize("field", ["filing", "venue", "code", "series", "heading", "date", "digest", "future",
                                   "taxonomy", "domain", "master", "profile", "identity", "proof"])
def test_inconsistent_evidence_is_rejected(field):
    item = quote_case()
    if field == "filing":
        item["filing"]["isin"] = "INE117A01022"
    if field == "venue":
        item["quote"]["venue"] = "BSE"
    if field == "code":
        item["filing"]["code"] = "TEA"
    if field == "series":
        item["masters"][2]["row"]["SERIES"] = "EQ"
    if field == "heading":
        item["quote"]["heading"] = "wrong"
    if field == "date":
        item["masters"][0]["date"] = "2026-12-15"
    if field == "digest":
        item["masters"][1]["file_sha256"] = item["masters"][0]["file_sha256"]
    if field == "future":
        item["observed"] = (NOW+timedelta(hours=1)).isoformat()
    if field == "taxonomy":
        item["quote"]["obs"]["cells"] = [CELLS[:-1]+[["Basic Industry", "Coffee"]]]
    if field == "domain":
        item["filing"]["url"] = DOC.replace("nseindia.com", "nseindia.com.example")
    if field == "master":
        item["masters"].pop()
    if field == "identity":
        item["quote"]["obs"]["identity"] = ["Wrong identifier"]
    ref = packet(item, "Conflict" if field == "profile" else "Missing")
    if field == "proof":
        ref["review"]["sha256"] = "1"*64
    with pytest.raises(ValueError):
        review_records(ref, NOW)


def test_exchange_dispute_is_never_an_automatic_assignment():
    isin = "INE814H01029"
    common = ["IN11","Utilities","IN1101","Power","IN110101","Power"]
    profiles = {}
    taxonomy = {}
    for venue, code, identity, path, basic in [
        ("NSE", "ADANIPOWER", f"Adani Power Limited ({isin})",
         "https://www.nseindia.in/get-quote/equity/ADANIPOWER/Adani-Power-Limited", "Power Generation"),
        ("BSE", "533096", f"(ADANIPOWER | 533096 | {isin})",
         "https://www.bseindia.com/stock-share-price/adani-power-ltd/adanipower/533096/", "Integrated Power Utilities")
    ]:
        label = "Macro-Economic Indicator" if venue=="BSE" else "Macro-Economic Sector"
        cells = [[f"Company ({code})"],[label,"Utilities"],["Sector","Power"],["Industry","Power"],["Basic Industry",basic]]
        r = profile(venue,code,isin,path,identity,cells,NOW)
        profiles[venue] = dict(record=r,sha256=digest(r),basic_code=venue)
        taxonomy[venue] = common+[venue,basic]
    rec = dict(profiles=profiles,observed=NOW.isoformat(),type="Business review",
               business="Generation",basis="Reported segment",limitation="Standalone only",evidence=[DOC])
    ref = packet(rec,"Conflict",isin)
    ref["taxonomy"] = taxonomy
    active, notes = review_records(ref,NOW)
    assert active == {} and notes[isin]["automatic_peer_eligible"] is False
    assert set(notes[isin]["exchange_basic_codes"]) == {"NSE", "BSE"}
    assert notes[isin]["shared_for_review"] == dict(macro="Utilities", sector="Power", industry="Power")
    assert review_records(ref,NOW+timedelta(days=91)) == ({},{})
    profiles["BSE"]["record"]["isin"] = KEY
    profiles["BSE"]["sha256"] = digest(profiles["BSE"]["record"])
    ref["review"]["sha256"] = digest(ref["review"]["items"])
    with pytest.raises(ValueError):
        review_records(ref,NOW)
