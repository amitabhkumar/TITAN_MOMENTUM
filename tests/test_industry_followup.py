"""Offline issuer classification and eligibility tests. No live network access."""
from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest

from titan.common import industry_reference as ref
from titan.common.industry import MASTER, profile, resolve
from titan.common.industry_support import attach_support, digest
from titan.ingest.industry_profiles_offline import refresh
from titan.pipeline.issuer_context import context, observations


NOW = datetime.fromisoformat("2026-12-16T21:00:00+05:30")
ABB = "INE117A01022"
KEY = "IN070203001"
URL = "https://www.bseindia.com/stock-share-price/abb-india-ltd/abb/500002/"
TITLE = f"(ABB | 500002 | {ABB} | SDD Non-Compliant | Details of Compliance Officer )"
CELLS = [["Industry Classification of ABB India Ltd(500002)"], ["Macro-Economic Indicator", ":Industrials"],
         ["Sector", ":Capital Goods"], ["Industry", ":Electrical Equipment"], ["Basic Industry", ":Equipment"]]
LISTINGS = {("BSE", "500002", ABB)}


def test_visible_nse_identity_and_tooltip_within_deadline():
    from titan.ingest.issuer_profiles import read_page
    url = "https://www.nseindia.in/get-quote/equity/ABB/ABB-India-Limited"
    page = Mock(url=url)
    page.goto.return_value.status = 200
    title = f"ABB India Limited ({ABB})"
    page.get_by_text.return_value.inner_text.return_value = title
    table = page.locator.return_value.filter.return_value
    table.locator.return_value.evaluate_all.return_value = [
        ["Industry Classification"], ["Macro-Economic Sector", "Industrials"], *CELLS[2:]]
    record = read_page(page, "NSE", "ABB", ABB, url, lambda: NOW, NOW+timedelta(seconds=14))
    assert record["identity"] == title and record["sector"] == "Capital Goods"
    page.locator.assert_any_call('span[title="More information about Industry Classification"]:visible')
    page.locator.return_value.click.assert_called_once_with(timeout=14000)


@pytest.fixture
def seed(monkeypatch):
    taxonomy = {KEY: ["IN07", "Industrials", "IN0702", "Capital Goods", "IN070203", "Electrical Equipment",
                      KEY, "Equipment"]}
    monkeypatch.setattr(ref, "HIERARCHY", digest(taxonomy))
    rows = {ABB: dict(state="Provisional", basic_code=KEY, scrip="500002", url=ref.WATCH+"?page="+KEY,
                      locator="4", observed=NOW.isoformat(), source_sha256="6"*64)}
    reference = dict(version=1, available=NOW.isoformat(), taxonomy=taxonomy, sheets={}, reports={},
                     rows=rows, count=1, rows_sha256=digest(rows))
    obj = dict(session=str(NOW.date()), version=1, profiles={}, last_attempt={}, gaps=[], reference=reference)
    return dict(snapshot=obj, receipt=dict(file=MASTER, completed=NOW.isoformat(), status="Partial", sha256=digest(obj)))


def batch(identity=TITLE):
    return [dict(observed=NOW.isoformat(), items=[dict(venue="BSE", code="500002", isin=ABB,
                    obs=dict(identity=[identity], url=URL, cells=[CELLS]))])]


def crosscheck():
    receipt = dict(sha256="0"*64, at=NOW.isoformat(),
        url="https://www.motilaloswalmf.com/content/dam/motilal-mf/downloads/mf/month-end-portfolio/2026/nov.xlsx")
    extract = dict(sha256=receipt["sha256"], fund_as_of="2026-11-30",
                   issuer_labels={ABB: {"Electrical Equipment": ["YO19!D133"]}})
    return receipt, extract


def test_notice_is_preserved_and_not_a_permission(seed):
    result, matched, errors, _ = refresh(seed, batch(), LISTINGS, NOW)
    record = matched[ABB][0]
    assert record["record"]["identity"] == TITLE and record["basic_code"] == KEY and not errors
    info = resolve(result["snapshot"], NOW)[0][ABB]
    assert context(info)["profile_notice"] == "SDD Non-Compliant" and "access" not in info
    assert "basic_industry" in info and not seed["snapshot"]["profiles"]


@pytest.mark.parametrize("identity", [TITLE.replace("500002", "500003"), TITLE.replace(ABB, ABB+"1"),
    TITLE.replace("SDD Non-Compliant", "Unknown"), TITLE + TITLE, TITLE.replace("ABB |", "ABB | 500002 | X |")])
def test_malformed_or_conflicting_identity_rejected(identity):
    with pytest.raises(ValueError):
        profile("BSE", "500002", ABB, URL, identity, CELLS, NOW)


def test_historical_only_cannot_create_current_eligibility(seed):
    result, hits, _, _ = refresh(seed, batch(), LISTINGS, NOW, historical={ABB})
    assert hits and ABB not in resolve(result["snapshot"], NOW)[0]


def test_no_listing_or_future_observation(seed):
    result, _, errors, _ = refresh(seed, batch(), set(), NOW)
    assert errors and not result["snapshot"]["profiles"]
    entry = batch()
    entry[0]["observed"] = (NOW + timedelta(seconds=1)).isoformat()
    with pytest.raises(ValueError, match="Future"):
        refresh(seed, entry, LISTINGS, NOW)


def test_conflicting_exchange_is_held(seed):
    obj = seed["snapshot"]
    row = obj["reference"]["rows"][ABB]
    row.clear()
    row.update(state="Conflict")
    obj["reference"]["rows_sha256"] = digest(obj["reference"]["rows"])
    seed["receipt"]["sha256"] = digest(obj)
    result, _, _, changes = refresh(seed, batch(), LISTINGS, NOW)
    assert changes[ABB] == "Conflict" and ABB in resolve(result["snapshot"], NOW)[1]


def test_portfolio_support_does_not_select_a_basic_industry(seed):
    result, _, _, _ = refresh(seed, [], LISTINGS, NOW, support=crosscheck())
    obj = result["snapshot"]
    info = resolve(obj, NOW)[0][ABB]
    assert info["industry"] == "Electrical Equipment" and "basic_industry" not in info
    assert context(info)["corroboration_cells"] == ["YO19!D133"]
    assert ABB not in resolve(obj, NOW+timedelta(days=77))[0]
    with pytest.raises(ValueError, match="Future reference"):
        resolve(obj, NOW-timedelta(seconds=1))


@pytest.mark.parametrize("field", ["label", "digest", "time", "cell", "file"])
def test_bad_packet_fails_closed(seed, field):
    r = seed["snapshot"]["reference"]
    attach_support(r, *crosscheck())
    packet = r["portfolio"]
    entry = packet["records"][ABB]
    if field == "label":
        entry["industry"] = "Power"
    if field == "digest":
        entry["watch_sha256"] = "5"*64
    if field == "time":
        packet["as_of"] = "2027-01-01"
    if field == "cell":
        entry["cells"].append(entry["cells"][0])
    if field == "file":
        packet["url"] = "https://invalid.example/other.xlsx"
    packet["records_sha256"] = digest(packet["records"])
    with pytest.raises(ValueError):
        ref.checked(r, NOW)


def test_provisional_detail_is_separate_and_expires(seed):
    r = seed["snapshot"]["reference"]
    item = observations(r, {}, set(), NOW)[ABB]
    assert item["basic_code"] == KEY and not item["eligible_for_peer_selection"]
    assert not observations(r, {}, {ABB}, NOW)
    assert not observations(r, {}, set(), NOW+timedelta(days=91))
    assert not observations(r, {ABB: {"basic_industry":"Equipment"}}, set(), NOW)


def test_nse_media_punctuation_only():
    from titan.common.industry import sector_name
    assert sector_name("Media Entertainment & Publication") == "Media, Entertainment & Publication"
    with pytest.raises(ValueError):
        sector_name("Entertainment")


def test_missing_labels_cannot_override_explicit_evidence(seed):
    r = seed["snapshot"]["reference"]
    receipt, extract = crosscheck()
    extract["issuer_labels"][ABB]["Power"] = ["YO42!D990"]
    with pytest.raises(ValueError):
        attach_support(r, receipt, extract)
    assert "portfolio" not in r
