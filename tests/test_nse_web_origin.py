"""NSE web migration must not change the archive host or trust arbitrary redirects."""
from datetime import datetime
from hashlib import sha256
import json
from unittest.mock import MagicMock

import pytest

from titan.ingest.announcements import nse_index
from titan.ingest.filing_bodies import document_url, download
from titan.ingest.market_recovery import sources
from titan.ingest.nse_reports import PAGE
from titan.ingest.reference_data import NSE_HEADERS
from titan.storage.eod_history import _check_ca

NOW = datetime.fromisoformat("2026-12-15T21:04:08+05:30")


def test_nse_live_index_uses_direct_india_origin_and_retains_archive_hosts(tmp_path):
    calls = []
    def fetch(url, limit):
        calls.append(url)
        return json.dumps([dict(seq_id="123", symbol="ABC", an_dt="15-Dec-2026 20:14:28",
                                attchmntFile="https://nsearchives.nseindia.in/corporate/ABC.pdf")]).encode()

    receipt, jobs = nse_index(tmp_path, NOW.replace(hour=0), NOW.replace(hour=22), fetch, lambda: NOW)
    assert calls == [receipt["source_url"]] == [
        "https://www.nseindia.in/api/corporate-announcements?index=equities&from_date=15-12-2026&to_date=15-12-2026"]
    assert receipt["admitted"] == len(jobs) == 1
    assert receipt["status"] == "Partial"
    assert PAGE == "https://www.nseindia.in/all-reports"
    assert NSE_HEADERS["Referer"] == "https://www.nseindia.in/"
    assert sources(NOW.date())["indices"].startswith("https://nsearchives.nseindia.com/")


def test_disclosure_fetch_never_follows_arbitrary_redirects():
    session = MagicMock()
    session.get.return_value.__enter__.return_value.status_code = 301
    with pytest.raises(ValueError, match="HTTP 301"):
        download(session, "https://www.nseindia.in/api/corporate-announcements", 1000)
    assert session.get.call_count == 1
    assert session.get.call_args.kwargs["allow_redirects"] is False


@pytest.mark.parametrize("host,valid", [
    ("www.nseindia.in", True), ("www.nseindia.com", True),
    ("www.nseindia.in.example.org", False), ("user@www.nseindia.in", False),
    ("www.nseindia.in:8443", False),
])
def test_exact_legacy_and_current_hosts_for_ca_and_disclosure_receipts(host, valid):
    data = b"symbol,isin,ex_date,price_factor,ca_type,needs_manual_review\n"
    url = f"https://{host}/api/corporates-corporateActions?index=equities&from_date=01-12-2026&to_date=15-12-2026"
    record = dict(source_url=url, status="ok", file="ca.csv", sha256=sha256(data).hexdigest())
    reference = {"fetches": {"ca_feed": record}}
    pdf = f"https://{host}/corporate/ABC.pdf"
    assert document_url("NSE", pdf) == (pdf if valid else None)
    if valid:
        _check_ca(reference, "ca.csv", data)
    else:
        with pytest.raises(ValueError, match="Unexpected corporate-action source"):
            _check_ca(reference, "ca.csv", data)
