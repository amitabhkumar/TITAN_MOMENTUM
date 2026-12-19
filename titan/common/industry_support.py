"""Cross-check BSE memberships with separately dated portfolio disclosures.

This can establish sector and industry context. A portfolio industry label
does not certify a basic industry or nominate a peer.
"""
from datetime import date, timedelta
from hashlib import sha256
import re
from urllib.parse import urlsplit

from titan.common.calendar_gate import IST
from titan.common.industry import encode, sector_name
from titan.common.industry_reference import normalize, require, timestamp


def digest(value):
    return sha256(encode(value)).hexdigest()


def check_support(reference):
    packet = reference.get("portfolio")
    if packet is None:
        return
    require(isinstance(packet, dict) and packet.get("version") == 1, "Unknown portfolio evidence")
    received = timestamp(packet["observed"])
    published = timestamp(reference["available"])
    asof = date.fromisoformat(packet["as_of"])
    require(received <= published and asof <= received.astimezone(IST).date(), "Future portfolio")
    u = urlsplit(packet["url"])
    require(u.scheme == "https" and u.netloc == "www.motilaloswalmf.com"
            and u.path.startswith("/content/dam/motilal-mf/downloads/mf/month-end-portfolio/")
            and u.path.endswith(".xlsx") and not u.query and not u.fragment, "Unexpected portfolio source")
    entries = packet["records"]
    require(isinstance(entries, dict) and entries and packet["count"] == len(entries)
            and digest(entries) == packet["records_sha256"]
            and re.fullmatch("[0-9a-f]{64}", packet["file_sha256"]), "Invalid disclosure receipt")
    used = set()
    for isin, item in entries.items():
        row = reference["rows"].get(isin, {})
        require(row.get("state") == "Provisional" and item["watch_sha256"] == row["source_sha256"],
                "Different listing or source")
        label = item["industry"]
        require(label.strip() and normalize(label) == normalize(reference["taxonomy"][row["basic_code"]][5]),
                "Non-matching industry")
        cells = item["cells"]
        require(isinstance(cells, list) and cells, "No portfolio cell")
        for cell in cells:
            require(re.fullmatch(r"[A-Za-z0-9]+![A-Z]+[1-9]\d*", cell) and cell not in used,
                    "Ambiguous portfolio cell")
            used.add(cell)


def supported_levels(reference, isin, cutoff):
    packet = reference.get("portfolio")
    if not packet or isin not in packet["records"]:
        return None
    row = reference["rows"][isin]
    asof = date.fromisoformat(packet["as_of"])
    observed = max(timestamp(packet["observed"]), timestamp(row["observed"]))
    if observed > cutoff or asof < cutoff.astimezone(IST).date() - timedelta(days=90):
        return None
    path = reference["taxonomy"][row["basic_code"]]
    item = packet["records"][isin]
    return dict(macro=path[1], sector=sector_name(path[3]), industry=path[5],
                classification_state="Industry corroborated", source="BSE Industry Watch and portfolio disclosure",
                observed=observed.isoformat(), url=row["url"], locator=row["locator"],
                source_sha256=row["source_sha256"], corroboration_url=packet["url"],
                corroboration_as_of=packet["as_of"], corroboration_cells=item["cells"],
                corroboration_sha256=packet["file_sha256"])


def attach_support(reference, receipt, extracts):
    """Use an exact-ISIN, single-label match. Keep other leads in the audit only."""
    require(receipt["sha256"] == extracts["sha256"], "Portfolio receipt mismatch")
    records = {}
    for isin, row in reference["rows"].items():
        if row["state"] != "Provisional":
            continue
        choices = extracts["issuer_labels"].get(isin, {})
        if len(choices) != 1:
            continue
        label, cells = next(iter(choices.items()))
        path = reference["taxonomy"][row["basic_code"]]
        if normalize(label) == normalize(path[5]):
            records[isin] = dict(industry=label, cells=cells, watch_sha256=row["source_sha256"])
    packet = dict(version=1, observed=receipt["at"], as_of=extracts["fund_as_of"],
                  url=receipt["url"], file_sha256=receipt["sha256"], records=records,
                  records_sha256=digest(records), count=len(records))
    check_support(dict(reference, portfolio=packet))
    reference["portfolio"] = packet
