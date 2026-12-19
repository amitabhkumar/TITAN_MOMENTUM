"""Pure SOP V3 identities. Feed original exchange values before enrichment.

The v1 hash contract excludes scan clocks, row positions and retrieval metadata.
Raw artifact checksums belong to provenance and are independent of these IDs.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from unicodedata import normalize


def _text(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("A non-blank source identifier is required")
    return normalize("NFC", value.strip())


def _canonical(value: object) -> object:
    if isinstance(value, str):
        return normalize("NFC", value)
    if isinstance(value, Mapping):
        result = {}
        for key, item in value.items():
            if not isinstance(key, str) or normalize("NFC", key) in result:
                raise ValueError("Expected distinct string keys after NFC normalization")
            result[normalize("NFC", key)] = _canonical(item)
        return result
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    if value is None or isinstance(value, (bool, int)):
        return value
    raise TypeError("Supply exact numeric evidence as canonical decimal text, never floats")


def _id(domain: str, *parts: object) -> str:
    payload = _canonical(("titan.identity.v1", domain, *parts))
    wire = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(wire.encode("utf-8")).hexdigest()


def _session(value: str | date) -> str:
    if type(value) is date:
        return value.isoformat()
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("Expected a YYYY-MM-DD trading session")
    return value


def _scrip(value: object) -> str:
    code = str(value) if type(value) is int else _text(value)
    if not re.fullmatch(r"[0-9]{6}", code):
        raise ValueError("Expected the original six-digit BSE scrip code")
    return code


def listing_id(exchange: str, anchor: str | int, series: str | None) -> str:
    """Use the original BSE code or NSE instrument anchor and explicit series.

    A null series only anchors unresolved evidence. No ISIN or segment is inferred.
    Keep the original anchor on replay, even after subsequent enrichment.
    """
    venue = _text(exchange).upper()
    if venue not in ("BSE", "NSE"):
        raise ValueError("Unknown exchange")
    key = _scrip(anchor) if venue == "BSE" else _text(anchor).upper()
    if key.startswith("NSE:"):
        raise ValueError("A synthetic ISIN cannot identify a listing")
    return _id("listing", venue, key, None if series is None else _text(series).upper())


@dataclass(frozen=True)
class EventIdentity:
    source_identity: str
    lineage_id: str
    event_id: str
    version_id: str
    supersedes_version_id: str | None = None
    scrip_code: str | None = None


def _event(source: str, evidence: object, *, part: str = "primary",
           scrip: str | None = None, parent: EventIdentity | None = None,
           distinct: bool = False) -> EventIdentity:
    lineage = parent.lineage_id if parent else _id("lineage", source)
    event = (parent.event_id if parent and not distinct
             else _id("event", lineage, source, _text(part)))
    version = _id("version", event, source, evidence)
    previous = None
    if parent and event == parent.event_id:
        if distinct:
            raise ValueError("A distinct event needs a different source or part")
        if version == parent.version_id:
            return parent
        previous = parent.version_id
    return EventIdentity(source, lineage, event, version, previous, scrip)


def bse_disclosure(row: Mapping[str, object], *, part: str = "primary",
                   parent: EventIdentity | None = None, distinct: bool = False,
                   body_sha256: str | None = None) -> EventIdentity:
    """Pass a parent only for a verified link. Distinct premises share lineage only."""
    code = _scrip(row.get("SCRIP_CD"))
    source = _id("source", "BSE", code, _text(row.get("NEWSID")))
    if parent and parent.scrip_code != code:
        raise ValueError("The parent must belong to the same BSE scrip")
    if body_sha256 is not None and not re.fullmatch("[0-9a-f]{64}", body_sha256):
        raise ValueError("Invalid disclosure body SHA-256")
    # Whitelist exchange evidence so RN, TotalPageCnt and scan fields never churn versions.
    fields = ("NEWSSUB", "HEADLINE", "MORE", "CATEGORYNAME", "SUBCATNAME",
              "ANNOUNCEMENT_TYPE", "CRITICALNEWS", "News_submission_dt", "DissemDT",
              "NEWS_DT", "DT_TM", "ATTACHMENTNAME", "AUDIO_VIDEO_FILE", "FILESTATUS")
    evidence = {key: row.get(key) for key in fields}
    return _event(source, (evidence, body_sha256), scrip=code, part=part,
                  parent=parent, distinct=distinct)


def _number(value: str | int | Decimal) -> str:
    if not isinstance(value, (str, int, Decimal)) or isinstance(value, bool):
        raise TypeError("NSE values require exact decimal input")
    raw = format(value, "f") if isinstance(value, Decimal) else str(value).strip()
    if not re.fullmatch(r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+|[0-9]{1,2}(?:,[0-9]{2})+,[0-9]{3})(?:\.[0-9]+)?", raw):
        raise ValueError("Invalid numeric value or grouping")
    number = Decimal(raw.replace(",", ""))
    if number <= 0:
        raise ValueError("NSE quantities and prices must be positive")
    exact = format(number, "f")
    return exact.rstrip("0").rstrip(".") if "." in exact else exact


@dataclass(frozen=True)
class NseDeal:
    trade_date: date | str
    deal_type: str
    symbol: str
    client_name: str
    side: str
    quantity: str | int | Decimal
    trade_price: str | int | Decimal
    source_record: str | None = None
    security_name: str = ""
    remarks: str = ""


def nse_deals(rows: Iterable[NseDeal], *, venue: str = "NSE") -> list[EventIdentity]:
    """One official file per call. Preserve row alignment and duplicate multiplicity.

    Anonymous identical rows are indistinguishable. Only their ID multiset is
    meaningful. A supplied exchange record key must never be a CSV row offset.
    """
    if venue not in ("BSE", "NSE"):
        raise ValueError("Unknown deal venue")
    copies: Counter[str] = Counter()
    identities = []
    for row in rows:
        kind = _text(row.deal_type).upper().removesuffix("_DEALS")
        side = _text(row.side).upper()
        quantity = _number(row.quantity)
        if kind not in ("BULK", "BLOCK") or side not in ("BUY", "SELL") or "." in quantity:
            raise ValueError("Expected a bulk/block deal, BUY/SELL and integral quantity")
        facts = (_session(row.trade_date), kind, _text(row.symbol).upper(),
                 _text(row.client_name), side, quantity, _number(row.trade_price))
        detail = (row.security_name.strip(), row.remarks.strip())
        if row.source_record is None:
            fingerprint = _id(venue.lower()+"-row", facts, detail)
            discriminator = ("anonymous", fingerprint, copies[fingerprint])
            copies[fingerprint] += 1
        else:
            discriminator = ("official", _text(row.source_record))
        source = _id("source", venue, facts, discriminator)
        identities.append(_event(source, (facts, detail)))
    return identities


def technical_signal(listing: str, session: str | date, triggers: Iterable[str],
                     evidence: Mapping[str, object], *, family: str = "momentum") -> EventIdentity:
    """All triggers for one listing, session and observation family form one event."""
    source = _id("source", "technical", _text(listing), _session(session), _text(family))
    return _event(source, (_keys(triggers), evidence))


def _keys(values: Iterable[str]) -> list[str]:
    if isinstance(values, str):
        raise TypeError("Expected a collection of keys")
    keys = sorted({_text(value) for value in values})
    if not keys:
        raise ValueError("At least one key is required")
    return keys


def candidate_id(listing: str, event_ids: Iterable[str], case_key: str) -> str:
    return _id("candidate", _text(listing), _keys(event_ids), _text(case_key))


def decision_id(ledger_id: str, candidate: str, reviewed_thesis_key: str) -> str:
    """Only a reviewed thesis in a specific ledger has a decision identity."""
    return _id("decision", _text(ledger_id), _text(candidate), _text(reviewed_thesis_key))

def nse_disclosure(row: Mapping[str, object], *, body_sha256: str | None = None) -> EventIdentity:
    """Exchange-assigned sequence and issuer anchor remain independent of enrichment."""
    seq = _text(str(row.get("seq_id") or row.get("seqId") or ""))
    symbol = _text(row.get("symbol")).upper()
    source = _id("source", "NSE", symbol, seq)
    if body_sha256 is not None and not re.fullmatch("[0-9a-f]{64}", body_sha256):
        raise ValueError("Invalid attachment checksum")
    fields = {name: str(row.get(name) or "") for name in
              ("isin", "desc", "attchmntText", "attchmntFile", "an_dt", "sort_date", "dissemDT")}
    return _event(source, (fields, body_sha256))
