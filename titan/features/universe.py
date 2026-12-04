from __future__ import annotations

import hashlib
import re
from typing import Literal
from pydantic import BaseModel

from titan.schemas.sop_v3_models import SecurityIdentifier

NSE_ORDINARY_SERIES = {"EQ", "BE", "BZ", "SM", "ST"}
NSE_SME_SERIES = {"SM", "ST"}
NSE_RESTRICTED_SERIES = {"BE", "BZ", "ST"}

BSE_ORDINARY_GROUPS = {"A", "B", "T", "X", "XT", "Z", "ZP", "M", "MT", "MS"}
BSE_SME_GROUPS = {"M", "MT", "MS"}
BSE_RESTRICTED_GROUPS = {"T", "XT", "Z", "ZP", "MT"}

ISIN_PATTERN = re.compile(r"^INE[A-Z0-9]{9}$")


def is_ordinary_equity(
    *,
    exchange: Literal["NSE", "BSE"],
    series: str,
    isin: str,
    instrument_type: str = "EQUITY",
) -> bool:
    """
    SOP-05: Filter strictly to listed Indian ordinary equities.
    Excludes ETFs, Mutual Funds (INF*), Sovereign Gold Bonds (IN00*), NCDs/Debt, Warrants, REITs/InvITs.
    """
    clean_isin = isin.strip().upper()
    clean_series = series.strip().upper()
    clean_type = instrument_type.strip().upper()

    if not ISIN_PATTERN.match(clean_isin):
        return False

    if clean_type not in {"EQUITY", "EQ", "ORDINARY", ""}:
        return False

    if exchange == "NSE":
        return clean_series in NSE_ORDINARY_SERIES
    if exchange == "BSE":
        return clean_series in BSE_ORDINARY_GROUPS
    return False


def classify_equity_segment(
    *,
    exchange: Literal["NSE", "BSE"],
    series: str,
    has_nse_listing: bool,
    has_bse_listing: bool,
    sessions_listed: int | None = None,
    is_restricted: bool = False,
) -> Literal["Mainboard", "SME", "RecentListing", "BSEOnly", "Restricted"]:
    """
    SOP-05: Preserve SME, recent listings (<20 sessions), BSE-only, and restricted securities
    instead of silently dropping them from the universe.
    """
    clean_series = series.strip().upper()

    if is_restricted:
        return "Restricted"
    if exchange == "NSE" and clean_series in NSE_RESTRICTED_SERIES:
        return "Restricted"
    if exchange == "BSE" and clean_series in BSE_RESTRICTED_GROUPS:
        return "Restricted"

    if exchange == "NSE" and clean_series in NSE_SME_SERIES:
        return "SME"
    if exchange == "BSE" and clean_series in BSE_SME_GROUPS:
        return "SME"

    if sessions_listed is not None and 0 <= sessions_listed < 20:
        return "RecentListing"

    if exchange == "BSE" and has_bse_listing and not has_nse_listing:
        return "BSEOnly"

    return "Mainboard"


class ExchangeListingRecord(BaseModel):
    """Exchange-specific listing record; keeps NSE and BSE prices/volumes strictly separate."""

    security: SecurityIdentifier
    sessions_listed: int | None = None
    is_sme: bool = False
    is_restricted: bool = False
    is_bse_only: bool = False
    is_recent_listing: bool = False
    close_price: float | None = None
    volume: int | None = None


class UniverseRegistry:
    """
    SOP-05: Canonical issuer/ISIN entity resolver that deduplicates issuers across NSE/BSE
    while strictly preserving exchange-specific prices and segments.
    """

    def __init__(self) -> None:
        self._by_listing_key: dict[tuple[str, str, str], ExchangeListingRecord] = {}
        self._by_isin: dict[str, list[ExchangeListingRecord]] = {}

    def register_listing(
        self,
        *,
        issuer_name: str,
        exchange: Literal["NSE", "BSE"],
        ticker: str,
        series: str,
        isin: str,
        has_nse_listing: bool,
        has_bse_listing: bool,
        sessions_listed: int | None = None,
        is_restricted: bool = False,
        instrument_type: str = "EQUITY",
        close_price: float | None = None,
        volume: int | None = None,
    ) -> ExchangeListingRecord | None:
        clean_isin = isin.strip().upper()
        clean_ticker = ticker.strip().upper()
        clean_series = series.strip().upper()

        if not is_ordinary_equity(
            exchange=exchange,
            series=clean_series,
            isin=clean_isin,
            instrument_type=instrument_type,
        ):
            return None

        segment = classify_equity_segment(
            exchange=exchange,
            series=clean_series,
            has_nse_listing=has_nse_listing,
            has_bse_listing=has_bse_listing,
            sessions_listed=sessions_listed,
            is_restricted=is_restricted,
        )

        sec_id = SecurityIdentifier(
            issuer_name=issuer_name.strip(),
            exchange=exchange,
            ticker=clean_ticker,
            series=clean_series,
            isin=clean_isin,
            segment=segment,
        )

        record = ExchangeListingRecord(
            security=sec_id,
            sessions_listed=sessions_listed,
            is_sme=(
                (exchange == "NSE" and clean_series in NSE_SME_SERIES)
                or (exchange == "BSE" and clean_series in BSE_SME_GROUPS)
            ),
            is_restricted=(segment == "Restricted" or is_restricted),
            is_bse_only=(exchange == "BSE" and has_bse_listing and not has_nse_listing),
            is_recent_listing=(sessions_listed is not None and 0 <= sessions_listed < 20),
            close_price=close_price,
            volume=volume,
        )

        listing_key = (exchange, clean_ticker, clean_series)
        self._by_listing_key[listing_key] = record

        existing = [
            r
            for r in self._by_isin.get(clean_isin, [])
            if (r.security.exchange, r.security.ticker, r.security.series) != listing_key
        ]
        existing.append(record)
        self._by_isin[clean_isin] = existing
        return record

    def get_listings_for_isin(self, isin: str) -> list[ExchangeListingRecord]:
        return list(self._by_isin.get(isin.strip().upper(), []))

    def get_exchange_record(
        self, isin: str, exchange: Literal["NSE", "BSE"]
    ) -> ExchangeListingRecord | None:
        """Return strictly the requested exchange's listing record (never mixes NSE/BSE prices)."""
        for rec in self._by_isin.get(isin.strip().upper(), []):
            if rec.security.exchange == exchange:
                return rec
        return None

    def unique_issuer_count(self) -> int:
        return len(self._by_isin)


def compute_release_lineage_id(
    *,
    isin: str,
    event_date: str,
    normalized_subject: str,
) -> str:
    """
    SOP-05: Repeated copies of one release collapse into one lineage ID.
    """
    canon_subject = re.sub(r"\s+", " ", normalized_subject.strip().lower())
    payload = f"{isin.strip().upper()}|{event_date.strip()}|{canon_subject}"
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16].upper()
    return f"LIN-{digest}"


class UnverifiedLead(BaseModel):
    """
    SOP-05: Prior AI reports and user observations are leads requiring primary verification,
    never independent market evidence.
    """

    lead_id: str
    lead_origin: Literal["PriorAIReport", "UserObservation"]
    isin: str
    summary: str
    requires_primary_verification: Literal[True] = True
    is_independent_market_evidence: Literal[False] = False
