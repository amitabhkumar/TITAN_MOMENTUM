"""TITAN MOMENTUM SOP V3.0 (Rev 1) — Staged Exchange Data Loader (Phase 4).

Reads validated CSV/JSON artifacts staged by `ingest-*` jobs under
`data_local/staging/<ingest_job>/<session_date>/` and hydrates typed SOP V3.0
objects for evening/morning discovery, post-market H1-H5 reconciliation,
and Top-20 missed-mover recall.
"""
from __future__ import annotations
import logging
import re
logger = logging.getLogger(__name__)

import csv
import datetime as dt
import io
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from zipfile import BadZipFile

from titan.features.universe import UniverseRegistry
from titan.ingest.bse_bhavcopy import (
    BseUdiffEquityRow,
    parse_bse_udiff_bhavcopy,
    populate_universe_from_bse_bhavcopy,
)
from titan.ingest.nse_access import reconciled_record_to_access_status
from titan.ingest.nse_deals import NseDealRow, parse_nse_deals_csv
from titan.ingest.nse_market_data import (
    NseEquityDeliveryRow,
    NseIndexCloseRow,
    parse_equity_delivery_csv,
    parse_indices_close_csv,
)
from titan.ingest.reference_data import populate_universe_from_equity_l
from titan.outcomes.recall import MarketMoverEntry
from titan.pipeline.weekly import PreCutoffBaselineCandidate
from titan.schemas.momentum import MomentumEvidence
from titan.schemas.sop_v3_models import AccessStatus, MarketAndSectorContext, PeerReturnWindow, SecurityIdentifier


@dataclass
class StagedSessionData:
    """Hydrated exchange data bundle for a single session date."""

    session_date: str
    staging_dir: Path
    universe: UniverseRegistry = field(default_factory=UniverseRegistry)
    nse_equity_rows: list[NseEquityDeliveryRow] = field(default_factory=list)
    bse_equity_rows: list[BseUdiffEquityRow] = field(default_factory=list)
    indices: dict[str, NseIndexCloseRow] = field(default_factory=dict)
    symbol_sector_map: dict[str, str] = field(default_factory=dict)
    etf_symbols: set[str] = field(default_factory=set)
    access_by_symbol_series: dict[tuple[str, str], AccessStatus] = field(default_factory=dict)
    nse_deals: list[NseDealRow] = field(default_factory=list)
    bse_announcements: list[dict[str, Any]] = field(default_factory=list)
    ca_events: list[dict[str, str]] = field(default_factory=list)
    loaded_sources: list[str] = field(default_factory=list)
    bse_announcement_listings: dict[str, SecurityIdentifier | None] = field(default_factory=dict)
    # Exact exchange listing and signal session, including series changes and cross-listings.
    momentum_by_listing: dict[tuple[str, str, str, str, str], MomentumEvidence] = field(default_factory=dict)

    price_load_errors: list[str] = field(default_factory=list)

    def nse_row_by_symbol(self) -> dict[str, NseEquityDeliveryRow]:
        """Prefer EQ series when a symbol has multiple series in sec_bhavdata_full."""
        out: dict[str, NseEquityDeliveryRow] = {}
        for row in self.nse_equity_rows:
            if row.symbol not in out or row.series == "EQ":
                out[row.symbol] = row
        return out

    def bse_row_by_isin(self) -> dict[str, BseUdiffEquityRow]:
        out: dict[str, BseUdiffEquityRow] = {}
        for row in self.bse_equity_rows:
            if row.isin and row.isin not in out:
                out[row.isin] = row
        return out

    def build_market_context(self, sector_name: str = "Broad Market") -> MarketAndSectorContext:
        """Build SOP-08 MarketAndSectorContext from staged ind_close_all_*.csv."""
        nifty50 = self.indices.get("NIFTY 50")
        midcap = self.indices.get("NIFTY MIDCAP 100") or self.indices.get("NIFTY MIDCAP 150")
        smallcap = self.indices.get("NIFTY SMALLCAP 100") or self.indices.get("NIFTY SMALLCAP 250")
        vix = self.indices.get("INDIA VIX")
        sec = self.indices.get(sector_name.upper())

        adv = sum(
            1
            for r in self.nse_equity_rows
            if r.validation.is_valid and r.prev_close and r.bar.close and r.bar.close > r.prev_close
        )
        dec = sum(
            1
            for r in self.nse_equity_rows
            if r.validation.is_valid and r.prev_close and r.bar.close and r.bar.close < r.prev_close
        )
        breadth = f"NSE Advances={adv}, Declines={dec}" if (adv or dec) else "Unavailable"
        vol_summary = (
            f"India VIX {vix.close_value:.2f} ({vix.change_pct:+.2f}%)"
            if vix and vix.change_pct is not None
            else (f"India VIX {vix.close_value:.2f}" if vix else "Unavailable")
        )

        return MarketAndSectorContext(
            nifty50_ret_1d_pct=nifty50.change_pct if nifty50 else None,
            midcap_index_name=midcap.index_name if midcap else "Nifty Midcap 100",
            midcap_ret_1d_pct=midcap.change_pct if midcap else None,
            smallcap_index_name=smallcap.index_name if smallcap else "Nifty Smallcap 100",
            smallcap_ret_1d_pct=smallcap.change_pct if smallcap else None,
            breadth_summary=breadth,
            volatility_summary=vol_summary,
            sector_name=sec.index_name if sec else sector_name,
            sector_ret_1d_pct=sec.change_pct if sec else None,
            peers=[
                PeerReturnWindow(
                    peer_ticker=r.symbol,
                    status="Available",
                    ret_1d_pct=round(((r.bar.close - r.prev_close) / r.prev_close) * 100.0, 2),
                )
                for r in self.nse_equity_rows
                if r.validation.is_valid
                and r.prev_close
                and r.prev_close > 0
                and r.bar.close is not None
                and self.symbol_sector_map.get(r.symbol, "").upper() == sector_name.upper()
            ][:3] or [PeerReturnWindow(peer_ticker="UNAVAILABLE", status="Missing")],
            company_vs_sector_explanation="Hydrated from official NSE ind_close_all.",
        )

    def build_market_mover_entries(self) -> list[MarketMoverEntry]:
        """
        Build deduplicated MarketMoverEntry list for SOP-17 Top-20 missed-mover recall.
        Dual-listed issuers use their NSE bar as primary; BSE-only issuers use their BSE bar.
        Quarantined OHLCV bars and rows missing prev_close are excluded.
        """
        entries: list[MarketMoverEntry] = []
        seen_isins: set[str] = set()

        nse_by_sym = self.nse_row_by_symbol()
        # Map NSE symbols -> ISIN/issuer_name from UniverseRegistry
        sym_to_isin: dict[str, tuple[str, str]] = {}
        for isin in self.universe._by_isin:  # noqa: SLF001
            nse_rec = self.universe.get_exchange_record(isin, "NSE")
            if nse_rec:
                sym_to_isin[nse_rec.security.ticker] = (isin, nse_rec.security.issuer_name)

        for sym, row in nse_by_sym.items():
            if sym in self.etf_symbols:
                continue
            isin, issuer_name = sym_to_isin.get(sym, (f"NSE:{sym}", sym))
            if isin.startswith("INF"):
                continue
            evidence = self.momentum_by_listing.get(("NSE", row.symbol, row.series, isin, row.bar.session_date))
            prev_close = evidence.previous_close if evidence else row.prev_close
            if not row.validation.is_valid or prev_close is None or prev_close <= 0:
                continue
            seen_isins.add(isin)
            entries.append(
                MarketMoverEntry(
                    issuer_name=issuer_name,
                    exchange="NSE",
                    ticker=row.symbol,
                    series=row.series,
                    isin=isin,
                    prev_close=prev_close,
                    signal_bar=row.bar,
                    rvol20=evidence.rvol20 if evidence else None,
                )
            )

        for row in self.bse_equity_rows:
            if not row.isin or row.isin.startswith("INF") or row.isin in seen_isins:
                continue
            evidence = self.momentum_by_listing.get(("BSE", row.scrip_code, row.series, row.isin, row.bar.session_date))
            prev_close = evidence.previous_close if evidence else row.prev_close
            if not row.validation.is_valid or prev_close is None or prev_close <= 0:
                continue
            seen_isins.add(row.isin)
            entries.append(
                MarketMoverEntry(
                    issuer_name=row.issuer_name,
                    exchange="BSE",
                    ticker=row.scrip_code,
                    series=row.series,
                    isin=row.isin,
                    prev_close=prev_close,
                    signal_bar=row.bar,
                    rvol20=evidence.rvol20 if evidence else None,
                )
            )

        return entries

    def build_baseline_candidates(self) -> list[PreCutoffBaselineCandidate]:
        """Build PreCutoffBaselineCandidate list for SOP-19 same-cutoff RVOL20 baseline."""
        candidates: list[PreCutoffBaselineCandidate] = []
        for entry in self.build_market_mover_entries():
            if entry.signal_bar.close is None or entry.prev_close <= 0:
                continue
            ret_pct = ((entry.signal_bar.close - entry.prev_close) / entry.prev_close) * 100.0
            candidates.append(
                PreCutoffBaselineCandidate(
                    issuer_name=entry.issuer_name,
                    exchange=entry.exchange,
                    ticker=entry.ticker,
                    series=entry.series,
                    isin=entry.isin,
                    prior_return_pct=round(ret_pct, 4),
                    rvol20=entry.rvol20,
                )
            )
        return candidates


def _first_match(directory: Path, pattern: str) -> Path | None:
    if not directory.exists():
        return None
    matches = sorted(directory.glob(pattern))
    return matches[-1] if matches else None


def _latest_prior_eod_dir(staging_root: Path, session_date: str) -> Path | None:
    eod_root = staging_root / "ingest-eod"
    if not eod_root.exists():
        return None
    candidates = [
        d
        for d in sorted(eod_root.iterdir())
        if d.is_dir() and re.fullmatch(r"\d{4}-\d{2}-\d{2}", d.name) and d.name < session_date
    ]
    return candidates[-1] if candidates else None


def _first_match_in_dirs(dirs: list[Path], subdir: str, pattern: str) -> Path | None:
    for base in dirs:
        hit = _first_match(base / subdir, pattern)
        if hit is not None:
            return hit
    return None


def _read_equity_prices(path: Path, parser, data: StagedSessionData):
    try:
        rows = parser(path.read_bytes())
    except (OSError, UnicodeError, ValueError, KeyError, AttributeError, csv.Error, BadZipFile) as exc:
        if data.staging_dir.parent.name not in {"ingest-eod", "ingest-morning"}:
            raise
        issue = f"Could not read staged equity data {path.name}: {exc}"
        data.price_load_errors.append(issue)
        logger.warning("%s", issue)
        return []
    data.loaded_sources.append(path.name)
    return rows


def _index_bse_announcements(data: StagedSessionData, master: Path | None) -> None:
    codes = {str(a.get("SCRIP_CD") or "").strip() for a in data.bse_announcements} - {""}
    if not codes:
        return
    by_code = data.bse_announcement_listings

    def add(bse: SecurityIdentifier) -> None:
        if bse.ticker in by_code:
            prior = by_code[bse.ticker]
            if prior is not None and prior.isin != bse.isin:
                by_code[bse.ticker] = None  # conflicting official identifiers
            return
        nse = [
            r.security for r in data.universe.get_listings_for_isin(bse.isin)
            if r.security.exchange == "NSE"
        ]
        by_code[bse.ticker] = nse[0] if len(nse) == 1 else bse

    for listings in data.universe._by_isin.values():
        for record in listings:
            sec = record.security
            if sec.exchange == "BSE" and sec.ticker in codes:
                add(sec)

    if master is None:
        return
    # Apply the existing equity/group filters without adding untraded rows to the price universe.
    reference = UniverseRegistry()
    with master.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        required = {"SCRIP_CD", "ISIN_NUMBER", "Status", "Segment", "GROUP"}
        if not required.issubset(reader.fieldnames or ()):
            logger.warning("Skipping BSE security master with missing identity columns: %s", master)
            return
        for row in reader:
            code = (row.get("SCRIP_CD") or "").strip()
            if code not in codes or row["Status"] != "Active" or row["Segment"] != "Equity":
                continue
            isin = (row.get("ISIN_NUMBER") or "").strip().upper()
            rec = reference.register_listing(
                issuer_name=row.get("Issuer_Name") or row.get("Scrip_Name") or code,
                exchange="BSE",
                ticker=code,
                series=row["GROUP"] or "",
                isin=isin,
                has_nse_listing=data.universe.get_exchange_record(isin, "NSE") is not None,
                has_bse_listing=True,
            )
            if rec is not None:
                add(rec.security)
    data.loaded_sources.append(str(master.relative_to(data.staging_dir.parent.parent)))


def load_staged_session_data(
    *,
    staging_root: Path,
    ingest_job: str,
    session_date: str,
) -> StagedSessionData:
    """
    Load all available staged exchange CSV/JSON files for `(ingest_job, session_date)`.
    Missing optional files are skipped cleanly so partial-ingest sessions remain inspectable.
    """
    run_dir = staging_root / ingest_job / session_date
    prior_eod_dir = (
        _latest_prior_eod_dir(staging_root, session_date)
        if ingest_job == "ingest-morning"
        else None
    )
    eod_search_dirs = [run_dir] + ([prior_eod_dir] if prior_eod_dir is not None else [])
    data = StagedSessionData(session_date=session_date, staging_dir=run_dir)
    if not run_dir.exists() and prior_eod_dir is None:
        return data

    # 1. Reference data: ETF list, EQUITY_L, symbol_sector_map, ca_feed
    ref_dir = run_dir / "reference_data"
    etf_file = _first_match(ref_dir, "etf_list_*.csv")
    if etf_file:
        for r in csv.DictReader(io.StringIO(etf_file.read_text(encoding="utf-8-sig"))):
            sym = (r.get("SYMBOL") or "").strip().upper()
            if sym:
                data.etf_symbols.add(sym)
        data.loaded_sources.append(etf_file.name)

    sec_map_file = ref_dir / "symbol_sector_map.csv"
    if sec_map_file.exists():
        for r in csv.DictReader(io.StringIO(sec_map_file.read_text(encoding="utf-8-sig"))):
            sym = (r.get("symbol") or "").strip().upper()
            idx_name = (r.get("sector_index_name") or "").strip()
            if sym and idx_name:
                data.symbol_sector_map[sym] = idx_name
        data.loaded_sources.append(sec_map_file.name)

    ca_file = _first_match(ref_dir, "ca_feed_*.csv")
    if ca_file:
        data.ca_events = list(csv.DictReader(io.StringIO(ca_file.read_text(encoding="utf-8-sig"))))
        data.loaded_sources.append(ca_file.name)

    # 2. BSE Bhavcopy (load early to know BSE ISINs for dual-listing flags)
    bse_bhav_file = _first_match_in_dirs(eod_search_dirs, "bse_bhavcopy", "BhavCopy_BSE_CM_*.csv")
    bse_isins: set[str] = set()
    if bse_bhav_file:
        data.bse_equity_rows = _read_equity_prices(bse_bhav_file, parse_bse_udiff_bhavcopy, data)
        bse_isins = {r.isin for r in data.bse_equity_rows if r.isin}

    # 3. EQUITY_L -> UniverseRegistry (NSE)
    eq_l_file = ref_dir / "EQUITY_L.csv"
    if eq_l_file.exists():
        populate_universe_from_equity_l(
            eq_l_file.read_bytes(),
            data.universe,
            etf_symbols=data.etf_symbols,
            bse_known_isins=bse_isins,
        )
        data.loaded_sources.append(eq_l_file.name)

    # 4. NSE Market Data (sec_bhavdata_full + ind_close_all)
    bhav_file = _first_match_in_dirs(eod_search_dirs, "nse_market_data", "sec_bhavdata_full_*.csv")
    if bhav_file:
        data.nse_equity_rows = _read_equity_prices(bhav_file, parse_equity_delivery_csv, data)

    idx_file = _first_match_in_dirs(eod_search_dirs, "nse_market_data", "ind_close_all_*.csv")
    if idx_file:
        data.indices = parse_indices_close_csv(idx_file.read_bytes())
        data.loaded_sources.append(idx_file.name)

    # Register BSE listings into UniverseRegistry (keeping BSE prices strictly separate)
    if data.bse_equity_rows:
        nse_isins = set(data.universe._by_isin.keys())  # noqa: SLF001
        populate_universe_from_bse_bhavcopy(
            data.bse_equity_rows,
            data.universe,
            nse_known_isins=nse_isins,
        )

    # 5. NSE Access & Restriction evidence (security_access_evidence.json)
    access_file = run_dir / "nse_reports" / "security_access_evidence.json"
    if access_file.exists():
        payload = json.loads(access_file.read_text(encoding="utf-8"))
        for rec in payload.get("records") or []:
            sym = str(rec.get("symbol") or "").strip().upper()
            ser = str(rec.get("series") or "").strip().upper()
            if sym and ser:
                data.access_by_symbol_series[(sym, ser)] = reconciled_record_to_access_status(rec)
        data.loaded_sources.append(access_file.name)

    # 6. NSE Bulk & Block Deals
    deals_dir = run_dir / "nse_deals"
    target_day = dt.date.fromisoformat(session_date)
    deal_manifest_dates: dict[str, dt.date] = {}
    deals_manifest_file = deals_dir / "manifest.json"
    if deals_manifest_file.exists():
        manifest_payload = json.loads(deals_manifest_file.read_text(encoding="utf-8"))
        for ds_entry in manifest_payload.get("datasets") or []:
            ds_name = str(ds_entry.get("dataset") or "").strip()
            req_date = str(ds_entry.get("requested_date") or "").strip()
            if ds_name and req_date:
                deal_manifest_dates[ds_name] = dt.date.fromisoformat(req_date)

    for deal_type in ("bulk_deals", "block_deals"):
        deal_files = sorted(deals_dir.glob(f"{deal_type}_*.csv")) if deals_dir.exists() else []
        for deal_file in deal_files:
            raw_bytes = deal_file.read_bytes()
            non_empty_lines = [
                ln for ln in raw_bytes.decode("utf-8-sig", errors="replace").splitlines() if ln.strip()
            ]
            if len(non_empty_lines) <= 1:
                logger.info("NSE %s file '%s' is header-only (0 rows).", deal_type, deal_file.name)
                data.loaded_sources.append(deal_file.name)
                continue

            deal_day = deal_manifest_dates.get(deal_type)
            if deal_day is None:
                m_iso = re.search(r"(\d{4}-\d{2}-\d{2})", deal_file.name)
                m_digits = re.search(r"(\d{8})(?=\.csv$)", deal_file.name)
                if m_iso:
                    deal_day = dt.date.fromisoformat(m_iso.group(1))
                elif m_digits:
                    tok = m_digits.group(1)
                    if tok.startswith(("19", "20")):
                        deal_day = dt.date(int(tok[0:4]), int(tok[4:6]), int(tok[6:8]))
                    else:
                        deal_day = dt.date(int(tok[4:8]), int(tok[2:4]), int(tok[0:2]))
                else:
                    deal_day = target_day

            if deal_day > target_day:
                raise ValueError(
                    f"NSE deal file '{deal_file.name}' has future date {deal_day.isoformat()} "
                    f"beyond session {target_day.isoformat()}"
                )

            parsed_rows = parse_nse_deals_csv(raw_bytes, deal_day, deal_type)
            if not parsed_rows:
                raise ValueError(
                    f"NSE deal file '{deal_file.name}' had {len(non_empty_lines) - 1} data rows "
                    f"but parsed 0 rows for deal_day={deal_day.isoformat()}"
                )
            data.nse_deals.extend(parsed_rows)
            data.loaded_sources.append(deal_file.name)

    # 7. BSE Announcements (ingest-morning/eod -> bse_data; ingest-postmarket -> bse_postmarket_snapshots)
    for bse_root_name in ("bse_data", "bse_postmarket_snapshots"):
        ann_dir = run_dir / bse_root_name / "announcements"
        if not ann_dir.exists():
            continue
        for af in sorted(ann_dir.glob("announcements*.json")):
            if af.name.endswith("checkpoint.json"):
                continue
            loaded = json.loads(af.read_text(encoding="utf-8"))
            if isinstance(loaded, list):
                data.bse_announcements.extend(loaded)
                data.loaded_sources.append(af.name)

    master = _first_match_in_dirs(eod_search_dirs, "bse_data/security_master", "security_master.csv")
    _index_bse_announcements(data, master)
    return data
