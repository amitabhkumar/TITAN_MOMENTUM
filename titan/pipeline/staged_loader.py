"""TITAN MOMENTUM SOP V3.0 (Rev 1) — Staged Exchange Data Loader (Phase 4).

Reads validated CSV/JSON artifacts staged by `ingest-*` jobs under
`data_local/staging/<ingest_job>/<session_date>/` and hydrates typed SOP V3.0
objects for evening/morning discovery, post-market H1-H5 reconciliation,
and Top-20 missed-mover recall.
"""
from __future__ import annotations
import logging
import math
import re
logger = logging.getLogger(__name__)

import csv
import datetime as dt
import hashlib
import io
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from zipfile import BadZipFile

from titan.common.calendar_gate import IST, previous_trading_day
from titan.features.universe import UniverseRegistry
from titan.ingest.bse_data import official as official_bse_url
from titan.ingest.bse_bhavcopy import (
    BseUdiffEquityRow,
    parse_bse_udiff_bhavcopy,
    populate_universe_from_bse_bhavcopy,
)
from titan.ingest.prior_close import checked_price_file
from titan.ingest.nse_deals import NseDealRow, parse_nse_deals_csv
from titan.ingest.nse_market_data import (
    NseEquityDeliveryRow,
    NseIndexCloseRow,
    parse_equity_delivery_csv,
    parse_indices_close_csv,
    validate as validate_nse_market_data,
)
from titan.ingest.reference_data import populate_universe_from_equity_l
from titan.outcomes.recall import MarketMoverEntry
from titan.pipeline.weekly import PreCutoffBaselineCandidate
from titan.storage.eod_history import bundle_paths, session_window, verified_eod_members
from titan.pipeline.listings import bind, index_listings, instant, load_access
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
    confirmed_memberships: dict[str, list[str]] = field(default_factory=dict)
    membership_time: str | None = None
    membership_body: bytes | None = None
    sector_context: dict | None = None
    industry_by_isin: dict[str, str] = field(default_factory=dict)
    classifications: dict[str, dict] = field(default_factory=dict)
    classification_gaps: list[str] = field(default_factory=list)
    classification_conflicts: set[str] = field(default_factory=set)
    industry_observations: dict[str, dict] = field(default_factory=dict)
    industry_reviews: dict[str, dict] = field(default_factory=dict)
    classification_review: dict[str, str] = field(default_factory=dict)
    classification_blob: bytes | None = None
    classification_time: str | None = None
    access_gaps: dict = field(default_factory=dict)
    unverified_sector_symbols: set[str] = field(default_factory=set)
    etf_symbols: set[str] = field(default_factory=set)
    access_by_symbol_series: dict[tuple[str, str], AccessStatus] = field(default_factory=dict)
    nse_listings: dict[tuple[str, str], SecurityIdentifier] = field(default_factory=dict)
    master_isins: dict[tuple[str, str], str] = field(default_factory=dict)
    conflicts: set[tuple[str, str]] = field(default_factory=set)
    delivery_sources: list[str] = field(default_factory=list)
    deal_receipts: dict = field(default_factory=dict)
    quarantined: set[tuple] = field(default_factory=set)
    filing_cache: dict = field(default_factory=dict)
    notice_bodies: dict = field(default_factory=dict)
    nse_announcements: list[dict] = field(default_factory=list)
    nse_announcement_evidence: dict = field(default_factory=dict)
    linked_releases: dict = field(default_factory=dict)
    history_health: dict = field(default_factory=dict)
    mover_cutoff: dt.datetime | None = None
    verified_mover_isins: frozenset[str] | None = None
    mover_review: list[dict] = field(default_factory=list)
    listing_dates: dict[tuple[str, str], str] = field(default_factory=dict)
    verified_delivery: dict = field(default_factory=dict)
    index_history: dict = field(default_factory=dict)
    bse_deals: list[NseDealRow] = field(default_factory=list)
    bse_deal_gap: str = ""
    nse_deals: list[NseDealRow] = field(default_factory=list)
    bse_announcements: list[dict[str, Any]] = field(default_factory=list)
    ca_events: list[dict[str, str]] = field(default_factory=list)
    loaded_sources: list[str] = field(default_factory=list)
    bse_announcement_listings: dict[str, SecurityIdentifier | None] = field(default_factory=dict)
    bse_trade_listings: dict[str, SecurityIdentifier | None] = field(default_factory=dict)
    # Exact exchange listing and signal session, including series changes and cross-listings.
    momentum_by_listing: dict[tuple[str, str, str, str, str], MomentumEvidence] = field(default_factory=dict)

    price_load_errors: list[str] = field(default_factory=list)
    closed_bse_corporate_actions: dict[str, Any] | None = None
    bse_announcement_evidence: dict[str, Any] = field(default_factory=dict)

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
            # A market-level context has no issuer against which to select peers.
            peers=[PeerReturnWindow(peer_ticker="UNAVAILABLE", status="Missing")],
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

        self.mover_review.clear()
        def hold(obs, reason):
            self.mover_review.append(dict(exchange=obs.exchange, ticker=obs.ticker, series=obs.series,
                                          isin=obs.isin, signal_session=obs.signal_session, close=obs.close,
                                          reported_reference=obs.previous_close, open=obs.open, reason=reason))

        observations = self.momentum_by_listing
        # Post-market jobs can have dated EOD evidence but no discovery scan.
        # Use the same verified history join, with only one preceding session.
        if self.mover_cutoff and not self.history_health and not observations:
            from titan.pipeline.momentum_history import read_momentum_history
            from titan.pipeline.momentum import _listing_evidence
            history = read_momentum_history(self, cutoff=self.mover_cutoff, previous_only=True)
            observations = {}
            for item in history.listings:
                obs = _listing_evidence(item)
                if obs:
                    observations[obs.exchange, obs.ticker, obs.series, obs.isin, obs.signal_session] = obs
            if not observations:
                note = "Prior close evidence unavailable for the dated mover cohort"
                if note not in self.price_load_errors:
                    self.price_load_errors.append(note)

        if self.mover_cutoff or (self.history_health and (observations or self.quarantined)):
            signal = (previous_trading_day(self.session_date)
                      if self.staging_dir.parent.name == "ingest-morning" else self.session_date)
            dates = session_window(dt.date.fromisoformat(signal), 2)
            prior = str(dates[1]) if len(dates) == 2 and str(dates[0]) == signal else None
            current = {}
            for rows, venue in ((self.nse_equity_rows, "NSE"), (self.bse_equity_rows, "BSE")):
                for r in rows:
                    ticker = r.symbol if venue == "NSE" else r.scrip_code
                    k = venue, ticker, r.series, r.bar.session_date
                    current[k] = r if k not in current else None
            for key, obs in observations.items():
                venue, ticker = obs.exchange, obs.ticker
                r = current.get((venue, ticker, obs.series, obs.signal_session))
                if (key != (venue, ticker, obs.series, obs.isin, obs.signal_session)
                        or obs.signal_session != signal or not r or not r.validation.is_valid
                        or (venue == "BSE" and obs.isin != r.isin) or not r.bar.close
                        or not math.isclose(obs.close, r.bar.close, rel_tol=1e-10)
                        or key in self.quarantined or not obs.adjustment_verified):
                    hold(obs, "Unverified signal bar, listing or adjustment basis")
                    continue
                listed = self.listing_dates.get((ticker, obs.isin)) if venue == "NSE" else None
                if listed and listed >= signal:
                    hold(obs, "Initial listing or future listing date. Check the opening and offer separately.")
                    continue
                if (not prior or obs.prior_sessions < 1 or obs.history_end != prior
                        or not obs.previous_close or obs.previous_close <= 0
                        or not math.isfinite(obs.previous_close) or "1" not in obs.returns
                        or not math.isclose(obs.returns["1"], 100 * (obs.close / obs.previous_close - 1),
                                            rel_tol=1e-8, abs_tol=1e-8)):
                    hold(obs, "No verified close for the previous session on this listing and series")
                    continue
                if obs.isin not in seen_isins:
                    seen_isins.add(obs.isin)
                    entries.append(MarketMoverEntry(issuer_name=obs.issuer_name, exchange=venue, ticker=ticker,
                        series=r.series, isin=obs.isin, prev_close=obs.previous_close,
                        signal_bar=r.bar, rvol20=obs.rvol20))
            return entries

        # Undated imports have no formal price cutoff. Still exclude known first-day references.
        nse_by_sym = self.nse_row_by_symbol()
        excluded = {key[3] for key in self.quarantined}
        if not self.nse_listings:
            index_listings(self)
        for sym, row in nse_by_sym.items():
            sec = self.nse_listings.get((sym, row.series))
            if sec is None or sec.isin in excluded:
                continue
            isin, issuer_name = sec.isin, sec.issuer_name
            if self.listing_dates.get((sym, isin), "") >= row.bar.session_date:
                self.mover_review.append(dict(exchange="NSE", ticker=sym, series=row.series, isin=isin,
                    signal_session=row.bar.session_date, close=row.bar.close, open=row.bar.open,
                    reported_reference=row.prev_close, reason="Initial listing or future listing date"))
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
            if row.isin in excluded:
                continue
            if ("BSE", row.scrip_code, row.series, row.isin, row.bar.session_date) in self.quarantined:
                continue
            if not row.isin or row.isin.startswith("INF") or row.isin in seen_isins:
                continue
            if not any((r.security.exchange, r.security.ticker, r.security.series)
                       == ("BSE", row.scrip_code, row.series) for r in self.universe.get_listings_for_isin(row.isin)):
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
        reported = {("NSE", r.symbol, r.series): r.turnover_lacs * 100000
                    for r in self.nse_equity_rows if r.turnover_lacs is not None}
        reported.update({("BSE", r.scrip_code, r.series): r.turnover_value
                         for r in self.bse_equity_rows if r.turnover_value is not None})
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
                    prior_return_pct=ret_pct,
                    reported_turnover_inr=reported.get((entry.exchange, entry.ticker, entry.series)),
                    rvol20=entry.rvol20,
                )
            )
        return candidates


def _first_match(directory: Path, pattern: str) -> Path | None:
    if not directory.exists():
        return None
    matches = sorted(directory.glob(pattern))
    return matches[-1] if matches else None


def _first_match_in_dirs(dirs: list[Path], subdir: str, pattern: str) -> Path | None:
    for base in dirs:
        hit = _first_match(base / subdir, pattern)
        if hit is not None:
            return hit
    return None


def _read_session_prices(
    dirs: list[Path], relative_path: str, day: dt.date, parser, label: str, data: StagedSessionData, cutoff: dt.datetime | None = None,
):
    """Use the dated file only when its contents also match the expected trading session."""
    # A current recovery attempt explicitly supersedes leftover files on a warm worker.
    summary_path = data.staging_dir / "ingest_summary.json"
    morning = data.staging_dir.parent.name == "ingest-morning"
    receipt_sha = receipt_time = reuse_source = None
    if data.staging_dir.parent.name == "ingest-eod" and summary_path.is_file():
        try:
            receipt = json.loads(summary_path.read_bytes())
            feed = {parse_equity_delivery_csv: "NSE_BHAVCOPY_EOD", parse_bse_udiff_bhavcopy: "BSE_BHAVCOPY_EOD",
                    parse_indices_close_csv: "NSE_INDEX_CLOSES"}[parser]
            if (receipt.get("date_tag") == data.session_date and receipt.get("job") == "ingest-eod"
                    and feed in receipt.get("deferred_feeds", {})):
                data.price_load_errors.append(f"{label} on {day}: deferred to the evening collection")
                return {} if parser is parse_indices_close_csv else []
        except (ValueError, AttributeError, OSError, TypeError) as exc:
            data.price_load_errors.append(f"{label} on {day}: unreadable ingest summary ({exc})")
            return {} if parser is parse_indices_close_csv else []
    if morning and summary_path.is_file():
        try:
            summary = json.loads(summary_path.read_bytes())
            if summary.get("date_tag") != data.session_date or summary.get("job") != "ingest-morning":
                raise ValueError("wrong morning ingest summary")
            step = summary["steps"].get(Path(relative_path).parent.name)
            if step is not None:
                manifest = step["manifest"]
                if manifest["report_date"] != str(day):
                    raise ValueError("wrong recovered session")
                [row] = [r for r in manifest["files"].values() if r["file"] == Path(relative_path).name]
                if row["status"] not in ("REUSED", "DOWNLOADED"):
                    raise ValueError(row.get("reason", "acquisition unavailable"))
                receipt_sha = row["sha256"]
                receipt_time = row.get("acquired_at")
                # A scheduled REUSED file may live only in the dated EOD archive. Its original
                # acquisition time and SHA must both match. Never fall back from a bad local copy.
                use_dated = (row["status"] == "REUSED" and instant(receipt_time) is not None
                             and cutoff is not None and bool(receipt_sha)
                             and not (data.staging_dir / relative_path).exists())
                # A restored morning tree may contain the original bytes without its
                # price_sources sidecar. Only a documented REUSED row may borrow a
                # dated receipt. Validate the local bytes, both hashes and both times.
                local = data.staging_dir / relative_path
                if (row["status"] == "REUSED" and instant(receipt_time) is not None
                        and cutoff is not None and receipt_sha and local.is_file()
                        and not any((local.parent / n).exists() for n in ("manifest.json", "price_sources.json"))):
                    eod = data.staging_dir.parents[1] / "ingest-eod" / str(day)
                    if eod not in dirs:
                        raise ValueError("Original EOD folder absent from permitted sources")
                    reuse_source = json.loads((eod / Path(relative_path).parent / "manifest.json").read_bytes())
                    if not isinstance(reuse_source, dict):
                        raise ValueError("Invalid EOD source receipt")
                if not use_dated:
                    dirs = [data.staging_dir]
        except (OSError, ValueError, TypeError, AttributeError, KeyError) as exc:
            data.price_load_errors.append(f"{label} on {day}: unverified morning acquisition ({exc})")
            return {} if parser is parse_indices_close_csv else []
    errors = []
    for directory in dirs:
        path = directory / relative_path
        try:
            if cutoff is None:
                raw = path.read_bytes()
            else:
                kinds = {parse_indices_close_csv: "indices", parse_bse_udiff_bhavcopy: "bse",
                         parse_equity_delivery_csv: "equity_delivery"}
                raw, source_time = checked_price_file(path.parent, path.name, kinds[parser], day, cutoff, source=reuse_source)
                if receipt_time and instant(receipt_time) != instant(source_time):
                    raise ValueError("morning source receipt time mismatch")
            if receipt_sha is not None and receipt_sha != hashlib.sha256(raw).hexdigest():
                raise ValueError("morning acquisition checksum mismatch")
            if parser is parse_indices_close_csv:
                # Check every row before the index parser collapses duplicate index names.
                validate_nse_market_data(raw, "indices", day)
            rows = parser(raw)
            observations = rows.values() if isinstance(rows, dict) else rows
            if not rows or any(row.session_date != day.isoformat() for row in observations):
                raise ValueError(f"empty file or source rows outside expected session {day}")
        except FileNotFoundError:
            continue
        except (OSError, ValueError, KeyError, AttributeError, TypeError, csv.Error, BadZipFile) as exc:
            errors.append(f"{path.name}: {exc}")
            continue
        data.loaded_sources.append(path.name)
        return rows
    if data.staging_dir.parent.name in {"ingest-eod", "ingest-morning"}:
        detail = "; ".join(errors) or "dated file missing"
        issue = f"Could not read staged equity data for {label} on {day}: {detail}"
        data.price_load_errors.append(issue)
        logger.warning("%s", issue)
    return {} if parser is parse_indices_close_csv else []


def _announcement_receipt(folder: Path, *, require_summary_step: bool = False) -> dict | None:
    # A failure before the dataset starts can leave an old dataset manifest on disk.
    summary_path = folder.parent.parent / "ingest_summary.json"
    if summary_path.is_file():
        summary = json.loads(summary_path.read_bytes())
        step = summary.get("steps", {}).get(folder.parent.name)
        if step is not None or require_summary_step:
            records = (step or {}).get("manifest", {}).get("datasets", [])
            return next((r for r in records if r.get("dataset") == "announcements"), {})
    parent_manifest = folder.parent / "manifest.json"
    if parent_manifest.is_file():
        records = json.loads(parent_manifest.read_bytes()).get("datasets", [])
        return next((r for r in records if r.get("dataset") == "announcements"), {})
    manifest = folder / "manifest.json"
    if manifest.is_file():
        record = json.loads(manifest.read_bytes())
        if not isinstance(record, dict):
            raise ValueError("invalid announcement manifest")
        return record
    return None


def _load_bse_announcements(
    folder: Path, data: StagedSessionData, *, cutoff: dt.datetime | None = None, allow_legacy: bool = True,
) -> None:
    evidence = data.bse_announcement_evidence
    if cutoff is not None:
        evidence.update(status="UNAVAILABLE", source_rows=None, reason="No staged BSE announcement export for this scan.")
    if not folder.is_dir():
        return
    canonical = re.compile(r"announcements(?:_part[0-9]{3})?\.json")
    try:
        receipt = _announcement_receipt(folder, require_summary_step=cutoff is not None)
        if cutoff is not None:
            if cutoff.utcoffset() is None:
                raise ValueError("timezone missing from the announcement cutoff")
            if receipt is None and not allow_legacy:
                raise ValueError("missing announcement receipt for the requested date")
            if receipt and receipt.get("requested_report_date") != data.session_date:
                raise ValueError("announcement receipt does not cover the requested date")
        if receipt is None:  # Older staging directories without receipts.
            paths = sorted(p for p in folder.iterdir() if canonical.fullmatch(p.name))
            files = {p.name: None for p in paths}
            if "announcements.json" in files and len(files) > 1:
                raise ValueError("ambiguous single and multipart announcement exports")
        else:
            if receipt.get("status") != "VALIDATED_DATED_RECORDS":
                if cutoff is not None:
                    evidence["reason"] = f"BSE announcement acquisition status: {receipt.get('status') or 'unknown'}"
                return
            expected = receipt["expected_rows"]
            if type(expected) is not int or expected < 0 or expected != receipt.get("captured_unique_rows"):
                raise ValueError("captured count differs from exchange count")
            files = {
                f["file"]: f["sha256"]
                for export in receipt.get("exports", [])
                for f in export["files"]
                if canonical.fullmatch(f["file"])
            }
        rows = []
        for name, checksum in files.items():
            raw = (folder / name).read_bytes()
            if receipt is not None and hashlib.sha256(raw).hexdigest() != checksum:
                raise ValueError(f"receipt checksum mismatch for {name}")
            part = json.loads(raw)
            if not isinstance(part, list) or not all(isinstance(row, dict) for row in part):
                raise ValueError(f"invalid announcement rows in {name}")
            rows.extend(part)
        if receipt is not None and len(rows) != expected:
            raise ValueError("exported row count differs from exchange count")
    except (OSError, KeyError, ValueError, TypeError, AttributeError) as exc:
        if cutoff is not None:
            evidence["reason"] = str(exc)
        logger.warning("Skipping unverified BSE announcements in %s: %s", folder, exc)
        return
    if cutoff is not None:
        included = []
        untimed = after_cutoff = 0
        for row in rows:
            published = _announcement_public_time(row)
            if published is None:
                untimed += 1
            elif published > cutoff:
                after_cutoff += 1
            else:
                included.append(row)
        evidence.clear()
        evidence.update(status="VERIFIED_EXPORT" if rows else "VERIFIED_ZERO", source_rows=len(rows),
                        excluded_unknown_time=untimed, excluded_after_cutoff=after_cutoff,
                        public_by_cutoff=len(included), cutoff=cutoff.isoformat())
        if untimed:
            evidence.update(status="PARTIAL", reason="Publication time could not be verified for some filings.")
        if receipt is None:
            evidence.update(status="UNVERIFIED_SOURCE", source_rows=None,
                            reason="Legacy staging has no acquisition receipt or confirmed exchange count.")
        if receipt:
            start = instant(receipt.get("started_at"))
            finished = instant(receipt.get("finished_at"))
            if finished and finished > cutoff:
                evidence.update(status="UNAVAILABLE", reason="BSE export completed after evidence cutoff")
                return
            if start and finished and start <= finished <= cutoff and receipt.get("pagination_stable") is True:
                evidence["observed_coverage_end"] = start.isoformat()
            evidence.update(retrieved_at=finished.isoformat() if finished else None,
                            source_url=receipt.get("source_url"), files=files)
        rows = included
    data.bse_announcements.extend(rows)
    data.loaded_sources.extend(files)


def _announcement_public_time(row: dict) -> dt.datetime | None:
    value = str(row.get("DissemDT") or row.get("NEWS_DT") or row.get("DT_TM") or "")
    if not re.search(r"[T ]\d{2}:\d{2}", value):
        return None
    try:
        published = dt.datetime.fromisoformat(value)
    except ValueError:
        return None
    return published if published.tzinfo else published.replace(tzinfo=IST)


def _index_bse_announcements(data: StagedSessionData, master: Path | None) -> None:
    codes = {str(a.get("SCRIP_CD") or "").strip() for a in data.bse_announcements} - {""}
    codes.update(d.symbol for d in data.bse_deals)
    if not codes:
        return
    by_code = data.bse_announcement_listings

    def add(bse: SecurityIdentifier) -> None:
        # A disclosure can concern the whole issuer. A trade belongs to its actual venue.
        # Retain a separate index, including conflicts, before issuer-level mapping.
        code = bse.ticker
        if code in data.bse_trade_listings:
            prior_trade = data.bse_trade_listings[code]
            if prior_trade is None or (prior_trade.isin, prior_trade.series) != (bse.isin, bse.series):
                data.bse_trade_listings[code] = None
        else:
            data.bse_trade_listings[code] = bind(bse, code=code, source="BSE trade listing reference")
        if bse.ticker in by_code:
            prior = by_code[bse.ticker]
            if prior is not None and prior.isin != bse.isin:
                by_code[bse.ticker] = None  # conflicting official identifiers
            return
        nse = [
            r.security for r in data.universe.get_listings_for_isin(bse.isin)
            if r.security.exchange == "NSE"
        ]
        match = nse[0] if len(nse) == 1 else bse
        if match.exchange == "NSE" and (match.ticker, match.series) in data.conflicts:
            by_code[bse.ticker] = None
        else:
            by_code[bse.ticker] = bind(match, code=bse.ticker, source="BSE scrip and ISIN reference")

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


def _closed_corporate_actions(data: StagedSessionData, cutoff: dt.datetime) -> dict[str, Any]:
    # These records are dated by ex-date. Only the receipt establishes when they were known.
    snapshot = {"source": "BSE corporate actions", "scope": "Ex-dates from scan date through 30 days ahead"}
    try:
        run = json.loads((data.staging_dir / "ingest_summary.json").read_bytes())
        if run["date_tag"] != data.session_date or run.get("is_trading_day") is not False:
            raise ValueError("no matching closed-session ingest")
        items = run["steps"]["bse_data"].get("manifest", {}).get("datasets", [])
        matches = [r for r in items if r.get("dataset") == "corporate_actions"]
        if len(matches) != 1 or matches[0].get("status") != "VALIDATED_DATED_RECORDS":
            raise ValueError("no validated corporate-action snapshot")
        rec = matches[0]
        if rec.get("requested_report_date") != data.session_date or rec.get("window_dates_match") is not True:
            raise ValueError("unverified snapshot date or ex-date window")
        receipt, = rec["requests"]
        stamp = dt.datetime.fromisoformat(receipt["retrieved_at"])
        if (stamp.utcoffset() is None or stamp.astimezone(IST).date().isoformat() != data.session_date
                or stamp > cutoff):
            raise ValueError("snapshot unavailable by scan cutoff")
        if (receipt.get("http_status") != 200 or receipt["file"] != "corporate_actions_window.json"
                or not official_bse_url(receipt["url"])):
            raise ValueError("missing successful official source receipt")
        raw = (data.staging_dir / "bse_data/corporate_actions" / receipt["file"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != receipt["sha256"]:
            raise ValueError("snapshot checksum mismatch")
        payload = json.loads(raw)
        rows = payload["Table"] if isinstance(payload, dict) else payload
        if not isinstance(rows, list) or len(rows) != rec["exports"][0]["rows"]:
            raise ValueError("source row count mismatch")
        start = dt.date.fromisoformat(data.session_date)
        end = start + dt.timedelta(days=30)
        expected_window = {"field": "Ex Date", "from": (start - dt.timedelta(days=370)).isoformat(),
                           "to": end.isoformat()}
        if rec.get("requested_action_window") != expected_window:
            raise ValueError("unexpected source ex-date window")
        upcoming = []
        for row in rows:
            ex_date = dt.datetime.strptime(str(row["exdate"]), "%Y%m%d").date()
            if start <= ex_date <= end:
                code, purpose = str(row["scrip_code"] or "").strip(), str(row["Purpose"] or "").strip()
                if not code or not purpose:
                    raise ValueError("missing BSE scrip code or action purpose")
                upcoming.append({"scrip_code": code, "ex_date": ex_date.isoformat(), "purpose": purpose})
        data.loaded_sources.append(receipt["file"])
        return {**snapshot, "status": "Available", "observed_at": receipt["retrieved_at"],
                "source_url": receipt["url"], "source_rows": len(rows), "through_ex_date": end.isoformat(),
                "total_count": len(upcoming), "rows": upcoming}
    except (OSError, TypeError, ValueError, KeyError, AttributeError, IndexError) as exc:
        return {**snapshot, "status": "Unavailable", "reason": str(exc), "total_count": None, "rows": []}


def _load_closed_session_context(data: StagedSessionData, cutoff: dt.datetime) -> None:
    """Use one confirmed prior close for context. Disclosures belong to the run-date directory."""
    if cutoff.utcoffset() is None:
        raise ValueError("Closed-session context requires a timezone-aware cutoff")
    _load_bse_announcements(data.staging_dir / "bse_data/announcements", data, cutoff=cutoff, allow_legacy=False)
    data.closed_bse_corporate_actions = _closed_corporate_actions(data, cutoff)
    root = data.staging_dir.parent.parent
    days = session_window(dt.date.fromisoformat(data.session_date) - dt.timedelta(days=1), 1)
    if not days:
        data.price_load_errors.append(f"{data.session_date}: previous normal trading session unconfirmed")
        return
    day = dt.date.fromisoformat(previous_trading_day(data.session_date))
    if day != days[0]:
        data.price_load_errors.append(
            f"{day}: last trading session was a special session; a verified special-session close is unavailable"
        )
        return
    local = root / "ingest-eod" / str(day)
    shadow = root.parent / "eod_history"
    receipt = shadow / ".restore.json"
    window = None
    errors = (OSError, ValueError, KeyError, TypeError, AttributeError, csv.Error, BadZipFile)
    if receipt.is_file():
        try:
            restored = json.loads(receipt.read_bytes())
            mode = "morning" if data.staging_dir.parent.name == "ingest-morning" else "evening"
            if restored["job_session_date"] == data.session_date and restored["mode"] == mode:
                if (dt.datetime.fromisoformat(restored["cutoff"]) > cutoff
                        or restored["window"]["signal_session"] != str(day)):
                    raise ValueError("restore date or cutoff mismatch")
                window = restored["window"]
        except errors as exc:
            data.price_load_errors.append(f"{day}: invalid EOD restore receipt ({exc})")
            return

    for exchange in ("BSE", "NSE"):
        try:
            directory = local
            if window is not None:
                issue = window["missing"].get(str(day), {}).get(exchange)
                if issue:
                    raise ValueError(issue)
                directory = shadow / exchange / str(day)
            available, members = verified_eod_members(directory, exchange)
            if available > cutoff:
                raise ValueError("EOD acquisition arrived after cutoff")
            price = bundle_paths(day, exchange)[0]
            if exchange == "BSE":
                data.bse_equity_rows = parse_bse_udiff_bhavcopy(members[price])
            else:
                data.nse_equity_rows = parse_equity_delivery_csv(members[price])
                populate_universe_from_equity_l(
                    members["reference_data/EQUITY_L.csv"], data.universe,
                    bse_known_isins={row.isin for row in data.bse_equity_rows},
                )
                data.loaded_sources.append(f"{day}/reference_data/EQUITY_L.csv")
            data.loaded_sources.append(f"{day}/{price}")
        except errors as exc:
            data.price_load_errors.append(f"{day} {exchange}: prior close unavailable ({exc})")
    populate_universe_from_bse_bhavcopy(
        data.bse_equity_rows, data.universe, nse_known_isins=set(data.universe._by_isin),
    )
    _index_bse_announcements(data, None)

    market = local / "nse_market_data"
    index_name = f"ind_close_all_{day:%d%m%Y}.csv"
    try:
        if window and window.get("index_gap"):
            raise ValueError(window["index_gap"])
        body = (market / index_name).read_bytes()
        manifest = json.loads((market / "manifest.json").read_bytes())
        acquired = dt.datetime.fromisoformat(manifest["finished_at"])
        matches = [r for r in manifest["datasets"] if r.get("file") == index_name]
        info = validate_nse_market_data(body, "indices", day)
        if (manifest.get("report_date") != str(day) or len(matches) != 1
                or matches[0].get("status") != "VALIDATED_DATED_CSV" or matches[0].get("sha256") != info["sha256"]
                or not dt.datetime.combine(day, dt.time(15, 30), IST) <= acquired <= cutoff):
            raise ValueError("invalid index close receipt, checksum or acquisition time")
        data.indices = parse_indices_close_csv(body)
        if not data.indices:
            raise ValueError("no readable index closes")
        data.loaded_sources.append(f"{day}/nse_market_data/{index_name}")
    except errors as exc:
        data.price_load_errors.append(f"{day} NSE indices: prior close unavailable ({exc})")


def load_staged_session_data(
    *,
    staging_root: Path,
    ingest_job: str,
    session_date: str,
    closed_session_cutoff: dt.datetime | None = None,
    disclosure_cutoff: dt.datetime | None = None,
    price_cutoff: dt.datetime | None = None,
) -> StagedSessionData:
    """
    Load all available staged exchange CSV/JSON files for `(ingest_job, session_date)`.
    Missing optional files are skipped cleanly so partial-ingest sessions remain inspectable.
    """
    run_dir = staging_root / ingest_job / session_date
    data = StagedSessionData(session_date=session_date, staging_dir=run_dir)
    if closed_session_cutoff is not None:
        _load_closed_session_context(data, closed_session_cutoff)
        _load_filings(data, closed_session_cutoff)
        return data
    morning = ingest_job == "ingest-morning"
    day = dt.date.fromisoformat(previous_trading_day(session_date) if morning else session_date)
    eod_search_dirs = [run_dir]
    if morning:
        eod_search_dirs.append(staging_root / "ingest-eod" / str(day))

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

    ca_file = _first_match(ref_dir, "ca_feed_*.csv")
    if ca_file:
        data.ca_events = list(csv.DictReader(io.StringIO(ca_file.read_text(encoding="utf-8-sig"))))
        data.loaded_sources.append(ca_file.name)

    # 2. BSE Bhavcopy (load early to know BSE ISINs for dual-listing flags)
    if disclosure_cutoff and price_cutoff is None and any(
        ((folder / group / "manifest.json").exists() or (folder / group / "price_sources.json").exists())
        for folder in eod_search_dirs for group in ("nse_market_data", "bse_bhavcopy")
    ):
        price_cutoff = disclosure_cutoff
    data.mover_cutoff = price_cutoff
    data.bse_equity_rows = _read_session_prices(
        eod_search_dirs, bundle_paths(day, "BSE")[0], day, parse_bse_udiff_bhavcopy, "BSE bhavcopy", data, price_cutoff,
    )
    bse_isins = {r.isin for r in data.bse_equity_rows if r.isin}

    # 3. EQUITY_L -> UniverseRegistry (NSE)
    eq_l_file = ref_dir / "EQUITY_L.csv"
    if eq_l_file.exists():
        for row in csv.DictReader(io.StringIO(eq_l_file.read_text(encoding="utf-8-sig")), skipinitialspace=True):
            raw_date = (row.get("DATE OF LISTING") or "").strip()
            if raw_date:
                try:
                    listed = dt.datetime.strptime(raw_date, "%d-%b-%Y").date()
                except ValueError:
                    continue
                pair = ((row.get("SYMBOL") or "").strip(), (row.get("ISIN NUMBER") or "").strip())
                data.listing_dates[pair] = str(listed)
        populate_universe_from_equity_l(
            eq_l_file.read_bytes(),
            data.universe,
            etf_symbols=data.etf_symbols,
            bse_known_isins=bse_isins,
        )
        data.loaded_sources.append(eq_l_file.name)

    # 4. NSE Market Data (sec_bhavdata_full + ind_close_all)
    data.nse_equity_rows = _read_session_prices(
        eod_search_dirs, bundle_paths(day, "NSE")[0], day, parse_equity_delivery_csv, "NSE bhavcopy", data, price_cutoff,
    )
    data.indices = _read_session_prices(
        eod_search_dirs, f"nse_market_data/ind_close_all_{day:%d%m%Y}.csv", day,
        parse_indices_close_csv, "NSE index closes", data, price_cutoff,
    )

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
        load_access(data, payload, str(day), disclosure_cutoff or price_cutoff)
        data.loaded_sources.append(access_file.name)
    index_listings(data)
    if sec_map_file.exists():
        _sectors(data, sec_map_file, disclosure_cutoff or price_cutoff)
    if disclosure_cutoff or price_cutoff:
        from titan.pipeline.issuer_context import load_master
        load_master(data, disclosure_cutoff or price_cutoff)
        from titan.pipeline.sector_context import include
        include(data, disclosure_cutoff or price_cutoff)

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
                data.deal_receipts[ds_name] = dict(ds_entry, validated_at=manifest_payload.get("finished_at"))

    for deal_type in ("bulk_deals", "block_deals"):
        deal_files = sorted(deals_dir.glob(f"{deal_type}_*.csv")) if deals_dir.exists() else []
        for deal_file in deal_files:
            raw_bytes = deal_file.read_bytes()
            proof = data.deal_receipts.get(deal_type)
            if disclosure_cutoff and proof:
                stamp = instant(proof.get("validated_at"))
                if (not stamp or stamp > disclosure_cutoff
                        or hashlib.sha256(raw_bytes).hexdigest() != proof.get("sha256")):
                    data.price_load_errors.append(f"{deal_file.name} unverified or unavailable at cutoff")
                    continue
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

            proof = data.deal_receipts.get(deal_type, {})
            acquired = instant(proof.get("validated_at"))
            if (proof.get("sha256") and proof["sha256"] != hashlib.sha256(raw_bytes).hexdigest()
                    or disclosure_cutoff and (deal_day != day or acquired and acquired > disclosure_cutoff)):
                data.price_load_errors.append(f"Deal file outside session, cutoff or checksum: {deal_file.name}")
                continue
            parsed_rows = parse_nse_deals_csv(raw_bytes, deal_day, deal_type)
            if not parsed_rows:
                raise ValueError(
                    f"NSE deal file '{deal_file.name}' had {len(non_empty_lines) - 1} data rows "
                    f"but parsed 0 rows for deal_day={deal_day.isoformat()}"
                )
            data.nse_deals.extend(parsed_rows)
            data.loaded_sources.append(deal_file.name)

    # 7. BSE Announcements (ingest-morning/eod -> bse_data; ingest-postmarket -> bse_postmarket_snapshots)
    if disclosure_cutoff is not None:
        _load_bse_announcements(run_dir / "bse_data/announcements", data, cutoff=disclosure_cutoff)
    else:
        for bse_root_name in ("bse_data", "bse_postmarket_snapshots"):
            _load_bse_announcements(run_dir / bse_root_name / "announcements", data)

    from titan.pipeline.bse_deals import attach as attach_bse_deals
    attach_bse_deals(data, str(day), disclosure_cutoff or price_cutoff)
    master = _first_match_in_dirs(eod_search_dirs, "bse_data/security_master", "security_master.csv")
    _index_bse_announcements(data, master)
    if disclosure_cutoff:
        _load_filings(data, disclosure_cutoff)
    return data


def _load_filings(data, cutoff):
    from titan.ingest.announcements import nse_row
    folder = data.staging_dir / "filing_evidence"
    if not (folder / "manifest.json").exists():
        return
    try:
        receipt = json.loads((folder / "manifest.json").read_bytes())
        run = json.loads((data.staging_dir / "ingest_summary.json").read_bytes())
        if receipt != run.get("filing_evidence") or receipt["session"] != data.session_date:
            raise ValueError("Unmatched announcement acquisition")
        raw = (folder / "bodies.json").read_bytes()
        if receipt["bodies_sha256"] != hashlib.sha256(raw).hexdigest():
            raise ValueError("Filing index checksum mismatch")
        data.filing_cache = json.loads(raw)
        proof = receipt["nse"]
        if proof["status"] == "Unavailable":
            data.nse_announcement_evidence = proof
            return
        start, retrieved = instant(receipt["start"]), instant(proof["retrieved_at"])
        raw = (folder / "nse.json").read_bytes()
        if not start <= retrieved <= cutoff or proof["sha256"] != hashlib.sha256(raw).hexdigest():
            raise ValueError("NSE receipt outside cutoff or checksum mismatch")
        rows = json.loads(raw)
        admitted = []
        for source in rows:
            try:
                _, _, public = nse_row(source)
            except (ValueError, TypeError, AttributeError):
                continue
            if start <= public <= retrieved:
                admitted.append(source)
        if len(rows) != proof["rows"] or len(admitted) != proof["admitted"]:
            raise ValueError("NSE filing count discrepancy")
        data.nse_announcements = admitted
        data.nse_announcement_evidence = dict(proof, requested_from=receipt["start"])
    except (KeyError, OSError, TypeError, ValueError, AttributeError) as exc:
        data.price_load_errors.append(f"Filing verification failed ({exc})")


def _sectors(data, path, cutoff):
    # Index membership is a partial sector reference. Never infer a sector from the name.
    try:
        raw = path.read_bytes()
        receipt_path = data.staging_dir / "ingest_summary.json"
        legacy = bool(cutoff and not receipt_path.is_file())
        if cutoff and not legacy:
            summary = json.loads(receipt_path.read_bytes())
            proof = summary["steps"]["reference_data"]["manifest"]["fetches"]["symbol_sector_map"]
            stamp = instant(proof.get("completed_at_ist") or summary.get("finished_at_ist"))
            if (not stamp or stamp > cutoff or summary["date_tag"] != data.session_date
                    or proof.get("status") not in {"ok", "partial"}
                    or proof["sha256"] != hashlib.sha256(raw).hexdigest()):
                raise ValueError("Unverified or late sector receipt")
        by_symbol = {}
        for record in csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))):
            symbol = (record.get("symbol") or "").strip().upper()
            sector = (record.get("sector_index_name") or "").strip()
            isin = (record.get("isin") or "").strip().upper()
            if sector and symbol:
                by_symbol.setdefault(symbol, set()).add((isin, sector, record.get("sector_effective_date"), (record.get("industry") or "").strip()))
        for symbol, entries in by_symbol.items():
            pairs = {(isin, effective) for isin, _, effective, _ in entries}
            labels = {label for _, _, _, label in entries if label}
            if len(pairs) != 1:
                continue
            isin, effective = next(iter(pairs))
            sector = " | ".join(sorted({index for _, index, _, _ in entries}))
            industry = next(iter(labels)) if len(labels) == 1 else None
            if cutoff:
                actual = {sec.isin for (sym, _), sec in data.nse_listings.items() if sym == symbol}
                if not isin or actual != {isin} or effective != data.session_date:
                    continue
            if legacy:
                data.unverified_sector_symbols.add(symbol)
            else:
                data.symbol_sector_map[symbol] = sector
                # The CSV's "Industry" field contains broad sector labels, not peer groups.
                from titan.common.industry import SECTORS, verify_isin
                if cutoff:
                    try:
                        verify_isin(isin)
                    except ValueError:
                        data.classification_gaps.append(f"{symbol} invalid membership ISIN")
                        continue
                    data.membership_time = stamp.isoformat()
                    data.membership_body = raw
                    mapped = data.confirmed_memberships.setdefault(isin, [])
                    data.confirmed_memberships[isin] = sorted(set(mapped).union(x[1] for x in entries))
                if cutoff and len(labels) > 1:
                    data.classification_gaps.append(f"{isin} conflicting constituent sectors")
                    data.classification_conflicts.add(isin)
                if cutoff and industry in SECTORS:
                    try:
                        verify_isin(isin)
                    except ValueError:
                        continue
                    data.classifications[isin] = dict(sector=industry, observed=stamp.isoformat(),
                                                      url="symbol_sector_map.csv")
        if legacy:
            data.price_load_errors.append("Legacy sector file lacks a receipt. Counted for inventory only.")
        data.loaded_sources.append(path.name)
    except (ValueError, OSError, TypeError, KeyError, AttributeError, csv.Error) as exc:
        data.price_load_errors.append(f"Sector membership unavailable ({exc})")
