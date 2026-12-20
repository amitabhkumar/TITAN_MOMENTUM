"""Local immutable content pins for a research export. No remote write operations."""
from datetime import date, datetime
import hashlib
import json

from titan.ingest.prior_close import checked_price_file
from titan.pipeline.research_records import ist
from titan.common.identity import listing_id


def pin(directory, data):
    if not isinstance(data, bytes):
        data = json.dumps(data, ensure_ascii=False, sort_keys=True, allow_nan=False,
                          separators=(",", ":")).encode()
    digest = hashlib.sha256(data).hexdigest()
    path = directory / digest
    directory.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        with path.open("xb") as stream:
            stream.write(data)
    if path.read_bytes() != data:
        raise ValueError("Research archive readback failed")
    return dict(file_id=f"research_archive/{digest}", revision_id=None, sha256=digest)


def dependency(file, stamp, reason="Unverified input"):
    if file:
        return dict(state="Verified", file=file, as_of=stamp, reason=None)
    return dict(state="Missing", file=None, as_of=None, reason=reason)


def archive(directory, data, report, full, prepared):
    path = data.staging_dir / "ingest_summary.json"
    raw = dict(bse=data.bse_announcements, nse_announcements=data.nse_announcements,
               linked_releases=data.linked_releases, nse=[d.model_dump(mode="json") for d in data.nse_deals],
               listings=[s.model_dump() for s in data.nse_listings.values()],
               bse_listings={k: v.model_dump() if v else None for k, v in data.bse_announcement_listings.items()})
    receipts = dict(nse_announcements=data.nse_announcement_evidence, filing_cache=data.filing_cache,
                    watermarks=full["run_metadata"]["watermarks"], deals=data.deal_receipts,
                    bse=data.bse_announcement_evidence, window=report.scan_window.model_dump(mode="json"),
                    access={f"{s}/{series}": rec.model_dump(mode="json")
                            for (s, series), rec in data.access_by_symbol_series.items()})
    restored = data.staging_dir.parent.parent.parent / ".scan_inputs.json"
    if restored.is_file():
        receipts["restored_inputs"] = pin(directory, restored.read_bytes())
    repair = data.staging_dir / "market_recovery.json"
    if repair.is_file():
        receipts["market_recovery"] = pin(directory, repair.read_bytes())
    if path.is_file():
        receipts["ingest"] = pin(directory, path.read_bytes())
    sector_file = data.staging_dir / "reference_data" / "symbol_sector_map.csv"
    if data.classification_blob:
        receipts["issuer_industry_master"] = pin(directory, data.classification_blob)
    if sector_file.is_file():
        receipts["sector_map"] = pin(directory, sector_file.read_bytes())
    scan = report.momentum_scan
    metrics = pin(directory, [r.model_dump(mode="json") for r in scan.listings]) if scan and scan.listings else None
    queue = dict(triage=full["triage_summary"], evening_parent_statuses=full["evening_parent_statuses"])
    history = pin(directory, data.history_health) if data.history_health else None
    if history:
        receipts["history_inventory"] = history
    return dict(raw_index=pin(directory, raw), research_queue=pin(directory, queue),
                source_receipts=pin(directory, receipts),
                quantitative_history=dependency(history if data.history_health.get("core_files_verified") else None,
                    prepared, "Full 60-session history unverified. See source receipts for per-session hashes."),
                universe_metrics=dependency(metrics, prepared, "No validated universe metrics"))


def price_inputs(directory, data, signal, cutoff):
    from titan.storage.eod_history import bundle_paths

    day = date.fromisoformat(signal)
    paths = {"nse_equity": (bundle_paths(day, "NSE")[0], "equity_delivery"),
             "nse_indices": (f"nse_market_data/ind_close_all_{day:%d%m%Y}.csv", "indices"),
             "bse_equity": (bundle_paths(day, "BSE")[0], "bse")}
    feeds = {}
    for key, (rel, kind) in paths.items():
        path = data.staging_dir / rel
        try:
            if path.name not in data.loaded_sources:
                raise ValueError("No matching admitted file")
            body, stamp = checked_price_file(path.parent, path.name, kind, day, cutoff)
            feeds[key] = dict(session=signal, state="Final", available_at=ist(stamp),
                              file=pin(directory, body), reason=None)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            feeds[key] = dict(session=None, state="Missing", available_at=None, file=None,
                              reason="Source could not be independently pinned at cutoff")
    name = day.strftime("SCBSEALL%d%m.zip")
    support = data.staging_dir.parents[2] / "eod_history/support"
    try:
        proof = data.history_health.get("receipts", {}).get(signal, {}).get("delivery", {})
        if not proof.get("available_at"):
            raise ValueError("No verified delivery receipt")
        available = datetime.fromisoformat(proof["available_at"])
        if signal in data.verified_delivery:
            body = data.verified_delivery[signal]
        elif (support / signal / name).is_file():
            body = (support / signal / name).read_bytes()
        else:
            from titan.storage.eod_support import staged_supplement
            body = staged_supplement(data.staging_dir.parents[1] / "ingest-eod" / signal, cutoff)[name]
        if proof.get("sha256") != hashlib.sha256(body).hexdigest():
            raise ValueError("Delivery hash changed")
        if available > cutoff or not any(
            s == f"{name} sha256={hashlib.sha256(body).hexdigest()}" for s in data.delivery_sources
        ):
            raise ValueError("No matching delivery proof")
        feeds["bse_delivery"] = dict(session=signal, state="Final", available_at=ist(available),
                                     file=pin(directory, body), reason=None)
    except (OSError, ValueError, TypeError, KeyError):
        feeds["bse_delivery"] = dict(session=None, state="Missing", available_at=None, file=None,
                                     reason="Delivery supplement not verified at cutoff")
    return feeds


def baseline_link(directory, data, target, signal, cutoff):
    from titan.storage.scan_inputs import BASELINE, validated_snapshot
    path = data.staging_dir.parents[1] / "pipeline-evening" / signal / "same_cutoff_baseline.json"
    try:
        from titan.pipeline.learning_inputs import verified_input
        raw = verified_input(data.staging_dir.parents[1], path, cutoff) if data.staging_dir.parent.name == "ingest-morning" else path.read_bytes()
        saved = validated_snapshot(BASELINE, raw, date.fromisoformat(signal), cutoff)
        if saved.session_date != target or datetime.fromisoformat(saved.created_at_ist) > cutoff:
            raise ValueError("Baseline outside scan")
    except (OSError, ValueError, TypeError, LookupError, AttributeError):
        return dict(snapshot=dependency(None, None, "No verified same-session baseline"), cutoff=None,
                    frozen_at=None, positive_listing_ids=[], negative_listing_ids=[], gaps=["Baseline unavailable"])

    def keys(rows):
        return [listing_id(r.exchange, r.isin if r.exchange == "NSE" else r.ticker, r.series) for r in rows]

    gaps = list(saved.gaps)
    return dict(snapshot=dependency(pin(directory, raw), ist(saved.created_at_ist)), cutoff=ist(saved.cutoff_time_ist),
                frozen_at=ist(saved.created_at_ist), positive_listing_ids=keys(saved.top5_positive),
                negative_listing_ids=keys(saved.top5_negative), gaps=gaps)
