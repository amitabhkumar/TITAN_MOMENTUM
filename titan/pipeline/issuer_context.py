"""Join company classifications by ISIN and choose explicit return comparators separately."""
import json
import math
from datetime import timedelta

from titan.common.industry_reference import timestamp
from titan.common.industry import ERRORS, MASTER, resolve, validate_cache

# Broad Indian sector indices with matching scope. A thematic holding does not define a sector.
BENCHMARK = {
    "Automobile and Auto Components": "Nifty Auto",
    "Chemicals": "Nifty Chemicals",
    "Consumer Durables": "Nifty Consumer Durables",
    "Fast Moving Consumer Goods": "Nifty FMCG",
    "Financial Services": "Nifty Financial Services",
    "Healthcare": "Nifty Healthcare Index",
    "Information Technology": "Nifty IT",
    "Media, Entertainment & Publication": "Nifty Media",
    "Metals & Mining": "Nifty Metal",
    "Oil, Gas & Consumable Fuels": "Nifty Oil & Gas",
    "Realty": "Nifty Realty",
}


# Require an observed closing series. These names were absent from earlier daily files.
ADDITIONAL_SECTORS = {
    "Capital Goods": "Nifty Capital Goods",
    "Construction": "Nifty Construction",
    "Consumer Services": "Nifty Consumer Services",
    "Power": "Nifty Power",
    "Services": "Nifty Commercial & Transport Services",
    "Telecommunication": "Nifty Telecommunications",
}


def load_master(data, cutoff):
    path = data.staging_dir / "reference_data" / MASTER
    if not path.is_file():
        data.classification_gaps.append("Issuer master absent")
        return
    try:
        raw = path.read_bytes()
        summary = json.loads((data.staging_dir / "ingest_summary.json").read_bytes())
        if summary["date_tag"] != data.session_date:
            raise ValueError("Wrong issuer master session")
        obj = validate_cache(raw, summary["industry_master"], data.session_date, cutoff)
        profiles, conflicts = resolve(obj, cutoff)
        data.classification_blob = raw
        data.classification_time = summary["industry_master"]["completed"]
        if obj.get("nifty") and not any(r.get("url") == obj["nifty"]["url"] for r in profiles.values()):
            data.classification_gaps.append("No usable Nifty 1000 sector snapshot")
        if any(k not in profiles or "industry" not in profiles[k] for k in obj["profiles"]):
            data.classification_gaps.append("Expired or conflicting company profiles excluded")
        for key, entry in profiles.items():
            previous = data.classifications.get(key)
            if previous and any(previous[k] != entry[k] for k in ("macro", "sector", "industry", "basic_industry")
                                if previous.get(k) and entry.get(k)):
                conflicts.append(key)
            else:
                data.classifications[key] = entry
        for key in set(conflicts) | data.classification_conflicts:
            data.classifications.pop(key, None)
            data.classification_gaps.append(f"{key} conflicting classification")
        data.classification_conflicts.update(conflicts)
        if obj.get("reference"):
            evidence = obj["reference"]["rows"]
            data.classification_review = {i: r["state"] for i,r in evidence.items()
                                          if r["state"] in {"Provisional", "Conflict"}}
            for isin, info in data.classifications.items():
                if info.get("classification_state") == "User-approved research":
                    data.classification_review[isin] = info["classification_state"]
            data.industry_observations = observations(obj["reference"], data.classifications,
                                                      data.classification_conflicts, cutoff)
            from titan.common.industry_reconciliation import review_records
            _, data.industry_reviews = review_records(obj["reference"], cutoff)
        if obj["gaps"]:
            data.classification_gaps.append(f"{len(obj['gaps'])} source gaps in issuer master")
        data.loaded_sources.append(MASTER)
    except ERRORS as exc:
        data.classification_gaps.append(f"Unverified issuer master ({type(exc).__name__})")
    data.industry_by_isin = {k: row["basic_industry"] for k, row in data.classifications.items()
                             if row.get("basic_industry") and row.get("industry")}


def observations(reference, accepted, conflicts, cutoff):
    """Only for an already verified seed. Separate observed labels from peer selection."""
    result = {}
    for isin, row in reference["rows"].items():
        if (row["state"] != "Provisional" or isin in conflicts or
                accepted.get(isin, {}).get("basic_industry")):
            continue
        if not cutoff - timedelta(days=90) <= timestamp(row["observed"]) <= cutoff:
            continue
        path = reference["taxonomy"][row["basic_code"]]
        result[isin] = dict(state="Provisional", eligible_for_peer_selection=False,
                            macro=path[1], sector=path[3], industry=path[5], basic_industry=path[7],
                            basic_code=row["basic_code"], observed=row["observed"], url=row["url"],
                            locator=row["locator"], source_sha256=row["source_sha256"])
    return result


def benchmark(info, closes=None):
    if info.get("industry") == "Banks":
        return "Nifty Bank"
    sector = info.get("sector")
    # NSE Indices defines Nifty Cement at basic-industry level.
    # An accepted sector label by itself would include unrelated materials.
    if sector == "Construction Materials":
        if (info.get("basic_code") != "IN010203001" or
                info.get("industry") != "Cement & Cement Products" or
                info.get("basic_industry") != "Cement & Cement Products" or
                info.get("classification_state") not in (None, "Reference", "Profile")):
            return None
        value = (closes or {}).get("NIFTY CEMENT")
        if type(value) in (int, float) and math.isfinite(value) and value > 0:
            return "Nifty Cement"
        return None
    if sector in ADDITIONAL_SECTORS:
        name = ADDITIONAL_SECTORS[sector]
        return name if (closes or {}).get(name.upper()) else None
    return BENCHMARK.get(sector)


def context(info):
    return {k: info[k] for k in ("macro", "industry", "basic_industry", "observed", "url", "source", "effective",
                                     "basic_code", "classification_state", "locator", "source_sha256",
                                     "selected_venue", "choice_sha256", "choice_basis", "exchange_basic_codes",
                                     "corroboration_url", "corroboration_as_of", "corroboration_cells",
                                     "corroboration_sha256", "profile_notice") if k in info}


def enrich_metrics(data, metrics, securities):
    if getattr(data, "route8_packet", None):
        from titan.pipeline.route8_metrics import attach_screens
        return attach_screens(data.route8_packet, metrics, securities)
    from titan.pipeline.history_health import comparisons
    from titan.pipeline.research_metrics import compare_peers
    indices = {}
    for key, row in metrics.items():
        sec = securities[key]
        row["comparisons"] = []
        row["peer_status"] = "Missing"
        row["evidence_ids"] = [e for e in row["evidence_ids"] if e != "sector-map"]
        info = data.classifications.get(sec.isin) if sec.identity_state == "Verified" else None
        row["sector"] = info["sector"] if info else None
        row["sector_status"] = "Partial" if info else "Missing"
        if info:
            row["evidence_ids"].append("sector-map")
            indices[key] = benchmark(info, data.index_history.get(row.get("signal_session"), {}))
    comparisons(data, metrics.values(), indices)
    if data.industry_by_isin:
        compare_peers(data, metrics, securities)
    for row in metrics.values():
        gaps = ["Global cues and peer results require separate review."]
        if not row["sector"]:
            gaps.append("Verified issuer sector missing.")
        elif not any(c["kind"] == "Sector" for c in row["comparisons"]):
            gaps.append("Matching sector index or comparable closes unavailable.")
        if row["peer_status"] == "Missing":
            gaps.append("No verified comparable basic-industry peer with aligned returns.")
        row["context_gaps"] = gaps


def coverage(data, securities, metrics):
    rows = list(metrics.items())
    packet = getattr(data, "route8_packet", None)
    mapped = packet["rows"] if packet else data.industry_by_isin
    return dict(scope="Verified issuer ISINs in listing snapshots. Index membership counted separately.",
                snapshots=len(rows), matched=sum(bool(m["sector"]) for _, m in rows),
                basic_industries_mapped=sum(bool(m["sector"]) and securities[k]["isin"] in mapped for k,m in rows),
                peer_returns=sum(m["peer_status"] != "Missing" for _, m in rows),
                benchmark_returns=sum(any(c["kind"] == "Sector" for c in m["comparisons"]) for _, m in rows),
                membership_symbols=len(data.symbol_sector_map), gaps=data.classification_gaps)
