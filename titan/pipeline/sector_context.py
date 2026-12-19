"""Dated sectoral observations. No index can assign an issuer's industry or peers."""
from datetime import date, datetime, time
from hashlib import sha256
import json
from pathlib import Path
from urllib.parse import urlsplit

from titan.common.calendar_gate import IST
from titan.common.industry import encode, verify_isin
from titan.common.industry_reference import HIERARCHY, require, timestamp

FILE = "TITAN_Sector_Context.json"
METHOD = "https://www.niftyindices.com/Methodology/Method_NIFTY_Equity_Indices.pdf"


def checked(raw, cutoff):
    envelope = json.loads(raw)
    packet = envelope["packet"]
    require(sha256(encode(packet)).hexdigest() == envelope["sha256"], "Index evidence checksum mismatch")
    stamp = timestamp(packet["available"])
    require(packet["version"] == 1 and stamp <= cutoff and packet["method"] == METHOD and
            packet["taxonomy_sha256"] == HIERARCHY, "Late or unsupported index evidence")
    names, scope = packet["indices"], packet["scope"]
    require(len(names) == 34 and len(scope) == 197, "Incomplete index directory or basic industries")
    for name, item in names.items():
        for key, prefix in (("page", "/indices/equity/sectoral-indices/"), ("sheet", "/Factsheet/")):
            link = urlsplit(item[key])
            require(name.startswith("Nifty") and link.scheme == "https" and
                    link.netloc == "www.niftyindices.com" and link.path.startswith(prefix),
                    "Unexpected NSE index reference")
    for code, entries in scope.items():
        require(code.startswith("IN") and len(code) == 11 and code[2:].isdigit()
                and entries == sorted(set(entries)) and set(entries) <= names.keys(),
                "Unrecognised methodology mapping")
    for day, members in packet["observations"].items():
        require(datetime.combine(date.fromisoformat(day), time(15, 30), IST) <= stamp,
                "Index observation from the future")
        for isin, entries in members.items():
            verify_isin(isin)
            require(entries and set(entries) <= names.keys(), "Unrecognised index membership")
            for item in entries.values():
                source = urlsplit(item["source"])
                require(source.scheme == "https" and source.netloc in
                        {"www.nseindia.in", "nsearchives.nseindia.com", "www.niftyindices.com"}
                        and item["symbol"] and item["basis"] in
                        {"NSE market watch", "Archived extract", "Factsheet", "Industry chart"},
                        "Unrecognised membership evidence")
                weight = item["weight_pct"]
                require((weight is None and item["basis"] in ("Archived extract", "NSE market watch"))
                        or (item["basis"] in ("Factsheet", "Industry chart") and
                            type(weight) in (float, int) and 0 < weight <= 100), "Invalid index weight")
    return packet


def include(data, cutoff):
    data.sector_context = None
    path = Path(data.staging_dir).parent.parent.parent / "issuer_reference" / FILE
    if not cutoff or not path.is_file():
        return
    try:
        data.sector_context = checked(path.read_bytes(), cutoff)
    except (AttributeError, LookupError, OSError, TypeError, ValueError, OverflowError) as exc:
        data.classification_gaps.append("Index context withheld: " + str(exc)[:120])


def attach(group, sec, info, data, proof, ref):
    """Ship dated positives only. Absence in partial observations is never a negative."""
    if sec.get("identity_state") != "Verified" or not sec.get("isin"):
        return
    isin = sec["isin"]
    packet = getattr(data, "sector_context", None)
    if packet and "sector-context" in proof:
        history = {day: sorted(rows[isin]) for day, rows in packet["observations"].items() if isin in rows}
        code = (info or {}).get("basic_code")
        if history or code in packet["scope"]:
            group["index_context_ref"] = ref("sector-context")
            group["index_context_available"] = packet["available"]
        if history:
            group["observed_indices_by_date"] = history
        if (not code and group.get("benchmark") and
                (lead := getattr(data, "industry_observations", {}).get(isin)) and
                lead.get("basic_code") in packet["scope"] and
                group["benchmark"] not in packet["scope"][lead["basic_code"]]):
            group["index_context_ref"] = ref("sector-context")
            group["warnings"].append("Check broad comparator against provisional basic industry. No verified match.")
        if code in packet["scope"]:
            eligible = packet["scope"][code]
            group["basic_industry_index_scope"] = eligible
            primary = group.get("benchmark")
            if primary and primary not in eligible:
                group["warnings"].append("Broad comparator outside the published basic-industry list. Review fit.")
    current = getattr(data, "confirmed_memberships", {}).get(isin)
    if current and "sector-memberships" in proof:
        group["staged_membership"] = dict(session=data.session_date, indices=current,
                                          source=ref("sector-memberships"))


def relative_context(group, metric, data, proof, ref):
    """Additional research comparisons from dated positives, never a primary index switch."""
    from titan.pipeline.history_health import comparisons
    if not metric or "history-index" not in proof or not group.get("sector") or not group.get("benchmark"):
        return
    if group.get("isin") in getattr(data, "classification_conflicts", set()):
        return
    date_key = metric.get("signal_session")
    if not date_key or not metric.get("listing_id") or metric.get("adjustment_status") != "Verified":
        return
    dates = dict(group.get("observed_indices_by_date", {}))
    staged = group.get("staged_membership")
    if staged:
        day = staged["session"]
        dates[day] = set(dates.get(day, [])) | set(staged["indices"])
    observed = {name: d for d in sorted(dates) if d <= date_key for name in dates[d]
                if name != group.get("benchmark")}
    if not observed:
        return
    results = {}
    for name, day in sorted(observed.items()):
        row = dict(metric, comparisons=[])
        comparisons(data, [row], {row["listing_id"]: name})
        values = {str(v["sessions"]): v["excess_pp"] for c in row["comparisons"]
                  if c["kind"] == "Sector" for v in c["returns"] if v["excess_pp"] is not None}
        results[name] = dict(observed=day, excess_pp=values,
                             gap=None if len(values) == 4 else "Incomplete comparable windows")
    group.update(additional_index_comparisons=results, index_closes_ref=ref("history-index"))
