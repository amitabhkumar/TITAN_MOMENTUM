"""Read-only, target-specific NSE cash checks. Never infer permission from absence.

The independent reviewer in the private processed folder is the admission
boundary, as for primary research. Its index commits to separate normalized
exchange captures. A hash checks byte identity, not the authority of a source.
"""
from collections import Counter
import json
import re
from urllib.parse import urlsplit

from titan.ingest.listing_scope import digest, instant, require
from titan.ingest.nse_access import band_status, reconciled_record_to_access_status
from titan.ingest.ownership_selection import IST
from titan.pipeline.session_evidence import _distinct, digest as row_hash
from titan.schemas.sop_v3_models import AccessLabel, AccessStatus

MASTER = "MASTER_TARGET_DATE_APPLICABILITY_REQUIRES_DATED_CONFIRMATION"
NOTICES = "SUBSEQUENT_SECURITY_NOTICES_AND_LIVE_STATUS_NOT_RECONCILED"
BAND = "COMPLETE_BAND_EFFECTIVE_DATE_NOT_PROVEN_FOR_THIS_ROW"
KINDS = {"master", "bands", "surveillance", "notices", "session"}
FOLDER = ("processed",)


class ReviewedAccess(AccessStatus):
    """Keep the existing frozen model unchanged."""
    @property
    def checks_complete(self):
        return (self.label == AccessLabel.NO_KNOWN_CONSTRAINT
                and bool(self.effective_date and self.price_band)
                and self.exchange_notice_ref.startswith("NSE cash review SHA256 "))


def _read(saved, name, cutoff, files):
    item, = [x for x in files if x["name"] == name]
    stamp = instant(item["modifiedTime"])
    require(stamp <= cutoff, "Late evidence")
    raw = saved.get(FOLDER, name, cutoff)
    require(len(raw) <= 16_000_000 and name.endswith(digest(raw) + ".json"), "Changed evidence")
    return json.loads(raw, object_pairs_hook=_distinct), stamp


def _capture(saved, files, ctx, kind, sha, checked, through):
    require(re.fullmatch("[0-9a-f]{64}", sha), "Missing capture")
    data, saved_at = _read(saved, "sop_v3_nse_" + kind + "_" + sha + ".json", checked, files)
    url = urlsplit(data["source"])
    at = instant(data["observed_at"])
    require(url.scheme == "https" and url.netloc in {"www.nseindia.com", "nsearchives.nseindia.com"}
            and url.path.strip("/") and not url.fragment and not url.query
            and data["kind"] == kind and data["target"] == ctx.target
            and data["scope"] == "NSE_CASH_NORMAL" and data["complete"] is True
            and instant(data["published_at"]) <= at <= saved_at <= checked
            and data["issues"] == [] and data["row_count"] == len(data["rows"]) > 0,
            "Incomplete capture")
    if kind in {"session", "notices", "surveillance"}:
        require(through <= at and instant(data["through"]) == through, "Snapshot time mismatch")
    if kind == "notices":
        require(instant(data["from"]).date().isoformat() <= ctx.signal
                and instant(data["from"]) < through, "Notice gap")
    result = {}
    for r in data["rows"]:
        key = (r["symbol"], r["series"])
        require(key not in result and r["isin"] and r["target"] == ctx.target, "Duplicate or stale")
        result[key] = r
    return result


def _admit(row, key, ctx, sources, pin, through):
    isin, proof = ctx.exact[key]
    m, gs = row["master_snapshot"], row["gsm_esm_constraints"]
    require(proof["sha"] == row_hash(row) and proof["normal_market"] == "Unknown"
            and proof["mode"] in {"NORMAL_SME", "NORMAL_MAINBOARD"}
            and (row["symbol"], row["series"]) == key == (m["symbol"], m["series"])
            and m["isin"] == isin and m["session_mode"] == proof["mode"]
            and row["target_date"] == row["reg1_effective_date"] == gs["effective_date"] == ctx.target
            and m["normal_market_eligible"] is True and m["unknown"] == m["blockers"] == []
            and gs["framework_rules_verified"] is True and gs["blockers"] == gs["unknown_inputs"] == []
            and gs["rules"] == [] and gs["gsm_esm_session_result"] == "NO_GSM_ESM_SESSION_PROHIBITION"
            and row["regulatory_snapshot_status"] == "Active" and row["trading_access"] == "Unknown"
            and set(row["pending_checks"]) <= {MASTER, NOTICES, BAND}, "Unresolved row")
    found = {k: v[key] for k, v in sources.items()}
    require(all(r["isin"] == isin and r["issues"] == [] for r in found.values()), "Identity or issue")
    band = row["band_percent_raw"]
    require(found["master"]["status"] == "ACTIVE"
            and found["master"]["instrument_id"] == m["instrument_id"] != ""
            and found["master"]["mode"] == proof["mode"]
            and found["bands"]["band"] == band and band_status(band) != "UNKNOWN"
            and row["band_snapshot_status"] == band_status(band)
            and row["band_effective_date"] in (None, ctx.target)
            and row["band_effective_status"] in {"UNKNOWN", "ROW_MATCH_VERIFIED"}
            and found["surveillance"]["restrictions"] == []
            and found["notices"]["restrictions"] == []
            and found["session"]["state"] == "NORMAL_PERMITTED"
            and found["session"]["circuit_locked"] is False, "Additional constraint")
    checked = reconciled_record_to_access_status(dict(
        row, trading_access=AccessLabel.NO_KNOWN_CONSTRAINT.value, pending_checks=[],
        band_effective_date=ctx.target, band_effective_status="ROW_MATCH_VERIFIED"))
    require(checked.label == AccessLabel.NO_KNOWN_CONSTRAINT, "Constraint remains")
    return ReviewedAccess(label=checked.label, instrument_scope="NSE Cash Equity",
                          effective_date=ctx.target, price_band=band,
                          exchange_notice_ref="NSE cash review SHA256 " + pin,
                          notes="Normal session evidence as of " + through.isoformat()
                          + ". Recheck subsequent notices, live access and broker limits before entry.")


def reviewed(saved, ctx, cutoff, records):
    counts = Counter(r for _, proof in ctx.exact.values() for r in proof.get("open", []))
    audit = dict(status="NO_ADMISSION", missing_at_ingest=dict(counts), accepted=0,
                 venue="NSE", target=ctx.target, broker_or_order_clearance=False)
    try:
        require(ctx.register_sha and ctx.nse and ctx.exact and cutoff.utcoffset() is not None,
                "Missing dated listing context")
        if cutoff.astimezone(IST).date().isoformat() != ctx.target:
            return {}, dict(audit, status="TARGET_SESSION_NOT_OBSERVED")
        prefix = "sop_v3_nse_cash_review_" + ctx.target + "_"
        files = saved.index(FOLDER, False)
        hits = [x["name"] for x in files if x["name"].startswith(prefix)]
        if not hits:
            return {}, audit
        name, = hits
        require(re.fullmatch(re.escape(prefix) + r"[0-9a-f]{64}\.json", name), "Invalid admission")
        doc, stamp = _read(saved, name, cutoff, files)
        checked, through = instant(doc["reviewed_at"]), instant(doc["through"])
        require(doc["scope"] == "INDEPENDENT_NSE_CASH_REVIEW_V1" and doc["target"] == ctx.target
                and doc["master_sha256"] == ctx.nse.sha256 and doc["issues"] == []
                and set(doc["captures"]) == KINDS and len(set(doc["captures"].values())) == len(KINDS)
                and through.date().isoformat() == ctx.target and through <= checked <= stamp <= cutoff
                and instant(doc["valid_until"]) >= cutoff
                and instant(doc["valid_until"]).date().isoformat() == ctx.target, "Wrong review")
        sources = {k: _capture(saved, files, ctx, k, v, checked, through)
                   for k, v in doc["captures"].items()}
        accepted, conflicts = {}, {i for pair in ctx.conflicts.values() for i in pair}
        for key, (isin, proof) in ctx.exact.items():
            if isin in conflicts or key not in records or proof["normal_market"] != "Unknown":
                continue
            try:
                accepted[key] = _admit(records[key], key, ctx, sources, name[-69:-5], through)
            except (ValueError, KeyError, TypeError, AttributeError):
                continue
        return accepted, dict(audit, status="CHECKED", accepted=len(accepted),
                              review_sha256=name[-69:-5], as_of=through.isoformat())
    except Exception as exc:
        return {}, dict(audit, status="HELD", reason=type(exc).__name__)
