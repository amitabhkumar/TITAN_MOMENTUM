"""Dated BSE issuer identity and four-level observations. No exchange requests.

The original master and daily reports stay immutable. The weekly index gives
a basic industry observation, not an effective date or an independent taxonomy.
"""
from collections import Counter, defaultdict
import csv
from datetime import date, datetime
import gzip
import io
import json
import re
import zipfile

from titan.ingest.listing_scope import digest, instant, require
from titan.ingest.ownership_selection import IST
from titan.pipeline.four_levels import LABELS, CODES, _unique
from titan.schemas.sop_v3_models import SecurityIdentifier

FOLDER = ("processed",)
POLICY = "DATED_BSE_REFERENCE_1"


def encoded(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode()


def valid_isin(s):
    if not re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", s or ""):
        return False
    digits = "".join(str(int(c, 36)) for c in s)
    return sum(sum(divmod(int(c) * (1 + i % 2), 10)) for i, c in enumerate(digits[::-1])) % 10 == 0


def regulatory(blob, master):
    """Only call on the blob validated by ownership_review.read_master."""
    require(digest(blob) == master.sha256, "Changed master")
    name = master.day.strftime("SCRIP/BSE_EQ_SCRIP_%d%m%Y.csv")
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        raw = z.read(name)
    output = {}
    for entry in csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))):
        code = entry["FinInstrmId"].strip()
        isin = entry["ISIN"].strip()
        if master.pairs.get(code) != (isin,) or not re.fullmatch(r"\d{6}", code):
            continue
        output[code] = dict(isin=isin if valid_isin(isin) else "", group=entry["SctySrs"].strip(),
                            issuer=entry["FinInstrmNm"].strip(), flag=entry["Sts"].strip())
    return output


def active_snapshot(saved, signal, cutoff):
    path = ("staging", "ingest-eod", signal, "bse_data", "security_master")
    manifest = json.loads(saved.get(path, "manifest.json", cutoff), object_pairs_hook=_unique)
    export, = manifest["exports"]
    ref, = [x for x in export["files"] if x["file"] == "security_master.csv"]
    end = instant(manifest["finished_at"])
    require(manifest["status"] == "VALIDATED_SNAPSHOT" and manifest["dataset"] == "security_master"
            and manifest["requested_report_date"] == end.date().isoformat() == signal
            and instant(manifest["started_at"]) <= end <= cutoff
            and export["source_url"].startswith("https://api.bseindia.com/BseIndiaAPI/api/ListofScripData_new/w?"),
            "Undated or late active list")
    raw = saved.get(path, ref["file"], cutoff)
    require(len(raw) == ref["bytes"] and digest(raw) == ref["sha256"], "Active list changed")
    result = {}
    for r in csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))):
        code = r["SCRIP_CD"].strip()
        require(r["Status"] == "Active" and code not in result
                and re.fullmatch(r"\d{6}", code), "Ambiguous active listing")
        isin = r["ISIN_NUMBER"].strip()
        result[code] = dict(isin=isin if valid_isin(isin) else "", group=r["GROUP"].strip(),
                            issuer=r["Issuer_Name"].strip(), flag="A", segment=r["Segment"].strip())
    require(len(result) == export["rows"] > 0, "Incomplete active list")
    return result, dict(day=signal, as_of=end.isoformat(), sha256=ref["sha256"], count=len(result))


def resolve(code, active, listed, ctx, conflicts):
    current, older = active.get(code), listed.get(code)
    a, b = (current or {}).get("isin"), (older or {}).get("isin")
    info = current or older or {}
    isin = a if current else b
    group = info.get("group") or ""
    holds = []
    if not isin or not valid_isin(isin):
        holds.append("missing_isin")
    if current and older and (a != b or older["flag"] != "A" or current["group"] != older["group"]):
        holds.append("master_disagreement")
    if code in ctx.events or code in ctx.conflicts or code in conflicts:
        holds.append("review_lifecycle")
    if not current:
        holds.append("dated_master_only")
    if (older or {}).get("flag") == "S":
        holds.append("suspended_at_snapshot")
    if info.get("flag") != "A":
        holds.append("active_status_unverified")
    if current and current.get("segment") != "Equity":
        holds.append("segment_review")
    if group == "IF" or not re.fullmatch(r"INE[A-Z0-9]{4}01[A-Z0-9]{2}[0-9]", isin or ""):
        holds.append("ordinary_equity_unverified")
    if not group or group in {"Y", "TS"}:
        holds.append("series_review")
    day = ctx.signal if current else (ctx.bse.day.isoformat() if older and ctx.bse else None)
    return dict(code=code, issuer=info.get("issuer", ""), group=group, isin=isin or None,
                dated_isin=b or None, day=day, holds=holds, source="active" if current else
                "regulatory" if older else "unobserved", access_clearance=False)


def bind_notices(staged, ctx, active, listed, conflicts):
    bindings = {}
    refs = staged.bse_announcement_listings
    for ann in staged.bse_announcements:
        code = str(ann.get("SCRIP_CD") or "").strip()
        if not re.fullmatch(r"\d{6}", code) or code in bindings:
            continue
        row = resolve(code, active, listed, ctx, conflicts)
        sec = refs.get(code)
        if sec and row["isin"] and sec.isin != row["isin"]:
            row["holds"].append("price_identity_conflict")
        if not row["isin"] and sec and row["source"] == "unobserved":
            # Never replace a separately proven dated listing with a missing reference.
            continue
        if row["holds"] or code in refs and sec is None:
            if code in refs and sec is None:
                row["holds"].append("ambiguous_listing")
            refs[code] = None
        elif sec is None and row["issuer"]:
            # Research-only fallback. No insertion into the price universe.
            refs[code] = SecurityIdentifier(issuer_name=row["issuer"], exchange="BSE",
                    ticker=code, series=row["group"], isin=row["isin"], segment="Restricted")
            row["fallback"] = True
        bindings[code] = row
    return bindings


def _weekly(saved, cutoff):
    choices = []
    limit = cutoff.astimezone(IST).date().isoformat()
    for f in saved.index(("weekly_ownership",), False):
        m = re.fullmatch(r"recovery_index_(\d{4}-\d\d-\d\d)_([a-f0-9]{64})\.json", f["name"])
        if m and m[1] <= limit and instant(f["modifiedTime"]) <= cutoff:
            choices.append((m[1], "recovery", f))
    path = ("staging", "ingest-weekly")
    for folder in saved.index(path, True):
        day = folder["name"]
        if re.fullmatch(r"\d{4}-\d\d-\d\d", day) and day <= limit:
            choices.append((day, "weekly", folder))
    require(choices, "No weekly index")
    newest = max(x[0] for x in choices)
    items = [x for x in choices if x[0] == newest]
    if any(x[1] == "recovery" for x in items):
        items = [x for x in items if x[1] == "recovery"]
    (day, kind, f), = items
    if kind == "weekly":
        path = path + (day, "bse_weekly", "shareholding")
        m = json.loads(saved.get(path, "manifest.json", cutoff), object_pairs_hook=_unique)
        req, = m["requests"]
        at = instant(req["retrieved_at"])
        require(m["dataset"] == "shareholding" and m["requested_report_date"] == day
                and m["status"] in {"VALIDATED_SNAPSHOT", "VALIDATED_DATED_RECORDS"}
                and req["file"] == "shareholding_one_year.json" and req["http_status"] == 200
                and req["url"].startswith("https://api.bseindia.com/BseIndiaAPI/api/Corp_Shareholding_ng/")
                and at <= instant(m["finished_at"]) <= cutoff, "Unverified weekly receipt")
        blob = saved.get(path, req["file"], cutoff)
        require(len(blob) == req["bytes"] and digest(blob) == req["sha256"], "Changed weekly source")
    else:
        at = instant(f["modifiedTime"])
        blob = saved.get(("weekly_ownership",), f["name"], cutoff)
        require(digest(blob) == f["name"][-69:-5], "Changed recovery index")
    require(at.date().isoformat() == day and len(blob) < 64 * 1024**2, "Unexpected observation")
    rows = json.loads(blob, object_pairs_hook=_unique)["Table"]
    require(rows and (kind != "weekly" or len(rows) == m["exports"][0]["rows"]), "Short index")
    return rows, dict(sha256=digest(blob), as_of=at.isoformat(), source=kind, entries=len(rows))


def normalize(s):
    return " ".join((s or "").casefold().split())


def hierarchy(base, rows, source, active, listed, ctx, conflicts):
    """Retain prior codes. Only a single exact leaf with a verified identity can propose a chain."""
    require(base["status"] == "HISTORICAL_ONLY", "Missing validated taxonomy")
    definitions, by_code = defaultdict(set), {}
    for isin, row in base["by_isin"].items():
        definitions[normalize(row["basic_industry"])].add(tuple(row[k] for k in CODES + LABELS))
        if row["bse"]:
            by_code[row["bse"]] = isin
    names = defaultdict(set)
    for entry in rows:
        code = str(entry["FLD_ScripCode"])
        require(re.fullmatch(r"\d{6}", code), "Bad code")
        names[code].add(normalize(entry["industry_name"]))
    result = {}
    for code, labels in names.items():
        ref = resolve(code, active, listed, ctx, conflicts)
        isin = ref["isin"]
        field = next(iter(labels)) if len(labels) == 1 else ""
        paths = definitions.get(field, set())
        old = base["by_isin"].get(isin)
        chain = None
        if not field or len(paths) != 1:
            state = "LABEL_HOLD"
        elif ref["holds"] or by_code.get(code, isin) != isin or (old and old["bse"] != code):
            state = "IDENTITY_HOLD"
        else:
            chain = dict(zip(CODES + LABELS, next(iter(paths))))
            if old and old["basic_code"] != chain["basic_code"]:
                state = "CHANGE_REVIEW"
            elif old:
                state = "RECONFIRMED_OBSERVATION"
            else:
                state = "NEW_PROVISIONAL"
        result[code] = dict(isin=isin, label=field, state=state, path=chain)
    repeated = Counter(v["isin"] for v in result.values() if v["isin"])
    for item in result.values():
        if item["isin"] and repeated[item["isin"]] > 1:
            item.update(state="IDENTITY_HOLD", path=None)
    return dict(source=source, historical_reference=base["reference_sha256"],
                counts=dict(Counter(v["state"] for v in result.values())), rows=result,
                effective_date_proven=False, scope="BSE index observation only. No backdating or trading permission.")


def version(client, saved, kind, content):
    """Immutable, content-addressed, read back before reporting success."""
    raw = encoded(content)
    key = "sop_v3_observation_" + kind + "_" + digest(raw) + ".json.gz"
    files = [r for r in saved.index(FOLDER, False) if r["name"] == key]
    if files:
        item, = files
        uid = item["id"]
    else:
        folder, = [x["id"] for x in saved.index((), True) if x["name"] == "processed"]
        require(getattr(saved, "failures", 0) < 2, "Drive read limit")
        uid, _ = client.create_bytes(folder, key, gzip.compress(raw, mtime=0), mimetype="application/gzip")
    b = saved._call(client.download_bytes, uid)
    with gzip.GzipFile(fileobj=io.BytesIO(b)) as stream:
        require(stream.read(len(raw)+1) == raw, "Observation readback failed")
    return dict(id=uid, name=key, sha256=digest(raw), reused=bool(files))


def safeguards(saved, cutoff):
    prefix = "sop_v3_observation_holds_"
    files = [f for f in saved.index(FOLDER, False) if f["name"].startswith(prefix)
             and instant(f["modifiedTime"]) <= cutoff]
    if not files:
        return set()
    holds = set()
    for f in files:
        with gzip.GzipFile(fileobj=io.BytesIO(saved.get(FOLDER, f["name"], cutoff))) as z:
            raw = z.read(2_000_001)
        require(len(raw) <= 2_000_000, "Oversize exception file")
        require(f["name"] == prefix + digest(raw) + ".json.gz", "Invalid hold file")
        obj = json.loads(raw, object_pairs_hook=_unique)
        require(obj["policy"] == POLICY and instant(obj["observed"]) <= cutoff, "Unknown exception set")
        for row in obj["exceptions"]:
            require(re.fullmatch(r"\d{6}", row["code"]) and row["reason"], "Unknown exception")
            holds.add(row["code"])
    return holds


def prepare(staged, client, saved, ctx, cutoff):
    if not client:
        return
    result = dict(policy=POLICY, status="HELD", issues=[], access_clearance=False, forecast_credit=False)
    staged.reference_refresh = result
    try:
        active, meta = active_snapshot(saved, ctx.signal, cutoff)
        result["active"] = meta
    except Exception as exc:
        active = {}
        result["issues"].append("active/" + type(exc).__name__)
    listed = getattr(ctx, "regulatory_rows", {})
    result["regulatory_sha256"] = ctx.bse.sha256 if ctx.bse else None
    try:
        blocked = safeguards(saved, cutoff)
        result["bindings"] = bind_notices(staged, ctx, active, listed, blocked)
        result["status"] = "OBSERVED" if active else "HISTORICAL_ONLY"
        staged.reference_inputs = saved, active, listed, ctx, blocked
    except Exception as exc:
        result["issues"].append("identity/" + type(exc).__name__)
        for event in staged.bse_announcements:
            staged.bse_announcement_listings[str(event.get("SCRIP_CD") or "").strip()] = None


def refresh(staged, client, cutoff):
    audit = getattr(staged, "reference_refresh", None)
    if not audit or not hasattr(staged, "reference_inputs"):
        return
    saved, active, listed, ctx, blocked = staged.reference_inputs
    try:
        index, source = _weekly(saved, cutoff)
        result = hierarchy(staged.four_levels, index, source, active, listed, ctx, blocked)
        doc = dict(policy=POLICY, active=audit.get("active"), regulatory=audit["regulatory_sha256"],
                   signal=ctx.signal, **result)
        audit["classification"] = {k: v for k, v in result.items() if k != "rows"}
        prior = staged.four_levels["by_isin"]
        audit["classification"]["receipt"] = version(client, saved, "levels", doc)
        audit["classification"]["by_isin"] = {
            row["isin"]: [code, row["path"]["basic_code"]]
            for code, row in result["rows"].items() if row["state"] == "RECONFIRMED_OBSERVATION"}
        audit["classification"]["review"] = {
            code: row for code, row in result["rows"].items()
            if row["state"] in {"CHANGE_REVIEW", "LABEL_HOLD", "NEW_PROVISIONAL"}}
        audit["classification"]["not_observed"] = len(set(prior) - {
            row["isin"] for row in result["rows"].values()})
    except Exception as exc:
        audit["issues"].append("taxonomy/" + type(exc).__name__)
    try:
        events = [(str(x.get("NEWSID") or ""), str(x.get("SCRIP_CD") or ""))
                  for x in staged.bse_announcements]
        if events:
            require(staged.bse_announcement_evidence.get("status") == "VERIFIED_EXPORT"
                    and all(k and c in audit["bindings"] for k, c in events)
                    and len({k for k, c in events}) == len(events), "Unverified events")
            doc = dict(policy=POLICY, signal=ctx.signal, active=audit.get("active"),
                       regulatory=audit["regulatory_sha256"], bindings=audit["bindings"],
                       news=sorted(events), access_clearance=False)
            audit["receipt"] = version(client, saved, "identity", doc)
    except Exception as exc:
        audit["issues"].append("receipt/" + type(exc).__name__)
    if audit["issues"]:
        audit["status"] = "PARTIAL"


def route_controls(doc):
    """Give the consumer a per-route evidence check. Never upgrade the source status."""
    triage = doc.get("triage_summary") or {}
    pending = triage.get("pending_items") or []
    reference = doc.get("disclosure_identity") or {}
    levels = (doc.get("four_levels") or {}).get("refresh") or {}
    audit = (doc.get("research_follow_up") or {}).get("market", {}).get("routes", {})
    from titan.pipeline.route_scope import market_scope, issuer_only
    measured = market_scope(doc.get("momentum_scan") or {})
    coverage = {row["route_id"]: row for row in doc["routes_coverage"]}
    rows = {}
    for k in range(1, 10):
        key = str(k)
        row = coverage.get(k, {})
        gaps, reviews = [], []
        if row.get("status") != "Done":
            gaps.append("source_coverage_incomplete")
        if any(not str(row.get(a) or "").strip() for a in ("scope", "source", "window")):
            gaps.append("scope_or_source_missing")
        if k <= 4:
            gaps.extend(measured[key]["issues"])
        if k == 5:
            if not reference or reference.get("issues") or (
                    reference.get("bindings") and not reference.get("receipt")):
                gaps.append("check_identity_receipt")
            if any(x.get("source") == "BSE_ANNOUNCEMENTS" and x.get("is_consequential", True)
                   for x in pending):
                reviews.append("disclosure_review_pending")
        if k == 6 and any(x.get("source") == "NSE_BULK_BLOCK_DEALS" for x in pending):
            reviews.append("deal_review_pending")
        if k == 7 and audit.get("7", {}).get("complete_universe_verified") is not True:
            gaps.append("broker_originals_incomplete")
        if k == 8:
            if not levels.get("receipt") or levels.get("effective_date_proven") is not True:
                gaps.append("classification_effective_date_unverified")
            if audit.get("8", {}).get("global_verified") is not True:
                gaps.append("global_context_incomplete")
        if k == 9 and (doc.get("listing_scope") or {}).get("holds"):
            reviews.append("listing_restrictions_pending")
        rows[key] = dict(status=row.get("status", "Unavailable"), gaps=gaps+reviews,
                         coverage_gaps=gaps, review_holds=reviews)
        if k <= 4:
            rows[key]["measurements"] = measured[key]
    return dict(routes=rows, pending_checks=sum(bool(v["gaps"]) for v in rows.values()),
                coverage_pending=sum(bool(v["coverage_gaps"]) for v in rows.values()),
                review_pending=sum(bool(v["review_holds"]) for v in rows.values()),
                issuer_only=issuer_only(reference.get("bindings") or {}),
                trade_clearance=False, forecast_credit=False)
