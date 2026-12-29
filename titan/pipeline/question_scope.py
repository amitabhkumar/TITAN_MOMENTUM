"""Apply a predeclared continuity rule to the union of discovery items.

No primary answer is inferred. A carry is a warning outside this run's work,
never a disposition. Missing coverage remains an independent completion gate.
"""
from collections import defaultdict
from datetime import date
import re

from titan.pipeline.primary_evidence import check, digest, instant
from titan.pipeline.review_followup import ISIN, UTC_OFFSET

GROUPS = ("pending_items", "routine_items", "headline_decisions", "flagged_decisions",
          "developing_restriction_items", "rejected_thesis_items")
POLICY = "V1_CURRENT_UNION_PARENT_OR_NEW_EVIDENCE"


def _get(obj, key):
    return obj[key] if isinstance(obj, dict) else getattr(obj, key)


def _validate(ledger, *, allow_archive_gap=False):
    check(ledger["status"] == "LOADED")
    primary = ledger["primary"]
    qs = {q["id"]: q for q in ledger["questions"]}
    check(len(qs) == len(ledger["questions"]) and primary["status"] in ("CHECKED", "NO_ADMITTED_SOURCE")
          and (allow_archive_gap or (not primary.get("archive_hold")
                                     and not primary.get("missing_or_ambiguous_archives")))
          and set(primary["issues"]) <= qs.keys() and set(primary["resolved"]) <= qs.keys()
          and not set(primary["issues"]).intersection(primary["resolved"])
          and (not primary["resolved"] or primary["status"] == "CHECKED"))
    for key, answer in primary["resolved"].items():
        check(answer["id"] == key and re.fullmatch("[0-9a-f]{64}", answer["source_sha256"]))
    return qs


def warnings(ledger, sec):
    """Guard the issuer before list placement. Preserve the actual access label."""
    if ledger is None:
        return []
    try:
        qs = _validate(ledger)
        return [k + " " + q["kind"] + " pending. " + q["required"]
                for k, q in qs.items() if k not in ledger["primary"]["resolved"]
                and (q["isin"] == sec.isin or q["ticker"].upper() == sec.ticker.upper())]
    except (AttributeError, KeyError, TypeError, ValueError):
        return ["Prior question inventory unverified. Review before selection."]


def _inventory(report, add, prefix):
    items = 0
    for group in GROUPS:
        for row in _get(report, group):
            sec = _get(row, "security")
            add(_get(sec, "isin"), _get(sec, "ticker"), prefix + group)
            items += 1
    acc = _get(report, "accounting")
    check(items == _get(acc, "unique_items") and items <= _get(acc, "raw_items"))
    scan = _get(report, "momentum_scan")
    if scan:
        for obs in _get(scan, "observations"):
            sec = _get(obs, "evidence")
            add(_get(sec, "isin"), _get(sec, "ticker"), prefix + "momentum")
    return scan


def classify(ledger, report, staged, signal, cutoff, *, parent=None, morning=False):
    """Only consume the fresh in-memory inventory. Never load a supplied exemption list."""
    held = dict(policy=POLICY, status="HELD", blocks_completion=True)
    try:
        qs = _validate(ledger, allow_archive_gap=True)
        primary = ledger["primary"]
        start = instant(ledger["recorded_at"])
        check(start <= instant(ledger["published"]) <= cutoff and date.fromisoformat(signal)
              <= cutoff.astimezone(UTC_OFFSET).date())
        if primary.get("archive_hold") or primary.get("missing_or_ambiguous_archives"):
            return dict(held, reason="ARCHIVE_COVERAGE_HELD", ledger_sha256=ledger["sha256"],
                        input_count=len(qs), pending=len(qs) - len(primary["resolved"]),
                        archive_hold=primary.get("archive_hold"),
                        archive_ids=primary.get("missing_or_ambiguous_archives", []),
                        evidence_issue_ids=sorted(primary["issues"]),
                        next_check="Verify each archive receipt and original filing before reassessment.")
        by_isin, by_symbol, by_id = defaultdict(set), defaultdict(set), defaultdict(set)
        gaps = set()

        def add(isin, symbol, reason):
            if not re.fullmatch(ISIN, str(isin or "")):
                gaps.add("unmapped_identity")
            else:
                by_isin[isin].add(reason)
            if symbol:
                by_symbol[symbol.upper()].add(reason)

        scan = _inventory(report, add, "current.")
        if not scan or _get(scan, "signal_session") != signal:
            gaps.add("unverified_market_scope")
        else:
            v = _get(scan, "validation")
            n = _get(scan, "listing_count")
            if not (n > 0 and v["expected_primary"] == v["supplied"] == n
                    and v["signal_session"] == signal and not v.get("held")):
                gaps.add("incomplete_market_inventory")
        if morning:
            if parent is None:
                gaps.add("missing_parent")
            else:
                _inventory(parent, add, "parent.")
        status = staged.bse_announcement_evidence.get("status")
        if status != ("VERIFIED_EXPORT" if staged.bse_announcements else "VERIFIED_ZERO"):
            gaps.add("unverified_filings")
        for row in staged.bse_announcements:
            sec = staged.bse_announcement_listings.get(str(row.get("SCRIP_CD") or "").strip())
            evidence = getattr(staged, "reference_refresh", {}).get("bindings", {}).get(
                str(row.get("SCRIP_CD") or "").strip(), {})
            historical = evidence.get("isin")
            if set(evidence.get("holds", [])).intersection(
                    {"review_lifecycle", "price_identity_conflict", "ambiguous_listing", "master_disagreement"}):
                historical = None
            add(getattr(sec, "isin", None) or historical, getattr(sec, "ticker", None), "filing")
        for row in staged.nse_deals:
            by_symbol[row.symbol.upper()].add("deal")
        for action in staged.ca_events:
            symbol = action.get("SYMBOL") or action.get("Symbol") or action.get("symbol")
            isin = action.get("ISIN") or action.get("isin")
            if isin:
                add(isin, symbol, "corporate_action")
            elif symbol:
                by_symbol[symbol.strip().upper()].add("corporate_action")
            else:
                gaps.add("unmapped_action")
        ctx = staged.listing_context
        if not ctx.register_sha or not ctx.nse or not ctx.bse:
            gaps.add("unverified_identity_reference")
        for pair in ctx.conflicts.values():
            for isin in pair:
                by_isin[isin].add("identity_hold")
        for item in (primary.get("case_intake") or {}).get("receipts", []):
            check(item["id"] in qs)
            by_id[item["id"]].add("source_lead")
        for key in primary["issues"]:
            by_id[key].add("evidence_issue")
        if staged.price_load_errors:
            gaps.add("price_input_hold")
        decisions = []
        for key, q in qs.items():
            if key in primary["resolved"]:
                continue
            isin, ticker = q["isin"], q["ticker"].upper()
            reasons = by_isin[isin] | by_symbol[ticker] | by_id[key]
            if start.astimezone(UTC_OFFSET).date().isoformat() >= signal:
                reasons.add("within_window")
            if q["kind"] == "Ownership":
                for ref in q["source"].split("|"):
                    check(re.fullmatch(r"\d{4}-\d\d-\d\d/(?:block|bulk)_deals/\d+", ref))
                    if date.fromisoformat(ref[:10]) >= date.fromisoformat(signal):
                        reasons.add("current_deal")
            elif q["kind"] in ("Issuer", "Settlement"):
                # No dated transaction references or independent materiality decision.
                reasons.add("unverified_event_scope")
            else:
                raise ValueError("Unknown case kind")
            state = "REVIEW" if reasons else ("SCOPE_HELD" if gaps else "CARRY")
            decisions.append(dict(id=key, ticker=ticker, isin=isin, state=state,
                                  reasons=sorted(reasons) or sorted(gaps) or ["prior_deal_outside_current_union"],
                                  next_check="Before issuer use or on a matching filing, deal or primary receipt."))
        blocking = [r["id"] for r in decisions if r["state"] != "CARRY"]
        check(len(decisions) + len(primary["resolved"]) == len(qs))
        return dict(policy=POLICY, status="CHECKED", signal=signal, cutoff=cutoff.isoformat(),
                    gaps=sorted(gaps), ledger_sha256=ledger["sha256"], input_count=len(qs),
                    decisions=decisions, evidence_resolved=sorted(primary["resolved"]),
                    blocking=blocking, blocks_completion=bool(blocking or gaps), pending=len(decisions),
                    carried=len(decisions)-len(blocking), decisions_sha256=digest(decisions))
    except (KeyError, TypeError, AttributeError, ValueError, OverflowError) as exc:
        return dict(held, reason=type(exc).__name__)


def apply_scope(staged, triage, signal, cutoff, **kw):
    ledger = staged.open_questions
    result = classify(ledger, triage, staged, signal, cutoff, **kw)
    ledger["report_scope"] = result
    if result.get("reason") == "ARCHIVE_COVERAGE_HELD":
        return True, (f"Prior questions held. {result['pending']} open, "
                      f"{len(result['archive_ids'])} missing, ambiguous or late filing archives, "
                      f"{len(result['evidence_issue_ids'])} questions with evidence issues. "
                      "Review archive receipts and original filings before issuer use.")
    if result["status"] != "CHECKED":
        return True, "Prior question inventory or scope unverified. Retain all prior warnings."
    names = sorted({r["ticker"] for r in result["decisions"] if r["state"] != "CARRY"})
    note = (f"Prior research has {len(result['blocking'])} blocking and {result['carried']} monitored questions. "
            "Check the digest for evidence and next steps before issuer use.")
    if names:
        note += " Held for review — " + ", ".join(names) + "."
    return result["blocks_completion"], note
