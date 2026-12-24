"""Append research evidence without changing a frozen report or issuing decisions."""
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from math import isfinite
from pathlib import Path
import json
import re

from titan.pipeline.research_ledger import queue_result


SEED = "sop_v3_review_seed_"
VERSION = "TITAN_RESEARCH_JOIN_1"
IST = timezone(timedelta(hours=5, minutes=30))
BSE = "BSE_ANNOUNCEMENTS"
HEX = re.compile("[a-f0-9]{64}")
NO_CREDIT = dict(trade_clearance=False, forecast_credit=False)


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      allow_nan=False, separators=(",", ":")).encode()


def digest(data):
    return sha256(data).hexdigest()


def check(ok, message):
    if not ok:
        raise ValueError(message)


def instant(value):
    date = datetime.fromisoformat(value)
    return date if date.tzinfo else date.replace(tzinfo=IST)


def review_seed(directory, as_of):
    """One immutable input. A conflicting copy is never selected by file order."""
    files = list(Path(directory).glob(SEED + "*.json"))
    if not files:
        return None
    check(len(files) == 1, "Ambiguous review seed")
    path, = files
    raw = path.read_bytes()
    check(path.name == SEED + digest(raw) + ".json", "Review seed checksum")
    obj = json.loads(raw)
    check(obj["version"] == VERSION and obj["status"] == "PRELIMINARY" and
          obj["trade_clearance"] is obj["forecast_credit"] is False and
          obj["decisions_issued"] == 0, "Invalid seed scope")
    return obj if instant(obj["prepared"]) <= instant(as_of) else None


def notice_map(doc):
    index = {}
    for row in doc.get("incoming_evidence", {}).get("bse_announcements", {}).get("rows", []):
        key = row["news_id"].lower()
        index[key] = row if key and key not in index else None
    return index


def identity(q, ann):
    key = q["source_record_id"].lower()
    a = ann.get(key)
    if (not a or not re.fullmatch(r"\d{6}", a["scrip_code"])
            or q["attachment"] != a["attachment"] or q["public_time"] != a["news_dt"]):
        return None
    isin = q["security"]["isin"]
    if not ((isin == a["isin"] and re.fullmatch("IN[A-Z0-9]{10}", isin)) or
            (not a["isin"] and isin == "UNRESOLVED:" + a["scrip_code"])):
        return None
    return digest(encode([key, a["scrip_code"], isin, q["attachment"], q["public_time"],
                          a["subject"], a["exchange_summary"], q["event_summary"],
                          q["exact_unanswered_question"]]))


def link(q, row, ann):
    """Exact issuer, time, filename and question. Never reuse a company-level answer."""
    item = ann.get(q["source_record_id"].lower())
    token = identity(q, ann)
    check(token and row["notice"] == item["news_id"].lower()
          and row["scrip"] == item["scrip_code"] and row["public_time"] == q["public_time"]
          and (row["isin"] == q["security"]["isin"] or
               q["security"]["isin"] == "UNRESOLVED:" + row["scrip"]),
          "Filing identity")
    if q["attachment"] and row["status"] != "Pending":
        url = row["source_url"]
        check(HEX.fullmatch(row["document_sha256"]) and
              re.fullmatch(r"https://www\.bseindia\.com/xml-data/corpfiling/(AttachLive|AttachHis)/"
                           + re.escape(q["attachment"]), url), "Filing proof")
    return dict(row, decision_id=q["decision_id"], event_id=q["event_id"],
                pending_id=q["pending_id"], binding=token)


def ownership(doc):
    """Match source fields independently of displayed order. Do not infer beneficial positions."""
    evidence = doc.get("incoming_evidence", {})
    quotes = defaultdict(list)
    for name in ("bulk_deals", "block_deals"):
        for r in evidence.get(name, {}).get("rows", []):
            key = (name, r["deal_date"], r["symbol"], r["client_name"], r["side"], r["quantity"])
            quotes[key].append(r["trade_price"])
    rows = []
    pending = [q for q in doc["triage_summary"]["pending_items"]
               if q["source"] == "NSE_BULK_BLOCK_DEALS"]
    tasks = doc.get("evidence_tasks", {}).get("ownership", {})
    refs = Counter(ref for q in pending for ref in q["source_record_id"].split("|"))
    for q in pending:
        asset = q["security"]
        result = dict(listing=asset, decision_id=q["decision_id"], status="Pending",
                      reason="Holdings unverified", next_check=q["next_checkpoint"], **NO_CREDIT)
        try:
            legs = tasks[q["pending_id"]]["legs"]
            check(asset["exchange"] == "NSE" and legs and
                  Counter(x["ref"] for x in legs) == Counter(q["source_record_id"].split("|")),
                  "Unmatched source legs")
            grouped = defaultdict(dict)
            for x in legs:
                day, name, line = x["ref"].split("/")
                check(refs[x["ref"]] == 1 and day == doc["momentum_scan"]["signal_session"]
                      and line.isdecimal() and int(line) > 0 and x["side"] in ("BUY", "SELL")
                      and type(x["quantity"]) is int and x["quantity"] > 0, "Leg identity")
                key = (name, day, asset["ticker"], x["client"], x["side"], x["quantity"])
                price, = quotes[key]
                group = grouped[(*key[3:], price)]
                check(isfinite(price) and price > 0 and name not in group, "Ambiguous trade")
                group[name] = x["ref"]
            matches = [dict(client=k[0], side=k[1], quantity=k[2], trade_price_inr=k[3],
                            sources=sorted(g.values()), overlap=len(g) == 2) for k, g in grouped.items()]
            result.update(legs=matches, original_rows=len(legs), overlap=len(legs)-len(matches),
                          reason="Disclosed flows matched. Independent holdings remain unverified.")
        except (KeyError, ValueError, TypeError, AttributeError):
            result["reason"] = "Source legs missing or ambiguous"
        rows.append(result)
    return rows


def response(doc, q, row):
    scan = doc.get("momentum_scan") or {}
    fields = ("exchange", "ticker", "series", "isin")
    asset = q["security"]
    candidates = [item["evidence"] for item in scan.get("observations", [])
                  if all(item["evidence"].get(k) == asset.get(k) for k in fields)]
    if len(candidates) == 1:
        v, = candidates
        if (v.get("adjustment_verified") is True and v["signal_session"] == scan["signal_session"]
                and v.get("previous_close") and v.get("close")
                and all(isfinite(v[k]) and v[k] > 0 for k in ("close","previous_close"))):
            pct = 100 * (v["close"] / v["previous_close"] - 1)
            row["extension_review"] = pct >= 5
            return (f"{v['exchange']} {v['ticker']} {v['signal_session']} {pct:+.2f}%. "
                    "The session may precede or overlap publication. No causality inferred.")
    return "No comparable same-listing market response verified. Timing and magnitude remain unknown."


def pending_filing(q, a, reason):
    return dict(decision_id=q["decision_id"], pending_id=q["pending_id"], event_id=q["event_id"],
                notice=q["source_record_id"].lower(), isin=q["security"]["isin"], status="Pending",
                scrip=(a or {}).get("scrip_code", ""), public_time=q["public_time"], reason=reason,
                next_check=q["next_checkpoint"], **NO_CREDIT)


def bind_proof(doc, q, a, proof):
    from titan.pipeline.filing_review import assess
    meta = proof["row"]
    check(q["security"]["isin"] == a["isin"] and a["isin"]
          and meta["code"] == a["scrip_code"] and meta["news"] == a["news_id"].lower()
          and meta["attachment"] == a["attachment"] and meta["subject"] == a["subject"]
          and instant(meta["public"]) == instant(a["news_dt"]), "Different disclosure")
    pages = proof["page_text"]
    check(proof["pages"] == len(pages) and pages and not proof["sparse_pages"]
          and all(isinstance(p, str) and 80 <= len("".join(p.split())) and len(p)<12000
                  for p in pages), "Incomplete text")
    v = assess(dict(meta, isin=a["isin"], summary=a["exchange_summary"]),
               dict(pages=[" ".join(p.split()) for p in pages], count=len(pages), complete=True),
               a["news_dt"])
    row = pending_filing(q, a, v.get("reason", "Unverified body"))
    row.update(document_sha256=proof["sha256"], source_url=meta["url"],
               subject=a["subject"], pages=len(pages), review_source="Archive readback")
    if v["status"] in ("Assessed", "Routine"):
        row.pop("reason")
        row.update(v)
        row["prior_response"] = response(doc, q, row)
    return row


def join(doc, technical, as_of, *, seeds=(), proofs=None, saved_filings=None, saved_flows=None):
    """Return one new dated receipt. Source objects and previous dispositions remain immutable."""
    proofs = proofs or {}
    run = doc["run_metadata"]["run_id"]
    ann = notice_map(doc)
    qs = doc["triage_summary"]["pending_items"]
    filings, conflicts = [], set()
    filings_by_key = {}
    for seed in seeds:
        if seed is None or instant(seed["prepared"]) > instant(as_of):
            continue
        check(seed["version"] == VERSION and seed["status"] == "PRELIMINARY"
              and seed["trade_clearance"] is seed["forecast_credit"] is False
              and seed["decisions_issued"] == 0, "Foreign review type")
        for v in seed["filings"]:
            if v["status"] == "Pending":
                continue
            token = v["binding"]
            old = filings_by_key.setdefault(token, (seed["parent"], v))[1]
            if any(old.get(k) != v.get(k) for k in ("document_sha256", "status", "facts", "mechanism",
                                                    "direction", "opposing", "gaps", "next_check")):
                conflicts.add(token)
    for q in qs:
        if q["source"] != BSE:
            continue
        key = q["source_record_id"].lower()
        a = ann.get(key)
        token = identity(q, ann)
        proof = proofs.get(key)
        prior = filings_by_key.get(token)
        if saved_filings is not None:
            r = link(q, saved_filings[q["decision_id"]], ann)
        else:
            try:
                check(token and token not in conflicts and instant(q["public_time"]) <= instant(as_of),
                      "Missing, conflicting or future notice")
                check(key not in proofs or proof, "Inconsistent receipt")
                if prior:
                    origin, v = prior
                    check(not proof or proof["sha256"] == v.get("document_sha256"), "Changed body")
                    if origin != run:
                        check(q["attachment"] and a["isin"] == v["isin"] and
                              not v.get("linked_reply") and not v.get("event_group"),
                              "Reconcile linked evidence in the new session")
                    r = link(q, v, ann)
                    check(r["binding"] == v["binding"], "Changed question")
                    r["carried_from"] = origin
                    if origin != run:
                        r["prior_response"] = response(doc, q, r)
                        if r["prior_response"].startswith("No comparable"):
                            r.pop("extension_review", None)
                elif proof:
                    r = link(q, bind_proof(doc, q, a, proof), ann)
                else:
                    r = pending_filing(q, a, "No complete matched filing review")
            except (KeyError, ValueError, TypeError, AttributeError, ArithmeticError, IndexError) as exc:
                r = pending_filing(q, a, str(exc) if isinstance(exc, ValueError) else "Invalid review")
        filings.append(r)
    flows = ownership(doc) if saved_flows is None else saved_flows
    final = queue_result(doc, technical, filings, flows)
    check(len(final["rows"]) == len(set(r["research_key"] for r in final["rows"])) == len(qs),
          "Queue accounting")
    return dict(final, version=VERSION, prepared=as_of, filings=filings, ownership=flows,
                technical_sha256=digest(encode(technical)), original_preserved=True,
                route_status=[v.get("status") for v in doc.get("routes_coverage", [])])


def summary(obj):
    return {k:obj[k] for k in ("parent", "counts", "status", "prepared", "trade_clearance",
                              "forecast_credit", "decisions_issued", "version")}
