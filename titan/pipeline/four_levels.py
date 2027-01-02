"""Join historical issuer classifications to dated evidence, never to trade permissions."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from io import BytesIO
import gzip
import json
import math
import re
from zoneinfo import ZoneInfo

from titan.pipeline.review_followup import SERIES

IST = ZoneInfo("Asia/Kolkata")
PREFIX = "sop_v3_four_levels_"
LIMIT = 12 * 1024 * 1024
CODES = ("macro_code", "sector_code", "industry_code", "basic_code")
LABELS = ("macro_economic_sector", "sector", "industry", "basic_industry")


def _unique(items):
    value = dict(items)
    if len(value) != len(items):
        raise ValueError("Duplicate reference key")
    return value


def _valid(code, row, published):
    basic = row["basic_code"]
    return (re.fullmatch(r"INE[A-Z0-9]{8}[0-9]", code)
            and re.fullmatch("IN[0-9]{9}", basic)
            and all(row[k] == basic[:n] for k, n in zip(CODES, (4, 6, 8, 11)))
            and all(isinstance(row[k], str) and row[k].strip() for k in LABELS)
            and re.fullmatch("[0-9a-f]{64}", row["evidence_sha256"])
            and row["source"].startswith("https://")
            and datetime.fromisoformat(row["recorded"]) <= published
            and isinstance(row["nse"], list)
            and all(isinstance(s, str) and s.strip() == s and s for s in row["nse"])
            and len(set(row["nse"])) == len(row["nse"])
            and (row["bse"] == "" or re.fullmatch(r"[0-9]{6}", row["bse"]))
            and (row["nse"] or row["bse"]))


def load(client, staged, cutoff):
    if not client or not cutoff:
        return {"status": "UNAVAILABLE"}
    try:
        files = client.list_files(client.ensure_folder("processed"))
        choices = [r for r in files if r["name"].startswith(PREFIX)]
        if not choices:
            return {"status": "UNAVAILABLE"}
        # An update is an additional immutable version, never a folder-order choice.
        available = [(datetime.fromisoformat(r["modifiedTime"]), r) for r in choices]
        available = [(t, r) for t, r in available if t <= cutoff]
        if not available:
            return {"status": "REJECTED", "reason": "NO_VERSION_AT_CUTOFF"}
        latest = max(t for t, r in available)
        [item] = [r for t, r in available if t == latest]
        if item.get("shared") is True:
            raise ValueError("Nonprivate reference")
        name = item["name"][len(PREFIX):]
        published = datetime.fromisoformat(item["modifiedTime"])
        if (not re.fullmatch(r"[0-9a-f]{64}\.json\.gz", name) or published > cutoff
                or cutoff.astimezone(IST).date().isoformat() != staged.session_date):
            raise ValueError("Invalid timestamp or key")
        blob = client.download_bytes(item["id"])
        if len(blob) > LIMIT:
            raise ValueError("Oversized reference")
        with gzip.GzipFile(fileobj=BytesIO(blob)) as stream:
            data = stream.read(LIMIT + 1)
        if len(data) > LIMIT or sha256(data).hexdigest() != name[:64]:
            raise ValueError("Checksum mismatch")
        raw = json.loads(data, object_pairs_hook=_unique)
        by_id = raw["by_isin"]
        prior = getattr(staged, "industry_context", {}) or {}
        if (raw["schema"] != "TITAN_FOUR_LEVELS_1" or not isinstance(by_id, dict) or not by_id
                or not re.fullmatch("[0-9a-f]{64}", raw["source_sha256"])
                or prior.get("status") == "REJECTED"
                or (prior.get("source_sha256") and prior["source_sha256"] != raw["source_sha256"])
                or not all(_valid(k, row, published) for k, row in by_id.items())):
            raise ValueError("Invalid provenance")
        definitions, aliases = {}, {}
        for isin, row in by_id.items():
            for code, label in zip(CODES, LABELS):
                k = (code, row[code])
                if definitions.setdefault(k, row[label]) != row[label]:
                    raise ValueError("Conflicting hierarchy")
            for k in ([("BSE", row["bse"])] if row["bse"] else []) + [("NSE", x) for x in row["nse"]]:
                if aliases.setdefault(k, isin) != isin:
                    raise ValueError("Multiple identities for a listing")
        for key, old in prior.get("matches", {}).items():
            new = by_id[old["isin"]]
            if (key not in new["nse"] or old["sector"] != new["sector"]
                    or old["industry"] != new["basic_industry"]):
                raise ValueError("Conflicting classification")
        return dict(status="HISTORICAL_ONLY", by_isin=by_id, source_sha256=raw["source_sha256"],
                    reference_sha256=name[:64], file_id=item["id"], available=published.isoformat())
    except Exception as exc:
        return dict(status="REJECTED", error=type(exc).__name__)


def _listing(rows, code, venue, symbol):
    r = rows.get(code)
    if not r:
        return "NO_REFERENCE"
    if not symbol or (symbol not in r["nse"] if venue == "NSE" else
                      venue != "BSE" or r["bse"] != symbol):
        return "ALIAS_HOLD"
    return "HISTORICAL_ONLY"


def _matches(staged, expected, rows):
    """Only dated, valid venue rows. Keep the other exchange and other series separate."""
    holds = set(getattr(staged, "momentum_holds", None) or ())
    labels, counts = {}, Counter()
    for venue, bars in (("NSE", staged.nse_equity_rows), ("BSE", staged.bse_equity_rows)):
        def ticker(r):
            return r.symbol if venue == "NSE" else r.scrip_code
        freq = Counter((ticker(r), r.series) for r in bars if r.session_date == expected)
        for r in bars:
            sym, series = ticker(r), r.series
            if (r.session_date != expected or r.bar.session_date != expected
                    or not sym or freq[sym, series] != 1 or not r.validation.is_valid
                    or (venue, sym, series) in holds or series not in SERIES[venue]
                    or sym.endswith(("-RE", "-RT"))
                    or (venue == "NSE" and sym in staged.etf_symbols)
                    or not all(type(v) in (int, float) and math.isfinite(v) and v > 0
                               for v in (r.bar.volume, r.bar.close))):
                counts[venue + "_outside_or_held"] += 1
                continue
            if venue == "NSE":
                ids = staged.deal_listing_isins.get((expected, sym, series), set())
                # The security master is a deal-identity source. A missing
                # master must not mask independently screened EOD identities.
                # Never infer a deal match, or bypass a conflict or a hold.
                q = (getattr(staged, "price_basis", None) or {}).get((venue, sym, series, expected))
                equity = (getattr(staged, "nse_reference_isins", None) or {}).get(sym)
                if q and (ids and ids != {q.isin} or equity and equity != q.isin):
                    counts[venue + "_identity_or_instrument_hold"] += 1
                    continue
                if (not ids and q and q.adjustment_verified and q.close == r.bar.close
                        and q.volume == r.bar.volume and (getattr(staged, "closed_comparison", None)
                        or (equity == q.isin and (q.exchange, q.ticker, q.series, q.signal_session)
                            == (venue, sym, series, expected)))):
                    ids = {q.isin}
                code = next(iter(ids)) if len(ids) == 1 else ""
            else:
                code = r.isin
            if not re.fullmatch("INE[A-Z0-9]{4}01[A-Z0-9]{2}[0-9]", code or ""):
                counts[venue + "_identity_or_instrument_hold"] += 1
                continue
            state = _listing(rows, code, venue, sym)
            counts[venue + "_" + state] += 1
            if state == "HISTORICAL_ONLY":
                labels[venue, sym, series, code] = r.bar.close
    return labels, dict(counts)


def context(staged, digest):
    """Compact normalized rows, with explicit keys for signals and separate open questions."""
    ref = getattr(staged, "four_levels", None) or {"status": "UNAVAILABLE"}
    meta = {k: v for k, v in ref.items() if k != "by_isin"}
    meta.update(access_clearance=False, forecast_credit=False,
                scope="Historical only. No current classification, index membership or peer inference.")
    if ref.get("status") != "HISTORICAL_ONLY":
        return meta
    try:
        rows = ref["by_isin"]
        scan = digest.get("momentum_scan") or {}
        run = digest.get("run_metadata", {})
        expected = (scan.get("signal_session") or
                    (run.get("market_closure") or {}).get("last_completed_normal_session"))
        if not expected:
            raise ValueError("No dated price session")
        labels, counts = _matches(staged, expected, rows)
        ids = {k[3] for k in labels}
        # A predecessor is historical context only. Never change issuer labels,
        # coverage counts or peer membership for the present security.
        prior_context = {}
        for key, proof in (getattr(staged, "split_predecessors", None) or {}).items():
            venue, ticker, series, isin = key
            old = proof["prior_isin"]
            x = rows.get(old)
            if (not x or isin in rows or venue != 'NSE' or isin != proof['current_isin']
                    or not proof['bse'] or x['bse'] != proof['bse'] or ticker not in x['nse']
                    or not proof['prior_date'] < proof['ex_date'] <= expected
                    or datetime.fromisoformat(x["recorded"]).astimezone(IST).date().isoformat() > proof['prior_date']):
                continue
            prior_context["/".join(key)] = dict(proof, historical_only=True)
            ids.add(old)
        meta["predecessors"] = prior_context
        signals, questions = {}, {}
        for signal in scan.get("observations", []):
            e = signal["evidence"]
            key = (e["exchange"], e["ticker"], e["series"], e["isin"])
            if signal["signal_id"] in signals:
                raise ValueError("Duplicate technical signal")
            ok = key in labels and e["signal_session"] == expected and e["close"] == labels[key]
            signals[signal["signal_id"]] = e["isin"] if ok else None
        history = digest.get("research_follow_up", {}).get("review", {}).get("history", {})
        for q in history.get("items", []):
            if q["id"] in questions:
                raise ValueError("Duplicate question")
            ok = _listing(rows, q["isin"], "NSE", q["ticker"]) == "HISTORICAL_ONLY"
            questions[q["id"]] = q["isin"] if ok else None
            if ok:
                ids.add(q["isin"])
        # Keep prices in their dated listings. Share only classification rows by ISIN.
        if any(datetime.fromisoformat(rows[i]["recorded"]).astimezone(IST).date().isoformat() > expected for i in ids):
            raise ValueError("Classification later than price session")
        meta.update(signal_session=expected, listing_counts=counts, signals=signals,
                    question_context_only=questions,
                    listings=[list(k) for k in sorted(labels)],
                    by_isin={i: {k: rows[i][k] for k in (*LABELS, *CODES, "recorded", "evidence_sha256")}
                             for i in sorted(ids)})
    except Exception as exc:
        meta.update(status="JOIN_HELD", error=type(exc).__name__)
    return meta
