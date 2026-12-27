"""Same-session NSE SME identities for missing EQUITY_L entries only."""
import csv
from hashlib import sha256
import io
import json
import re
from pathlib import Path
from collections import Counter

from titan.pipeline.reference_checks import dated_master, IST
from titan.pipeline.primary_evidence import check, instant, _object
from titan.features.universe import classify_equity_segment
from titan.schemas.sop_v3_models import SecurityIdentifier


def read(folder, day, cutoff):
    """Require separate, successful receipts for the security master and the SME list."""
    path = Path(folder)
    meta = json.loads((path / "ingest_summary.json").read_bytes(), object_pairs_hook=_object)
    m = meta["steps"]["nse_reports"]["manifest"]
    check(m["report_date"] == day.isoformat() and meta["date_tag"] == path.name)
    fn = f"sme_bands_complete_{day:%d%m%Y}.csv"
    [band] = [x for x in m["datasets"] if x.get("filename")==fn]
    [master] = [x for x in m["datasets"] if x.get("filename")==f"NSE_CM_security_{day:%d%m%Y}.csv.gz"]
    check(band["file_date"] == band["report_date"] == day.isoformat())
    check(band["status"]=="VALIDATED_DOWNLOAD" and band["source_url"] in
          {"https://nsearchives.nseindia."+domain+"/sme/content/price_band/archieves/"+fn
           for domain in ("com","in")})
    retrieved = instant(band["retrieved_at"])
    check(retrieved.astimezone(IST).date().isoformat()==path.name)
    check(retrieved <= instant(meta["finished_at_ist"]) <= cutoff)
    raw = (path/"nse_reports"/fn).read_bytes()
    check(sha256(raw).hexdigest()==band["sha256"] and len(raw)==band["bytes"]<=2_000_000)
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), strict=True))
    check(len(rows)==band["rows"] and rows)
    ids = dated_master(path, day.isoformat(), cutoff, active_only=True)
    seen = Counter((r["Symbol"].strip(),r["Series"].strip()) for r in rows)
    candidates = {}
    for x in rows:
        symbol,series = x["Symbol"].strip(),x["Series"].strip()
        key = (symbol,series)
        isin = ids.get(key, "")
        if (seen[key]!=1 or not symbol or series not in ("SM","ST")
                or symbol.endswith(("-RE","-RT")) or not re.fullmatch(r"INE[A-Z0-9]{4}01[A-Z0-9]{2}[0-9]",isin)
                or not x["Name"].strip() or not x["Band"].strip()):
            continue
        candidates[key] = (isin,x["Name"].strip())
    by_id = Counter(v[0] for v in candidates.values())
    return ({k:v for k,v in candidates.items() if by_id[v[0]]==1},
            [(r["filename"],r["sha256"]) for r in (master,band)])


def extend(symbols, prices, extra, evidence, day):
    """Do not replace a present or ambiguous listing, move series or create a price."""
    if not extra:
        return
    possible, receipts = extra
    duplicate = Counter((r.symbol,r.series) for r in prices)
    claimed = {sec.isin for entries in symbols.values() for sec in entries}
    known = {key[0] for key,v in symbols.items() if v}
    for (ticker,series),(isin,name) in possible.items():
        if (ticker in known or isin in claimed or duplicate[ticker,series]!=1
                or (ticker,series) in symbols):
            continue
        symbols[ticker,series] = [SecurityIdentifier(
            exchange="NSE",ticker=ticker,series=series,isin=isin,issuer_name=name,
            segment=classify_equity_segment(exchange="NSE",series=series,has_nse_listing=True,
                                            has_bse_listing=False))]
    for fn,h in receipts:
        evidence.sources.append(f"NSE SME identity {day} {fn} sha256={h}")
        evidence.hashes["sme_"+fn]=h
