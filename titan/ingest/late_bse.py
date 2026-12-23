"""One later edition check in the existing morning browser. Never advance coverage."""
from __future__ import annotations
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
from titan.common.calendar_gate import IST, previous_trading_day

def _prior(receipt: Path, day: str, clock: datetime):
    raw = receipt.read_bytes()
    job = json.loads(raw)
    if (job["job"] != "ingest-eod" or job["date_tag"] != day or job["is_trading_day"] is not True
            or datetime.fromisoformat(job["finished_at_ist"]) > clock):
        raise ValueError("wrong prior job")
    manifest = job["steps"]["bse_data"]["manifest"]
    [item] = [d for d in manifest["datasets"] if d["dataset"] == "regulatory_files"]
    if item["requested_report_date"] != day or manifest["date_plan"]["eod_date"] != day:
        raise ValueError("wrong report date")
    if item["status"] == "VALIDATED_DATED_RECORDS" and item["record_dates_match"] is True:
        return "ALREADY_VALIDATED", None
    if item["status"] != "PARTIAL" or item.get("access_errors") or item.get("page_http_status") != 200:
        raise ValueError("not a stale edition")
    [download] = item["downloads"]
    from titan.ingest.bse_data import SCRIP_URL
    stamp = datetime.fromisoformat(download["retrieved_at"]).astimezone(IST)
    if (download["source_url"] != SCRIP_URL or download["method"] != "browser_download"
            or stamp.date().isoformat() != day or stamp > clock
            or not re.fullmatch("[0-9a-f]{64}", download["sha256"])):
        raise ValueError("no dated native receipt")
    [name] = [Path(x["name"]).name.upper() for x in download["validation"]["members"]
              if Path(x["name"]).name.upper().startswith("BSE_EQ_SCRIP_")]
    edition = datetime.strptime(name,"BSE_EQ_SCRIP_%d%m%Y.CSV").date().isoformat()
    if edition >= day:
        raise ValueError("not an earlier edition")
    return "STALE_EDITION", {"edition":edition, "prior_sha":download["sha256"],
                              "summary_sha":sha256(raw).hexdigest()}

def recover(context, output: Path, clock: datetime, explicit, results, collect):
    status = dict(state="HELD", access_granted=False, forecast_credit=False)
    try:
        clock = clock.astimezone(IST)
        today = clock.date().isoformat()
        if (explicit not in (None, today) or clock.hour >= 9 or
                output.parts[-4:] != ("staging","ingest-morning",today,"bse_data")):
            return dict(status, state="OUTSIDE_WINDOW")
        if not results or any(r.get("status") in ("ACCESS_BLOCKED","FAILED") or r.get("access_errors")
                              or r.get("page_http_status") in (401,403,429)
                              or r.get("dataset")=="regulatory_files" for r in results):
            return dict(status, state="SOURCE_HOLD")
        day = previous_trading_day(today)
        from titan.ingest.bse_data import dataset_dates
        if dataset_dates(clock)["eod_date"] != day:
            return dict(status, state="CALENDAR_HOLD")
        status.update(signal=day,target=today)
        home = output.parents[3]
        summary = home / "eod_history" / "NSE" / day / "ingest_summary.json"
        fallback = home / "staging" / "ingest-eod" / day / "ingest_summary.json"
        candidates = [p for p in (summary, fallback) if p.is_file()]
        if not candidates or (len(candidates)==2 and summary.read_bytes()!=fallback.read_bytes()):
            return dict(status, state="RECEIPT_HOLD")
        state, proof = _prior(candidates[0], day, clock)
        if not proof:
            return dict(status, state=state)
        status.update(proof)
        marker = home / "processed" / ("bse_late_reference_"+today+".json")
        marker.parent.mkdir(parents=True, exist_ok=True)
        # The existing processed-file sync carries this receipt between jobs.
        # An interrupted check is held, even when there is no final result.
        if marker.exists() or (output / "regulatory_files").exists():
            return dict(status, state="PRIOR_ATTEMPT")
        with marker.open("x",encoding="utf-8") as f:
            json.dump(dict(status,state="STARTED"),f)
        result = collect(context,"regulatory_files",day,output)
        status.update(state="QUARANTINED")
        if (result.get("status")=="VALIDATED_DATED_RECORDS" and result.get("record_dates_match") is True
                and result.get("report_date")==day and result.get("requested_report_date")==day):
            from titan.ingest.bse_data import regulatory_tables, SCRIP_URL
            [download] = result["downloads"]
            if download["file"]!="00_scrip.zip" or download["source_url"]!=SCRIP_URL:
                raise ValueError("unexpected source")
            body = (output / "regulatory_files" / "00_scrip.zip").read_bytes()
            digest = sha256(body).hexdigest()
            if digest!=download["sha256"] or digest==proof["prior_sha"]:
                raise ValueError("unexpected archive")
            counts = {name:len(rr) for name,_,rr in regulatory_tables(body,day)}
            status.update(state="DATED_ARCHIVE_ONLY",sha256=digest,counts=counts,
                          verified_at=datetime.now(IST).isoformat())
        tmp = marker.with_suffix(".tmp")
        tmp.write_text(json.dumps(status),encoding="utf-8")
        tmp.replace(marker)
        return status
    except Exception:
        # Optional source only. Never copy browser exception details into a report.
        return dict(status, state="HELD")


def reference_index(staging, session, register, report, cutoff):
    """Return separate dated facts only, without resolving identities or changing access."""
    result = dict(state="HELD", access_granted=False, forecast_credit=False, decisions_issued=0)
    try:
        day,target = session["signal"],session["target"]
        if not cutoff.tzinfo or cutoff.astimezone(IST).date().isoformat()!=target or previous_trading_day(target)!=day:
            return result
        marker = staging.parent/"processed"/("bse_late_reference_"+target+".json")
        if not marker.is_file():
            return dict(result,state="NOT_OBSERVED")
        data = json.loads(marker.read_bytes())
        if (data["state"]!="DATED_ARCHIVE_ONLY" or data["signal"]!=day or data["target"]!=target
                or data["access_granted"] is not False or data["forecast_credit"] is not False
                or register["status"]!="INDEXED" or len(register["records"])!=register["review_count"]):
            return result
        at = datetime.fromisoformat(data["verified_at"])
        if not at.tzinfo or at.astimezone(IST).date().isoformat()!=target or at>cutoff:
            return dict(result,state="OUTSIDE_CUTOFF")
        source = staging/"ingest-morning"/target/"bse_data"/"regulatory_files"/"00_scrip.zip"
        raw = source.read_bytes()
        if sha256(raw).hexdigest()!=data["sha256"]:
            return result
        from titan.ingest.bse_data import regulatory_tables
        tables = regulatory_tables(raw,day)
        eq = {r["FinInstrmId"]:r for r in tables[0][2]}
        reg = {r["ScripCode"]:r for r in tables[1][2]}
        live = {i.pending_id:i.security for i in report.pending_items}
        if len(live)!=len(report.pending_items):
            return result
        facts,seen,cur = {},set(),set()
        for r in register["records"]:
            rid,pid = r["id"],r["current"]
            if not rid or rid in seen:
                return result
            seen.add(rid)
            if not pid:
                continue
            if pid in cur:
                return result
            cur.add(pid)
            sec = live[pid]
            if sec.exchange!="BSE" or not re.fullmatch("[0-9]{6}",sec.ticker):
                continue
            code = sec.ticker
            e,b = eq.get(code),reg.get(code)
            facts[rid] = dict(code=code,state="HOLD")
            if (not e or not b or e["Sts"] not in ("A","S") or not e["SctySrs"]
                    or not re.fullmatch("IN[A-Z0-9]{9}[0-9]",e["ISIN"])
                    or (e["Sts"],e["SctySrs"],e["TckrSymb"])!=(b["Status"],b["GroupName"],b["ScripId"])):
                continue
            state = "CODE_ONLY"
            if re.fullmatch("IN[A-Z0-9]{9}[0-9]",sec.isin or ""):
                if sec.isin!=e["ISIN"]:
                    continue
                state = "LISTING_REFERENCE" if sec.series==e["SctySrs"] else "SERIES_REVIEW"
            facts[rid].update(state=state,ref_isin=e["ISIN"],ref_group=e["SctySrs"],
                              dated_status=e["Sts"],gsm=b["GSM"],esm=b["ESM"])
        return dict(result,state="DATED_REFERENCE",signal=day,target=target,
                    verified_at=data["verified_at"],sha256=data["sha256"],by_id=facts)
    except Exception:
        return result
