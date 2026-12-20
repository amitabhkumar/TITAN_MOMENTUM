"""Identity supplement for NSE SME price rows absent from EQUITY_L. No access inference."""
import hashlib
import re
import zlib
from datetime import datetime, time

from titan.ingest.exchange_downloads import master_source
from titan.common.calendar_gate import IST
from titan.ingest.nse_access import decode_master


def filename(day):
    return f"nse_reports/NSE_CM_security_{day:%d%m%Y}.csv.gz"


def verified(day, raw, summary, cutoff):
    name = filename(day).split("/")[-1]
    datasets = summary["steps"]["nse_reports"]["manifest"]["datasets"]
    rec, = [r for r in datasets if r.get("filename") == name]
    when = datetime.fromisoformat(rec["retrieved_at"])
    if (rec["file_date"] != str(day) or rec["status"] != "VALIDATED_DOWNLOAD"
            or not master_source(rec, day)
            or when.utcoffset() is None or not datetime.combine(day, time(15, 30), IST) <= when <= cutoff
            or len(raw) != rec["bytes"] or hashlib.sha256(raw).hexdigest() != rec["sha256"]):
        raise ValueError("Invalid NSE dated master receipt")
    try:
        records, plain = decode_master(raw)
    except (EOFError, OSError, zlib.error) as exc:
        raise ValueError("Invalid compressed NSE master") from exc
    if (len(plain) != rec["csv_bytes"] or len(records) != rec["rows"]
            or hashlib.sha256(plain).hexdigest() != rec["csv_sha256"]):
        raise ValueError("Invalid master content")
    out = {}
    for r in records:
        sym, series, isin = r["TckrSymb"].strip(), r["SctySrs"].strip(), r["ISIN"].strip()
        if (series not in {"SM", "ST"} or r["DelFlg"] != "N"
                or sym.endswith("-RE") or not re.fullmatch(r"INE[A-Z0-9]{4}01[0-9]{3}", isin)):
            continue
        out[sym, series] = (isin, r["FinInstrmNm"].strip() or sym)
    return out, rec["sha256"], when

