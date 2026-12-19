"""Dated instrument lookup for events outside the price universe. Never grants eligibility."""
import csv
import gzip
import io
import json
import re
from collections import defaultdict
from pathlib import Path
from zipfile import BadZipFile

from titan.pipeline.route8_state import digest, stamp, EXCEPTIONS


def bse_lookup(raw, day, codes):
    from titan.ingest.bse_data import regulatory_tables
    eq, reg1, _, _ = regulatory_tables(raw, day)
    by_code = {row["ScripCode"]: row for row in reg1[2]}
    result = {}
    for row in eq[2]:
        code = row["FinInstrmId"]
        ref = by_code.get(code)
        if (code not in codes or not ref or not re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", row["ISIN"])
                or not row["SctySrs"] or ref["GroupName"] != row["SctySrs"]):
            continue
        result[code] = dict(isin=row["ISIN"], name=row["FinInstrmNm"], series=[row["SctySrs"]],
                            status=ref["Status"], source="BSE_EQ_SCRIP and REG1_IND")
    return result


def nse_lookup(raw, meta, symbols):
    plain = gzip.decompress(raw)
    if (len(plain) != meta["csv_bytes"] or digest(plain) != meta["csv_sha256"]
            or len(raw) != meta["bytes"] or digest(raw) != meta["sha256"]):
        raise ValueError("NSE security master checksum mismatch")
    rows = list(csv.DictReader(io.StringIO(plain.decode("utf-8-sig"))))
    if len(rows) != meta["rows"]:
        raise ValueError("NSE security master row mismatch")
    by_symbol = defaultdict(list)
    for row in rows:
        if row["TckrSymb"] in symbols:
            by_symbol[row["TckrSymb"]].append(row)
    found = {}
    for ticker, records in by_symbol.items():
        ids = {r["ISIN"] for r in records}
        if len(ids) == 1 and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", records[0]["ISIN"]):
            found[ticker] = dict(isin=records[0]["ISIN"], name=records[0]["FinInstrmNm"],
                                 series=sorted(set(r["SctySrs"] for r in records)),
                                 status="Series and permissions unconfirmed", source="NSE CM master")
    return found


def audit(folder, day, cutoff, identities):
    """Return possible references only. Conflicts or late source versions never replace original IDs."""
    result = dict(records={}, gaps={}, purpose="Reference only. Price, identity and access holds remain in force.")
    for venue in ("BSE", "NSE"):
        requested = {k for (v,k) in identities if v == venue}
        if not requested:
            continue
        try:
            if venue == "BSE":
                base = folder/"bse_data/regulatory_files"
                manifest = json.loads((base/"manifest.json").read_bytes())
                receipt, = manifest["downloads"]
                if (manifest["status"] != "VALIDATED_DATED_RECORDS" or manifest["report_date"] != day
                        or receipt["source_url"] != "https://www.bseindia.com/downloads/Help/file/scrip.zip"
                        or receipt["file"] != Path(receipt["file"]).name
                        or not stamp(receipt["retrieved_at"]) <= stamp(manifest["finished_at"]) <= cutoff):
                    raise ValueError("Unverified BSE regulatory edition")
                raw = (base/receipt["file"]).read_bytes()
                if digest(raw) != receipt["sha256"] or len(raw) != receipt["bytes"]:
                    raise ValueError("BSE regulatory archive changed")
                refs = bse_lookup(raw, day, requested)
            else:
                base = folder/"nse_reports"
                receipt = json.loads((base/"security_access_evidence.json").read_bytes())["master"]
                if (receipt["file_date"] != day or receipt["status"] != "VALIDATED_DOWNLOAD"
                        or receipt["source_url"] != "https://nsearchives.nseindia.com/content/cm/"+receipt["filename"]
                        or receipt["filename"] != Path(receipt["filename"]).name
                        or stamp(receipt["retrieved_at"]) > cutoff):
                    raise ValueError("Unverified NSE master")
                refs = nse_lookup((base/receipt["filename"]).read_bytes(), receipt, requested)
            for k, ref in refs.items():
                result["records"][venue+"/"+k] = dict(ref, digest=receipt["sha256"], date=day)
        except (*EXCEPTIONS, csv.Error, EOFError, BadZipFile) as exc:
            result["gaps"][venue] = str(exc)[:130]
    return result

