"""Read scheduled BSE transactions without trading permissions or directional inferences."""
import csv
import io
import json
import re
from decimal import Decimal, InvalidOperation
from urllib.parse import urlparse

from titan.ingest.nse_deals import NseDealRow
from titan.pipeline.route8_state import digest, stamp, EXCEPTIONS


def read_file(folder, day, cutoff):
    manifest = json.loads((folder / "manifest.json").read_bytes())
    at = stamp(manifest["finished_at"])
    if (manifest["status"] != "VALIDATED_DATED_RECORDS" or manifest["dataset"] != "bulk_block"
            or manifest["requested_report_date"] != day or cutoff is None or at > cutoff
            or at < stamp(day+"T00:00:00+05:30")):
        raise ValueError("Unverified date or cutoff")
    rows, proofs = [], {}
    for exp in manifest["exports"]:
        if urlparse(exp["source_url"]).hostname != "api.bseindia.com" or not exp["source_url"].startswith("https://"):
            raise ValueError("Unverified source")
        for f in exp["files"]:
            if f["file"] not in ("bulk_deals.csv", "block_deals.csv"):
                continue
            kind = f["file"][:-4]
            raw = (folder / f["file"]).read_bytes()
            if kind in proofs or digest(raw) != f["sha256"] or len(raw) != f["bytes"]:
                raise ValueError("Ambiguous or modified deal report")
            report = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
            if not report or len(report) != exp["rows"]:
                raise ValueError("Deal count discrepancy")
            for r in report:
                q, price = Decimal(r["QUANTITY"]), Decimal(r["PRICE"])
                if (r["DEAL_DATE"].split("T")[0] != day or not re.fullmatch("[0-9]{6}", r["SCRIP_CODE"])
                        or not q.is_finite() or not price.is_finite() or q <= 0 or q != q.to_integral_value()
                        or price <= 0 or not r["CLIENT_NAME"].strip()):
                    raise ValueError("Invalid dated BSE transaction")
                rows.append(NseDealRow(deal_date=day, deal_type=kind, symbol=r["SCRIP_CODE"],
                    client_name=r["CLIENT_NAME"].strip(), security_name=r["Security_Name"].strip(),
                    quantity=int(q), trade_price=price, side={"P": "BUY", "S": "SELL"}[r["TRANSACTION_TYPE"]],
                    remarks=r.get("REMARK") or ""))
            proofs["BSE_"+kind] = dict(url=exp["source_url"], sha256=f["sha256"], rows=len(report),
                validated_at=at.isoformat(), retrieval_time_utc=at.isoformat(), attempt_started_utc=manifest["started_at"])
    if not proofs:
        raise ValueError("No supported deal reports")
    return rows, proofs


def attach(data, day, cutoff):
    folder = data.staging_dir / "bse_data" / "bulk_block"
    if not (folder / "manifest.json").is_file():
        return
    try:
        rows, proofs = read_file(folder, day, cutoff)
    except (*EXCEPTIONS, InvalidOperation, csv.Error) as exc:
        data.bse_deal_gap = f"BSE transaction report withheld. {str(exc)[:120]}"
        return
    data.bse_deals = rows
    data.deal_receipts.update(proofs)
    data.loaded_sources.extend(sorted(proofs))

