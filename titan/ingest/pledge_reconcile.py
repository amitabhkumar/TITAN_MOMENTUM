"""Cross-check the BSE browser's unfiltered native file with its own page response."""
import csv
import hashlib
import io
import json
import re
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

FIELDS = (
    'Name of the Company (1)',
    'Total Number of Issued Shares [A+B+C] (2)',
    'Total Promoter Holding (3) - No of Shares [A]',
    'Total Promoter Holding (3) - % [A]/[A+B+C]',
    'Total Public Holding (4) - [B]',
    'Promoter Shares Encumbered as of last quarter (5) - No of Shares [X]',
    'Promoter Shares Encumbered as of last quarter (5) - % of promoter shares [X]/[A]',
    'Promoter Shares Encumbered as of last quarter (5) - % of total shares [X]/[A+B+C]',
    'Promoter Shares Encumbered as of last quarter (5) - Values (Rs.Cr.)',
    'Disclosures made by promoters about their encumbered shares under Regulation 31 of SAST since the last quarter (6)',
    'No. of shares pledged in the depository * system (7) - D - No. of shares pledged',
    'No. of shares pledged in the depository * system (7) - E - Total no. of demat shares',
    'No. of shares pledged in the depository * system (7) - F - % D/E.',
    'No. of shares pledged in the depository * system (7) - Values(Rs.Cr.)',
    'Group',
    'Derivatives Trading Permitted',
    'Promoter Pledge - % of Issued Capital',
    'Industry',
    'Status',
)
KEYS = (
    "CompanyName TOTAL_NO_OF_ISSUED_SHARES NoofShares_TOTAL_PROMOTER_HOLDING "
    "Percentage_TOTAL_PROMOTER_HOLDING Public_NoofShares_HOLDING PROMOTEREncum_NoOfshares "
    "PROMOTEREncum_Percof_PromoterShares PROMOTEREncum_Percof_TotalShares SHP_Value sQtrName "
    "Noofsharespledged TotalNoofShares F_NewCol Depository_Value GROUP_CODE DeriTrade_Permit1 "
    "Range_Total_Shares Industry_name LISTED_STATUS"
).split()


def equal_field(field, text, value):
    text = text.strip()
    if value is None:
        return text in ("", "-")
    if field in (0, 9, 14, 15, 16, 17, 18):
        v = str(value).strip()
        if field == 16:
            v = v.replace("-", " to ")
        if field == 18:
            v = {"L": "Listed", "S": "Suspended"}.get(v)
        return text == v
    try:
        return Decimal(text).is_finite() and Decimal(text) == Decimal(value)
    except (InvalidOperation, ValueError, TypeError):
        return False


def reconcile_pledge(raw, snapshot, audit):
    if (audit.get("scope") != "All" or not audit.get("as_of") or audit.get("controls") != 1
            or not audit.get("export_requested") or not audit.get("reported_count")):
        raise ValueError("An unfiltered, dated browser export is required")
    data = json.loads(snapshot, parse_float=Decimal)
    summary, = data["Table1"]
    reader = csv.reader(io.StringIO(raw.decode("utf-8-sig")), strict=True)
    if tuple(next(reader, [])) != FIELDS:
        raise ValueError("BSE pledge schema changed")
    src = {str(z["ScripCode"]):z for z in data["Table"]}
    if not src or len(src) != len(data["Table"]):
        raise ValueError("Missing or duplicate BSE page records")
    seen = set()
    for row in reader:
        if len(row) != len(KEYS):
            raise ValueError("Bad BSE CSV width")
        label = re.search(r"\((\d{6})\)\s*$", row[0])
        if not label or label[1] not in src or label[1] in seen:
            raise ValueError("Unmatched or repeated BSE code")
        code = label[1]
        seen.add(code)
        for j,key in enumerate(KEYS):
            if not equal_field(j, row[j], src[code][key]):
                raise ValueError(f"BSE CSV differs for {code} in {key}")
    if seen != src.keys():
        raise ValueError("Incomplete export compared with the page response")
    count = sum((x["PROMOTEREncum_NoOfshares"] or 0)>0 for x in src.values())
    if count != summary["NooFcompanies"] or count != audit["reported_count"]:
        raise ValueError("BSE reported count mismatch")
    total = sum(Decimal(z["EncumMktCAP"]) for z in src.values() if z["EncumMktCAP"] is not None)
    crore = total / Decimal("10000000")
    if (abs(crore - Decimal(summary["SumEncumMktCAP"])) > Decimal("0.0000005")
            or crore.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            != Decimal(audit["reported_crore"].replace(",",""))):
        raise ValueError("BSE reported total mismatch")
    return dict(rows=len(src), fields=len(FIELDS), cells=len(src)*len(FIELDS),
                promoter_count=count, reported_crore=str(summary["SumEncumMktCAP"]),
                sum_non_null_crore=str(crore), missing_value_rows=sum(
                    z["EncumMktCAP"] is None for z in src.values()),
                csv_sha256=hashlib.sha256(raw).hexdigest(), page_sha256=hashlib.sha256(snapshot).hexdigest(),
                roster_verified=True, as_of=audit["as_of"], scope="Complete native file against same page")
