"""Read the session-specific NSE cash bhavcopy used by a one-off history import."""
from __future__ import annotations

import csv
import hashlib
import io
import zipfile
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation

from titan.common.calendar_gate import IST
from titan.features.universe import NSE_ORDINARY_SERIES, is_ordinary_equity


def udiff_name(day: date) -> str:
    return f"BhavCopy_NSE_CM_0_0_0_{day:%Y%m%d}_F_0000.csv.zip"


def _source_matches(day: date, name: str, receipt: dict) -> bool:
    url = receipt.get("url")
    if url == f"https://nsearchives.nseindia.com/content/cm/{name}":
        return True
    if url not in {"https://www.nseindia.in/api/reports", "https://www.nseindia.com/api/reports"}:
        return False
    event = receipt.get("browser_receipt")
    if not isinstance(event, dict) or not isinstance(event.get("network_after_click"), list):
        return False
    return (
        event.get("status") == "VERIFIED" and event.get("click_completed") is True
        and event.get("reconciled") is True and event.get("download_used_blob_url") is False
        and event.get("requested_session") == event.get("selected_date") == str(day)
        and str(event.get("archive_field_value")).casefold() == day.strftime("%d-%b-%Y").casefold()
        and event.get("suggested_filename") == name and event.get("download_url") == url
        and event.get("page_url") == url.removesuffix("/api/reports") + "/all-reports"
        and event.get("download_sha256") == receipt.get("sha256")
        and event.get("finished_utc") == receipt.get("received_at")
        and any(isinstance(r, dict) and r.get("url_without_query") == url and r.get("http_status") == 200
                and str(r.get("content_type", "")).partition(";")[0].strip().lower() == "application/zip"
                for r in event.get("network_after_click", []))
    )


def identity_master(day: date, archive: bytes, prices: bytes, receipt: dict, completed: datetime,
                    *, quarantined: dict[tuple[str, str], str] | None = None) -> bytes:
    """Return exact matches only. Row isolation requires an explicit audit sink.

    File integrity, schema, session, venue, numeric parsing and a nonempty
    intersection are mandatory even when the caller supports partial coverage.
    """
    captured = datetime.fromisoformat(receipt["received_at"])
    if captured.utcoffset() is None or not datetime.combine(day, time(15, 30), IST) <= captured <= completed:
        raise ValueError("Invalid historical NSE identity acquisition time")
    name = udiff_name(day)
    if (not _source_matches(day, name, receipt)
            or receipt.get("file") != name or receipt.get("session") != str(day)
            or receipt.get("sha256") != hashlib.sha256(archive).hexdigest()):
        raise ValueError("NSE historical identity source, date or digest mismatch")
    with zipfile.ZipFile(io.BytesIO(archive)) as z:
        if z.namelist() != [name.removesuffix(".zip")]:
            raise ValueError("Unexpected NSE identity ZIP member")
        info = z.infolist()[0]
        if info.file_size > 50_000_000 or info.flag_bits & 1:
            raise ValueError("Invalid NSE identity ZIP member size or encryption")
        raw = z.read(info)

    def rows(data, required):
        reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig")), strict=True)
        fields = [k.strip() for k in reader.fieldnames or ()]
        if not required.issubset(fields) or len(set(fields)) != len(fields):
            raise ValueError("Invalid historical NSE CSV header")
        for record in reader:
            if None in record or None in record.values():
                raise ValueError("Malformed historical NSE CSV row")
            yield {k.strip(): v.strip() for k, v in record.items()}

    def number(value):
        try:
            parsed = Decimal(value)
            if parsed.is_finite():
                return parsed
        except InvalidOperation:
            pass
        raise ValueError("Invalid comparable close or volume")

    held = {}

    def hold(key, reason):
        if quarantined is None or not all(key):
            raise ValueError(reason)
        held.setdefault(key, reason)

    identity = {}
    observed = {}
    by_security = {}
    for row in rows(raw, {"TradDt", "Sgmt", "Src", "TckrSymb", "SctySrs", "ISIN",
                          "FinInstrmTp", "FinInstrmNm", "ClsPric", "TtlTradgVol"}):
        if (row["TradDt"], row["Sgmt"], row["Src"]) != (str(day), "CM", "NSE"):
            raise ValueError("Wrong trading date, market or exchange in NSE identity file")
        key = row["TckrSymb"], row["SctySrs"]
        if key[1] in NSE_ORDINARY_SERIES and (not key[0] or not row["ISIN"] or not row["FinInstrmTp"]):
            raise ValueError("Incomplete NSE instrument identity")
        fingerprint = (row["ISIN"], row["FinInstrmTp"])
        if key in observed and observed[key] != fingerprint:
            hold(key, f"Ambiguous NSE identity for {key}")
        observed[key] = fingerprint
        if row["FinInstrmTp"] != "STK" or not is_ordinary_equity(exchange="NSE", series=key[1], isin=row["ISIN"]):
            continue
        entry = (row["ISIN"], row["FinInstrmNm"], number(row["ClsPric"]), number(row["TtlTradgVol"]))
        if key in identity and identity[key] != entry:
            hold(key, f"Ambiguous NSE listing {key}")
        other = by_security.setdefault((entry[0], key[1]), key)
        if other != key:
            for conflict in (other, key):
                hold(conflict, f"Multiple NSE symbols for one ISIN and series: {conflict}")
        identity[key] = entry

    matched = set()
    for row in rows(prices, {"SYMBOL", "SERIES", "CLOSE_PRICE", "TTL_TRD_QNTY"}):
        if "DATE1" in row and datetime.strptime(row["DATE1"], "%d-%b-%Y").date() != day:
            raise ValueError("Wrong trading date in NSE equity-delivery file")
        key = row["SYMBOL"], row["SERIES"]
        if key[1] in NSE_ORDINARY_SERIES and key not in observed:
            hold(key, f"Historical identity file omitted {key}")
        if key in identity:
            if identity[key][2:] != (number(row["CLOSE_PRICE"]), number(row["TTL_TRD_QNTY"])):
                hold(key, f"Conflicting close or traded volume for {key}")
            if key in matched:
                hold(key, f"Duplicate NSE equity-delivery key {key}")
            matched.add(key)
    for key in sorted(identity.keys() - matched):
        hold(key, f"Missing or incomplete equity-delivery matches for NSE identity file: {key}")
    matched.difference_update(held)
    if not matched:
        raise ValueError("Missing or incomplete equity-delivery matches for NSE identity file")
    result = io.StringIO(newline="")
    writer = csv.writer(result)
    writer.writerow(["SYMBOL", "SERIES", "ISIN", "NAME OF COMPANY"])
    for symbol, series in sorted(matched):
        isin, issuer, _, _ = identity[symbol, series]
        writer.writerow([symbol, series, isin, issuer])
    if quarantined is not None:
        quarantined.update(held)
    return result.getvalue().encode()
