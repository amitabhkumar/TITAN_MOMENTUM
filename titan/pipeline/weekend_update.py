"""Append-only closed-Saturday evidence. No new price bar, forecast or permission."""
import argparse
import csv
import io
import json
import re
import zlib
from collections import Counter
from datetime import date, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from titan.ingest.exchange_downloads import master_source
from titan.common.calendar_gate import (
    IST, _load_calendar_year_metadata, load_exchange_calendar, next_trading_day, previous_trading_day,
)
from titan.common.nse_sources import corporate_action_source
from titan.ingest import nse_reports as nse
from titan.ingest.nse_access import decode_master, official_url, reconcile
from titan.pipeline.route8_state import digest, encode, stamp

INVALID = (OSError, LookupError, AttributeError, ValueError, TypeError, csv.Error, EOFError, zlib.error, OverflowError)
BSE = ("calendar", "var_margin", "pledges", "shareholding", "corporate_actions", "security_master")
ROLE = {"equity_l": "Roster", "symbol_sector_map": "Index membership only",
        "ca_feed": "Corporate actions for review", "etf_list": "ETF identification"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def capture(folder, job, cutoff):
    raw = (folder / "ingest_summary.json").read_bytes()
    summary = json.loads(raw)
    start = stamp(summary["started_at_ist"]).astimezone(IST)
    finish = stamp(summary["finished_at_ist"]).astimezone(IST)
    day = start.date()
    require(summary["job"] == job and summary["date_tag"] == str(day)
            and summary["is_trading_day"] is (job == "ingest-eod")
            and finish.date() == day and start <= finish <= cutoff, "Wrong ingest, date or cutoff")
    return dict(day=str(day), begin=start.isoformat(), available=finish.isoformat(),
                status=summary["status"], sha256=digest(raw)), summary["steps"]


def check_bytes(raw, receipt):
    require(raw and len(raw) == receipt.get("bytes", len(raw)) and digest(raw) == receipt["sha256"],
            "Missing, truncated or mismatched file")


def rows(raw):
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), skipinitialspace=True, strict=True)
    require(reader.fieldnames and len(set(reader.fieldnames)) == len(reader.fieldnames), "Invalid headings")
    records = list(reader)
    require(all(None not in r and None not in r.values() for r in records), "Ragged rows")
    return records


def index_source(url):
    return (url in {"https://www.niftyindices.com/IndexConstituent/ind_niftyfinancelist.csv",
                    "https://www.niftyindices.com/IndexConstituent/ind_nifty_privatebanklist.csv"}
            or bool(re.fullmatch(r"https://nsearchives[.]nseindia[.]com/content/indices/ind_[a-z0-9_]+list[.]csv", url)))


def reference(folder, meta, step, key):
    day = date.fromisoformat(meta["day"])
    base = folder / "reference_data"
    manifest = read(base / "fetch_reference_data_summary.json")
    require(manifest == step["manifest"] and stamp(meta["begin"]) <= stamp(manifest["generated_at_ist"])
            <= stamp(meta["available"]), "Mismatched reference receipt")
    rec = manifest["fetches"][key]
    filename = {"ca_feed": f"ca_feed_{day:%d%m%Y}.csv", "etf_list": f"etf_list_{day:%d%m%Y}.csv",
                "equity_l": "EQUITY_L.csv", "symbol_sector_map": "symbol_sector_map.csv"}[key]
    require(rec["status"] == "ok" and rec["file"] == filename, "Unsuccessful or wrong reference")
    raw = (base / filename).read_bytes()
    check_bytes(raw, rec)
    table = rows(raw)
    receipt = dict(file=filename, rows=len(table), sha256=digest(raw), available=meta["available"])
    if key == "symbol_sector_map":
        require(rec["indices_loaded"] == rec["indices_expected"] > 0 and not rec["indices_failed"]
                and len({r["symbol"] for r in table}) == rec["unique_symbols"] > 0
                and all(index_source(r["source_url"]) and r["sector_effective_date"] == str(day)
                        and r["sector_index_name"] for r in table), "Incomplete or stale membership file")
        receipt["indices_loaded"] = rec["indices_loaded"]
        for r in table:
            r.pop("sector_effective_date")
    elif key == "ca_feed":
        url = rec["source_url"]
        require(corporate_action_source(url) and len(table) == rec["events_total"], "Invalid action source")
        query = parse_qs(urlsplit(url).query)
        start, end = [datetime.strptime(query[k][0], "%d-%m-%Y").date() for k in ("from_date", "to_date")]
        require(start <= day <= end and query["index"] == ["equities"]
                and all(start <= date.fromisoformat(r["ex_date"]) <= end and r["source_url"] == url
                        and r["needs_manual_review"].lower() in {"true", "false"} for r in table),
                "Action window or origin mismatch")
        receipt.update(start=str(start), end=str(end), manual_review=rec["manual_review_required"],
                       auto_adjustable=rec["auto_adjustable"])
        require(sum(r["needs_manual_review"].lower() == "true" for r in table) == receipt["manual_review"]
                and receipt["manual_review"] + receipt["auto_adjustable"] == len(table), "Action count mismatch")
        for r in table:
            r.pop("source_url")
    else:
        expected = "/api/etf" if key == "etf_list" else "/content/equities/EQUITY_L.csv"
        require(official_url(rec["source_url"]) and urlsplit(rec["source_url"]).path == expected
                and rec["rows"] == len(table) > 0 and all(r["SYMBOL"] for r in table), "Invalid roster")
    return receipt, table


def differences(key, before, after):
    prior, a = before
    fresh, b = after
    old, new = Counter(map(encode, a)), Counter(map(encode, b))
    added = [json.loads(x) for x in sorted((new - old).elements())]
    absent = [json.loads(x) for x in sorted((old - new).elements())]
    aged = [x for x in absent if key == "ca_feed" and x["ex_date"] < fresh["start"]]
    return dict(role=ROLE[key], previous=prior, weekly=fresh, matched=sum((old & new).values()),
                added_for_review=added, absent_for_review=[x for x in absent if x not in aged],
                outside_new_window_retained=aged, identical_bytes=prior["sha256"] == fresh["sha256"])


def reports(folder, meta, step, signal, target):
    base = folder / "nse_reports"
    man = read(base / "manifest.json")
    require(step["ok"] is True and man == step["manifest"] and man["report_date"] == str(signal)
            and man["status"] == "ALL_SELECTED_DOWNLOADS_VALIDATED", "Unverified or stale reports")
    lo, hi = stamp(man["started_at"]), stamp(man["finished_at"])
    require(stamp(meta["begin"]) <= lo <= hi <= stamp(meta["available"]), "Invalid report clock")
    hist = man["band_history"]
    raw = (base / "price_band_effective_history.json").read_bytes()
    check_bytes(raw, hist)
    require(official_url(hist["source_url"]) and hist["status"] == "RETRIEVED"
            and lo <= stamp(hist["retrieved_at"]) <= hi, "Invalid band history")
    history = json.loads(raw)
    observed, bands, proofs, changes = {}, [], [], {}
    reg = master = cm = None
    for rec in man["datasets"]:
        name = rec["filename"]
        require(Path(name).name == name and name not in observed and rec["status"] == "VALIDATED_DOWNLOAD"
                and official_url(rec["source_url"]) and lo <= stamp(rec["retrieved_at"]) <= hi
                and (urlsplit(rec["source_url"]).path.endswith("/" + name) or master_source(rec, signal)),
                "Unverified or duplicate NSE source")
        raw = (base / name).read_bytes()
        check_bytes(raw, rec)
        observed[name] = rec["sha256"]
        if name == f"NSE_CM_security_{signal:%d%m%Y}.csv.gz":
            require(rec["file_date"] == str(signal)
                    and master_source(rec, signal), "Master date")
            master, plain = decode_master(raw)
            cm = rec
            require(len(master) == rec["rows"] and digest(plain) == rec["csv_sha256"]
                    and len(plain) == rec["csv_bytes"], "Master content")
            continue
        d = nse.filedate(name)
        require(d in (signal, target) and rec["file_date"] == str(d) and rec["report_date"] == str(signal)
                and all(rec[k] == val for k, val in nse.validate(raw, name).items()), "Date or schema mismatch")
        if name.startswith("REG1_"):
            require(d == signal and rec["effective_date"] == str(target), "Incorrect REG1 target")
            reg = nse.interpret_reg1(raw, signal)
        elif name.startswith("eq_band_changes_"):
            proofs.append(nse.verify_band_changes(raw, history, d))
            changes[str(d)] = rec["rows"]
        elif (name.startswith("sec_list_") and d == signal) or (name.startswith("sme_bands_complete_") and d == target):
            bands.extend(rows(raw))
    require(master and reg and bands and f"sec_list_{signal:%d%m%Y}.csv" in observed,
            "Missing regulatory evidence")
    data = read(base / "security_access_evidence.json")
    records = reconcile(reg, master, bands, proofs, str(target))
    require(data["report_date"] == str(signal) and data["target_date"] == str(target) and data["master"] == cm
            and data["records"] == records, "Derived evidence cannot be reproduced")
    return dict(files=observed, history_sha256=hist["sha256"], band_changes=changes, master_rows=len(master),
                count=len(records), available=meta["available"], records_sha256=digest(encode(records)),
                blocked=sorted([r["symbol"], r["series"]] for r in records if r["trading_access"] == "Blocked"))



def bse_file(folder, key, man, meta):
    rec, = [item for item in man["datasets"] if item["dataset"] == key]
    own = read(folder / key / "manifest.json")
    require(rec["requested_report_date"] == rec["execution_calendar_date"] == meta["day"]
            and rec["source_url"].startswith("https://www.bseindia.com/")
            and stamp(meta["begin"]) <= stamp(rec["started_at"]) <= stamp(rec["finished_at"])
            <= stamp(meta["available"]) and all(rec.get(k) == own.get(k) for k in (
                "dataset", "status", "requested_report_date", "started_at", "finished_at",
                "source_url", "exports", "error")), "BSE edition mismatch")
    if rec["status"] not in ("VALIDATED_DATED_RECORDS", "VALIDATED_SNAPSHOT"):
        return dict(status=rec["status"], accepted=False, error=rec.get("error")
                    or f"{len(rec.get('downloads', []))} downloads and {len(rec.get('exports', []))} exports")
    if key == "var_margin":
        from titan.ingest.var_margin import verify_receipt
        verify_receipt(rec, own, meta["day"])
    data = []
    for export in rec["exports"]:
        source = urlsplit(export["source_url"])
        require(source.scheme == "https" and source.netloc in
                ("www.bseindia.com", "api.bseindia.com", "bseindia.com"), "Unverified BSE origin")
        file, = [x for x in export["files"] if x["file"].endswith(".csv")]
        require(Path(file["file"]).name == file["file"], "Nonlocal export")
        raw = (folder / key / file["file"]).read_bytes()
        check_bytes(raw, file)
        table = rows(raw)
        require(len(table) == export["rows"] > 0 and set(export["required_fields"]) <= table[0].keys(),
                "Export schema or count mismatch")
        item = dict(file=file["file"], sha256=file["sha256"], rows=len(table), scope=export["scope"])
        if key == "calendar":
            holidays, _, _ = load_exchange_calendar()
            known = {d for d in holidays if d[:4] == meta["day"][:4]}
            entries = {r["date"] for r in table}
            require(len(entries) == len(table) and entries == known and all(
                date.fromisoformat(r["date"]).strftime("%A") == r["weekday"] for r in table),
                "Holiday table and reviewed calendar differ. Manual review required")
            item["dates"] = sorted(entries)
        data.append(item)
    require(data, "No usable exports")
    return dict(status=rec["status"], accepted=True, files=data, available=meta["available"])


def integrate(friday: Path, saturday: Path, cutoff: datetime) -> dict:
    """Reconcile one weekly acquisition against its prior price session, leaving both intact."""
    require(cutoff.utcoffset() is not None, "Timezone-aware cutoff required")
    prior, earlier = capture(friday, "ingest-eod", cutoff)
    current, later = capture(saturday, "ingest-weekly", cutoff)
    day, signal = date.fromisoformat(current["day"]), date.fromisoformat(prior["day"])
    target = date.fromisoformat(next_trading_day(str(day)))
    covered, provisional = _load_calendar_year_metadata()
    require({x.year for x in (signal, day, target)} <= (covered - provisional)
            and day.weekday() == 5 and not nse.is_session(day) and nse.is_session(signal)
            and previous_trading_day(str(day)) == str(signal) and nse.next_session(signal) == target,
            "Unconfirmed calendar or wrong prior session")

    gaps, changes, refs, bse, result = [], [], {}, {}, {}
    for key in ROLE:
        try:
            a = reference(friday, prior, earlier["reference_data"], key)
            b = reference(saturday, current, later["reference_data"], key)
            refs[key] = changeset = differences(key, a, b)
            if changeset["added_for_review"] or changeset["absent_for_review"]:
                changes.append(key)
        except INVALID as exc:
            gaps.append(f"{key} withheld. {exc}")
    try:
        a = reports(friday, prior, earlier["nse_reports"], signal, target)
        b = reports(saturday, current, later["nse_reports"], signal, target)
        result = dict(previous=a, weekly=b, same_records=a["records_sha256"] == b["records_sha256"],
                      same_files=a["files"] == b["files"] and a["history_sha256"] == b["history_sha256"])
        if not result["same_records"] or not result["same_files"]:
            changes.append("nse_reports")
    except INVALID as exc:
        gaps.append(f"NSE reconciliation withheld. {exc}")
    try:
        base = saturday / "bse_weekly"
        man = read(base / "manifest.json")
        require(man == later["bse_weekly"]["manifest"] and man["date_plan"]["historical_replay"] is False
                and man["date_plan"]["eod_date"] == str(signal)
                and man["date_plan"]["event_date"] == str(day), "Incorrect BSE edition")
        for key in BSE:
            try:
                bse[key] = bse_file(base, key, man, current)
            except INVALID as exc:
                bse[key] = dict(accepted=False, error=str(exc))
            if not bse[key]["accepted"]:
                gaps.append(f"BSE {key} withheld. {bse[key]['error']}")
    except INVALID as exc:
        gaps.append(f"BSE receipts withheld. {exc}")
    if current["status"] != "COMPLETE" and not gaps:
        gaps.append("Source ingest marked incomplete")
    return dict(standard="SOP V3.0 Rev 1", scope="Weekend source reconciliation only",
                prior=prior, weekly=current, price_session=str(signal), target_session=str(target),
                cutoff=cutoff.astimezone(IST).isoformat(), added_price_sessions=0, permissions_granted=0,
                reference=refs, nse=result, bse=bse, changed_inputs=changes, gaps=gaps,
                state="Partial" if gaps else "Review changes" if changes else "Receipts checked")


def save(target, payload):
    """Repeated identical input is a no-op. Changed evidence requires its own record."""
    raw = encode(dict(payload=payload, sha256=digest(encode(payload))))
    try:
        with target.open("xb") as f:
            f.write(raw)
    except FileExistsError:
        require(target.read_bytes() == raw, "Existing evidence differs. Choose a new output path")
    require(target.read_bytes() == raw, "Evidence readback failed")
    return digest(raw)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("prior", "weekly", "output"):
        p.add_argument("--" + name, type=Path, required=True)
    p.add_argument("--cutoff", type=stamp, required=True)
    args = p.parse_args()
    payload = integrate(args.prior, args.weekly, args.cutoff)
    print(payload["state"], save(args.output, payload))


if __name__ == "__main__":
    main()

