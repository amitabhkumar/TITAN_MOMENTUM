"""BSE monthly VaR group evidence. A page, an archive and trading permission are distinct."""
import csv
import hashlib
import io
import json
import re
import zipfile
from datetime import date, datetime, timedelta
from urllib.parse import urlsplit, parse_qsl


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def wait_for_link(page):
    """Wait once for the populated report control. No reload, synthetic URL or retry."""
    page.locator('a[href*="/varmargin/" i][href$="csv.zip" i]').first.wait_for(
        state="visible", timeout=30000)


def official_group_one(url):
    p = urlsplit(url)
    return (p.scheme == "https" and p.netloc == "api.bseindia.com"
            and p.path == "/BseIndiaAPI/api/VarMarginData_ng/w" and not p.fragment
            and sorted(parse_qsl(p.query, keep_blank_values=True)) == [("groups", "1"), ("scrip", "")])


def edition(response, target):
    row, = response["Table"]
    day = date.fromisoformat(target)
    month = day.replace(day=1)
    check(datetime.fromisoformat(row["dt_tm"]).date() == month, "Stale or future VaR edition")
    urls = []
    for field, suffix in (("File_Path_CSV", "csv.zip"), ("File_Path", ".zip")):
        url = row[field]
        expected = "https://www.bseindia.com/bsedata/varmargin/" + month.strftime("%B%Y").lower() + suffix
        check(url.lower() == expected, "Unexpected BSE VaR origin or month")
        urls.append(url.lower())
    return month, urls


def source_links(snapshot, packet, target):
    month, published = edition(packet, target)
    urls = []
    for key, ending in zip(published, ("csv", "xls")):
        label = f"Download Var Margin Group I for {month:%b %Y}.{ending}"
        candidates = [x["url"] for x in snapshot["links"]
                      if x["url"].lower() == key and " ".join(x["text"].split()) == label]
        check(len(candidates) == 1, "Missing or ambiguous dated BSE VaR control")
        urls.append(candidates[0])
    return urls


def archive(raw, target):
    """Return both groups together or fail. Never combine different editions."""
    month = date.fromisoformat(target).replace(day=1)
    ref = (month - timedelta(days=1)).strftime("%d%m%Y")
    seen, groups = set(), {}
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        names = [f"gr{g}_{ref}.csv" for g in (1, 2)]
        check(sorted(z.namelist()) == names and sum(i.file_size for i in z.infolist()) <= 20000000,
              "Expected two CSV groups with the previous month-end stamp")
        for group, name in enumerate(names, 1):
            payload = z.read(name)
            try:
                text = payload.decode("utf-8-sig")
            except UnicodeDecodeError:
                text = payload.decode("cp1252")
            table = csv.DictReader(io.StringIO(text), strict=True)
            code = "Scrip Code" if group == 1 else "SCRIP_CODE"
            check(table.fieldnames == [code, "COMPANY_NAME", "SERIES", "ISIN"], "VaR headings changed")
            rows = list(table)
            check(rows, "Empty VaR group")
            for row in rows:
                check(None not in row and all(s and s.strip() for s in row.values())
                      and re.fullmatch(r"[0-9]{6}", row[code])
                      and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", row["ISIN"]), "Malformed VaR record")
                check(row[code] not in seen, "Repeated or overlapping VaR code")
                seen.add(row[code])
            groups[group] = rows
    return groups


def reconcile(raw, page_raw, target):
    packet = json.loads(page_raw)
    month, urls = edition(packet, target)
    groups = archive(raw, target)
    page = [str(row["scrip_cd"]) for row in packet["Table1"]]
    check(page and len(set(page)) == len(page) and all(re.fullmatch(r"[0-9]{6}", x) for x in page),
          "Missing or duplicate Group I page codes")
    first = {r["Scrip Code"] for r in groups[1]}
    second = {r["SCRIP_CODE"] for r in groups[2]}
    live = set(page)
    return groups, dict(edition=month.isoformat(), group1=len(first), group2=len(second),
                        page_group1=len(live), common=len(live & first),
                        archive_only=sorted(first-live), page_only=sorted(live-first),
                        cross_group=sorted(live & second), aligned=first == live,
                        archive_sha256=hashlib.sha256(raw).hexdigest(),
                        response_sha256=hashlib.sha256(page_raw).hexdigest(),
                        csv_url=urls[0], scope="Monthly groups only. No rate or access determination.")


def capture(context, dest, snapshot, responses, target, result, download, extract, export):
    result.update(status="NO_DOWNLOAD_FOUND", coverage="BSE monthly VaR sources missing",
                  downloads=[], download_errors=[], download_candidates=[], archive_members=[], exports=[])
    receipts = [r for r in responses if official_group_one(r["url"])]
    if len(receipts) != 1 or receipts[0].get("http_status") != 200 or receipts[0].get("method") != "GET":
        result.update(error="No unique successful unfiltered Group I response on page")
        return
    response = receipts[0]
    page_raw = (dest / response["file"]).read_bytes()
    check(hashlib.sha256(page_raw).hexdigest() == response["sha256"], "VaR page receipt changed")
    urls = source_links(snapshot, json.loads(page_raw), target)
    result["download_candidates"] = urls
    files, errors = download(context, dest, urls)
    result.update(downloads=files, download_errors=errors, status="PARTIAL",
                  coverage="Incomplete VaR download or validation")
    csv_files = [f for f in files if f["source_url"] == urls[0]]
    if len(csv_files) != 1:
        result.update(error="No verified BSE monthly CSV archive")
        return
    source, = csv_files
    raw = (dest / source["file"]).read_bytes()
    groups, audit = reconcile(raw, page_raw, target)
    check(source["sha256"] == audit["archive_sha256"], "VaR ZIP receipt changed")
    result["var_review"] = audit
    result["archive_members"] = extract(dest, files)
    for number, rows in groups.items():
        field = "Scrip Code" if number == 1 else "SCRIP_CODE"
        result["exports"].append(export(dest, f"var_group_{number}", rows, [field, "ISIN"],
                                        source["source_url"], audit["scope"]))
    if errors or [f["source_url"] for f in files] != urls:
        result["error"] = "Incomplete download pair"
    elif not audit["aligned"]:
        result["error"] = "BSE page and archive differ for Group I"
    else:
        result.update(status="VALIDATED_SNAPSHOT", coverage=audit["scope"])


def weekly_issues(summary):
    """Report gaps per feed without posting source bodies to Cloud Logging."""
    issues = []
    for name, step in summary["steps"].items():
        if not step.get("ok"):
            issues.append(dict(step=name, status=step.get("status", "MISSING")))
        if name != "bse_weekly":
            continue
        for r in (step.get("manifest") or {}).get("datasets", []):
            key = r.get("dataset")
            audit = r.get("var_review") or {}
            valid = r.get("status") in ("VALIDATED_SNAPSHOT", "VALIDATED_DATED_RECORDS")
            if key == "var_margin":
                if not r.get("downloads"):
                    issue = ("DOWNLOAD_FAILED" if r.get("download_candidates")
                             else "NO_DATED_LINK_OR_RESPONSE")
                elif r.get("download_errors"):
                    issue = "INCOMPLETE_DOWNLOAD"
                elif not audit:
                    issue = "UNVERIFIED_EDITION"
                elif not audit.get("aligned"):
                    issue = "GROUP_I_DIFFERENCE"
                elif valid:
                    continue
                else:
                    issue = "UNVERIFIED_EXPORT"
            elif valid:
                continue
            else:
                issue = (r.get("error") or "UNVERIFIED_FEED").split(":", 1)[0]
                if not re.fullmatch("[a-zA-Z_]{1,48}", issue):
                    issue = "UNVERIFIED_FEED"
            issues.append(dict(step=name, feed=key, status=r.get("status"), issue=issue,
                               page_status=r.get("page_http_status"), downloads=len(r.get("downloads", [])),
                               page_only=len(audit.get("page_only", [])),
                               archive_only=len(audit.get("archive_only", []))))
    return issues


def verify_receipt(record, nested, target):
    proof = record.get("var_review", {})
    check(proof and proof == nested.get("var_review") and proof.get("aligned") is True
          and not proof["page_only"] and not proof["archive_only"] and not proof["cross_group"],
          "Group I has no matching page proof")
    month = date.fromisoformat(target).replace(day=1)
    url = "https://www.bseindia.com/bsedata/varmargin/" + month.strftime("%B%Y").lower() + "csv.zip"
    check(proof["edition"] == str(month) and proof["csv_url"] == url
          and proof["common"] == proof["page_group1"] == proof["group1"] > 0
          and proof["group2"] > 0, "Invalid VaR counts or edition")
    check(not record.get("download_errors") and len(record["downloads"]) == 2
          and record["downloads"] == nested.get("downloads") and record["responses"] == nested.get("responses")
          and record["downloads"][0]["source_url"].lower() == url
          and record["downloads"][0]["sha256"] == proof["archive_sha256"]
          and record["downloads"][1]["source_url"].lower() == url.replace("csv.zip", ".zip")
          and all(f["http_status"] == 200 for f in record["downloads"])
          and [r.get("sha256") for r in record["responses"]
               if official_group_one(r["url"]) and r["http_status"] == 200
               and r["method"] == "GET"] == [proof["response_sha256"]], "Inconsistent VaR source receipts")
    check(len(record["exports"]) == 2 and all(
        e["rows"] == proof[f"group{i}"] and e["source_url"].lower() == url
        and [f["file"] for f in e["files"] if f["file"].endswith(".csv")] == [f"var_group_{i}.csv"]
        for i, e in enumerate(record["exports"], 1)), "Mismatched group exports")
