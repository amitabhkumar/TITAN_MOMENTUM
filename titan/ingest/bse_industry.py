"""One-off Industry Watch CSV collection using the exchange's visible controls.

Run separately from scan jobs. The output directory holds private raw exports.
Existing receipts are immutable. An access denial stops this invocation.
"""
import argparse
from datetime import datetime
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from titan.common.calendar_gate import IST
from titan.common.industry import encode
from titan.common.industry_reference import HIERARCHY, normalize, require
from titan.ingest.industry_export import DIRECTORY, checked_report, digest, read_checked, same_report


def click_link(context, page, link):
    if link.get_attribute("target") == "_blank":
        with context.expect_page() as popup:
            link.click()
        page = popup.value
    else:
        link.click()
    page.wait_for_load_state("domcontentloaded")
    return page


def collect(browser, tax, selected, dest, *, clock=lambda: datetime.now(IST)):
    """Use the directory and selector only. Never construct or guess a report URL."""
    require(digest(encode(tax)) == HIERARCHY, "Unexpected classification structure")
    require(selected and set(selected) <= set(tax) and len(set(selected)) == len(selected), "Invalid request")
    dest.mkdir(parents=True, exist_ok=True)
    ledger = dest/"collection.jsonl"
    denied = []
    def guard(response):
        if (response.status in (401, 403, 429) and response.request.resource_type in ("document", "xhr", "fetch")
                and (urlsplit(response.url).hostname or "").split(".")[-2:] == ["bseindia", "com"]):
            denied.append(response.status)

    def accessible():
        if denied:
            raise PermissionError(f"BSE HTTP {denied[0]}")

    def log(code, state, **details):
        with ledger.open("ab") as out:
            out.write(encode(dict(code=code, state=state, at=clock().isoformat(), **details))+b"\n")

    status = {}
    context = browser.new_context(accept_downloads=True)
    context.set_default_timeout(25000)
    context.on("response", guard)
    code = "directory"
    try:
        directory = context.new_page()
        response = directory.goto(DIRECTORY, wait_until="domcontentloaded")
        accessible()
        require(response is not None and response.status == 200, "No BSE directory")
        first = directory.locator('a[href*="industrywatch?" i]:visible').first
        first.wait_for()
        href = first.evaluate("a=>a.href")
        require(href.split("?")[0].lower() == DIRECTORY.removesuffix("list"), "Unexpected directory link")
        report = click_link(context, directory, first)
        accessible()
        picker = report.locator("select:visible")
        picker.locator("option").first.wait_for(state="attached")
        options = picker.evaluate("s=>Array.from(s.options,o=>[o.value,o.text.trim()])")
        choices = dict(options)
        require(len(options) == len(choices), "Ambiguous industry selector")
        for code in selected:
            accessible()
            label = choices.get(code)
            if not label or normalize(label) != normalize(tax[code][-1]):
                status[code] = "Unmatched"
                log(code, status[code], reason="Missing code or different label")
                continue
            today = clock().astimezone(IST).date()
            if (dest/f"{code}_{today}.json").is_file():
                read_checked(dest, f"{code}_{today}", tax, clock())
                status[code] = "Cached"
                log(code, status[code])
                continue
            if picker.input_value() != code:
                picker.select_option(value=code)
            accessible()
            view = report.locator('a[href*="investorview" i]:visible').filter(has_text=re.compile("view all",re.I))
            view.wait_for()
            industry_url = report.url
            same_report(industry_url, code, "industrywatch")
            same_report(view.evaluate("a=>a.href"), code, "investorview")
            listing = click_link(context, report, view)
            accessible()
            same_report(listing.url, code, "investorview")
            table = listing.get_by_role("table").filter(has_text="Security Code").filter(has_text="Security Name")
            table.locator("tbody tr td").filter(has_text=re.compile(r"^\s*\d{6}\s*$")).first.wait_for()
            visible = table.evaluate("""t=>Array.from(t.rows).slice(1).map(r=>
                  [0,1,4].map(i=>r.cells[i].innerText.trim()))""")
            caption = re.search(r"List of Scrips\s*(-[^\n]*\s*As on [^\n]+)", listing.locator("body").inner_text())
            require(caption, "Industry and report timestamp missing")
            accessible()
            with listing.expect_download() as pending:
                listing.locator('[title="Download"]:visible').click()
            download = pending.value
            accessible()
            require(download.failure() is None and download.suggested_filename.lower().endswith(".csv"),
                    "Expected CSV download")
            path = download.path()
            require(path.stat().st_size <= 5000000, "Oversized CSV")
            raw = path.read_bytes()
            snap = checked_report(tax, code, label, industry_url, listing.url, caption[1], visible, clock(), raw)
            name = snap["meta"]["file"]
            if (dest/Path(name).with_suffix(".json")).is_file():
                saved = read_checked(dest, Path(name).stem, tax, clock())
                require(saved["rows_sha256"] == snap["rows_sha256"], "Different snapshot on the same report day")
                status[code] = "Cached"
            else:
                save(dest, snap, caption[1], raw)
                read_checked(dest, Path(name).stem, tax, clock())
                status[code] = "Matched"
            log(code, status[code], file=name, rows=len(visible))
            if listing is report:
                report.go_back(wait_until="domcontentloaded")
            else:
                listing.close()
            accessible()
        return status
    except Exception as error:
        log(code, "Stopped", reason=str(error)[:160], denial=denied[:1])
        raise
    finally:
        context.close()


def save(dest, record, caption, raw):
    """Create once. A partially saved file never counts as a receipt."""
    path = dest / record["meta"]["file"]
    require(path.parent == dest and digest(raw) == record["meta"]["file_sha256"], "Export bytes differ")
    if path.exists():
        require(path.read_bytes() == raw, "Different export already present")
    else:
        with path.open("xb") as stream:
            stream.write(raw)
    require(path.read_bytes() == raw, "Export readback failed")
    with path.with_suffix(".json").open("xb") as stream:
        stream.write(encode(dict(record, caption=caption)))


def main():
    from playwright.sync_api import sync_playwright

    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--taxonomy", type=Path, required=True)
    args.add_argument("--output", type=Path, required=True)
    args.add_argument("--code", action="append", required=True)
    args.add_argument("--headless", action="store_true")
    opt = args.parse_args()
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=opt.headless)
        result = collect(browser, json.loads(opt.taxonomy.read_bytes()), opt.code, opt.output)
        print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
