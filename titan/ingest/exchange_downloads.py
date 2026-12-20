"""Use the public reports page. Do not construct an exchange request or bypass a challenge."""
import io
import re
import zipfile
from datetime import datetime
from urllib.parse import urlsplit


def click_visible(page, node):
    node.wait_for(state="visible", timeout=15000)
    box = node.bounding_box()
    if node.count() != 1 or not box or not node.is_enabled():
        raise ValueError("Expected one enabled, visible website control")
    x, y = box["x"]+box["width"]/2, box["y"]+box["height"]/2
    size = page.viewport_size
    if not (0 < x < size["width"] and 0 < y < size["height"]):
        raise ValueError("Control outside viewport")
    page.mouse.click(x, y)


def nse_archive_download(page, day, audit):
    src = urlsplit(page.url)
    if (src.scheme != "https" or src.netloc not in ("www.nseindia.in","www.nseindia.com")
            or src.path.rstrip("/") != "/all-reports"):
        raise ValueError("Unexpected page for NSE archive")
    audit.update(source_page=page.url, method="Archives calendar and NSE Listed securities card")
    tab = page.locator("#Archives_rpt")
    tab.click(timeout=15000)
    field = page.locator("#cr_equity_archives_date")
    field.scroll_into_view_if_needed(timeout=10000)
    field.click()
    picker = page.locator('[data-role="calendar"]:visible')
    picker.wait_for(state="visible")
    year, month = int(picker.get_attribute("year")), int(picker.get_attribute("month"))
    delta = (year-day.year)*12 + month+1-day.month
    if not 0 <= delta <= 12:
        raise ValueError("Date outside expected archive range")
    for _ in range(delta):
        click_visible(page,picker.locator('[data-role="navigator"] .fa-chevron-left'))
        year, month = (year, month-1) if month else (year-1,11)
        page.locator(f'[data-role="calendar"][month="{month}"][year="{year}"]:visible').wait_for(state="visible")
    if picker.locator('[data-role="period"]').inner_text().strip() != day.strftime("%B %Y"):
        raise ValueError("Wrong month displayed")
    cell = picker.locator(f'td.current-month[day="{day.day}"][month="{day.month-1}"][year="{day.year}"] div')
    click_visible(page,cell)
    audit["selected_date"] = field.input_value()
    if field.input_value() != day.strftime("%d-%b-%Y"):
        raise ValueError("Wrong NSE archive date")
    card = page.locator("#cr_equity_archives_mii_security_file_nse")
    label = " ".join(card.locator("xpath=ancestor::*[contains(@class,'card-body')][1]").inner_text().split())
    audit["card"] = label
    if label.casefold() != "CM - MII - Security File (.gz) (NSE Listed securities)".casefold():
        raise ValueError("Unexpected MII security file")
    with page.expect_download(timeout=45000) as event:
        card.click(timeout=15000)
    return event.value


def nse_payload(filename, payload, day):
    expected = day.strftime("NSE_CM_security_%d%m%Y.csv.gz")
    if not 0 < len(payload) <= 21000000:
        raise ValueError("Invalid download size")
    if filename.lower().endswith(".zip") and payload.startswith(b"PK"):
        with zipfile.ZipFile(io.BytesIO(payload)) as z:
            member, = z.infolist()
            if member.filename != expected or member.file_size > 20000000:
                raise ValueError("Unexpected file in archive")
            filename, payload = member.filename, z.read(member)
    if filename != expected or not payload.startswith(b"\x1f\x8b"):
        raise ValueError("Wrong NSE report, date or format")
    return payload


def bse_pledge_control(page, audit):
    page.locator("#pledge").wait_for(state="visible", timeout=20000)
    control = page.locator('main :is(button,a)[aria-label="download file" i],'
                           'main :is(a,button):has-text("CSV"),main :is(a,button)[title*="download" i],'
                           'main :is(a,button):has([title*="download" i]),main a:has(img[alt*="download" i])').filter(visible=True)
    def status():
        text = " ".join(page.locator("body").inner_text().split())
        if re.search(r"access denied|too many requests|verify you are human",text,re.I):
            raise PermissionError("Exchange access challenge")
        info = re.search(r"As on,\s*(\d{1,2} \w{3} \d{4}).*?promoter pledge\s*=\s*([\d,]+).*?holding\s*=\s*([\d,.]+)\s*Crore",text,re.I)
        audit.update(controls=control.count(),empty="no records" in text.lower(),scope=audit.get("scope","All"))
        if info:
            date, count, value = info.groups()
            audit.update(as_of=datetime.strptime(date,"%d %b %Y").date().isoformat(),
                         reported_count=int(count.replace(",","")),reported_crore=value)
        return bool(info and control.count()==1)
    # Use the dated table itself as the readiness signal. Page load and the
    # end of a spinner alone do not establish that the public data arrived.
    page.get_by_text(re.compile(r"No records found|As on,\s*\d{1,2} ", re.I)).filter(
        visible=True).first.wait_for(state="visible", timeout=95000)
    if not status():
        if audit.get("reported_count") or not audit["empty"]:
            control.first.wait_for(state="visible",timeout=15000)
        else:
            page.locator("#pledge").select_option(label="Upto 100")
            audit["scope"]="Upto 100"
            page.get_by_role("button",name="Submit",exact=True).click(timeout=10000)
            control.first.wait_for(state="visible",timeout=20000)
    if not status() or not audit.get("reported_count") or not audit.get("as_of"):
        raise ValueError("Missing dated BSE totals or ambiguous export")
    if not page.locator("main table tbody tr").count():
        raise ValueError("Dated summary but no BSE grid")
    return control


def master_source(record, day):
    """Keep exact historical receipts valid. New browser records must bind date, card, file, time and hash."""
    if isinstance(day, str):
        day = datetime.fromisoformat(day).date()
    filename = day.strftime("NSE_CM_security_%d%m%Y.csv.gz")
    if record.get("filename") != filename or record.get("file_date") != str(day):
        return False
    legacy = "https://nsearchives.nseindia.com/content/cm/" + filename
    if record.get("source_url") == legacy:
        return "browser_receipt" not in record
    b = record.get("browser_receipt")
    if not isinstance(b,dict):
        return False
    return (record.get("source_url") == b.get("source_page") == "https://www.nseindia.in/all-reports"
            and b.get("selected_date") == day.strftime("%d-%b-%Y")
            and b.get("origin") == "https" and b.get("host") == "www.nseindia.in"
            and b.get("card") == "CM - MII - Security File (.gz) (NSE Listed securities)"
            and b.get("filename") == filename and b.get("received") == record.get("retrieved_at")
            and bool(b.get("received")) and b.get("sha256") == record.get("sha256")
            and bool(re.fullmatch(r"[a-f0-9]{64}", str(record.get("sha256")))))
