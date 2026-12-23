"""Page-state and archive simulations only."""
from datetime import datetime, timedelta
from io import BytesIO
from types import SimpleNamespace as Obj
from unittest.mock import MagicMock
from zipfile import ZipFile
import json
import pytest

from titan.ingest.reference_browser import _choose, _funds, WEB_ORIGIN, ETF_PAGE
from titan.ingest import filing_archive as archive


@pytest.mark.parametrize("already_open", [True, False])
def test_calendar_does_not_toggle_open_input(already_open):
    page = MagicMock()
    page.viewport_size = {"width":1000, "height":1000}
    box, picker, arrow, trigger, day = (MagicMock() for _ in range(5))
    page.locator.side_effect = lambda s: box if s.startswith("input") else picker
    box.get_attribute.return_value = "simulated"
    box.input_value.return_value = "08-10-2025"
    box.locator.return_value = trigger
    picker.is_visible.return_value = already_open
    picker.get_attribute.side_effect = {"month":"10","year":"2025"}.__getitem__
    picker.locator.side_effect = lambda s: arrow if "chevron" in s else day
    for i, el in enumerate((trigger, arrow, day)):
        el.bounding_box.return_value = dict(x=20*i,y=0,width=20,height=10)
    _choose(page, "EQfromCA", "08-10-2025")
    calls = [item.args for item in page.mouse.click.call_args_list]
    assert calls == ([] if already_open else [(10,5)]) + [(30,5),(50,5)]


@pytest.mark.parametrize("error", ["", "date", "count", "duplicate", "header", "empty", "page"])
def test_funds_are_validated_against_visible_breadth(error, monkeypatch):
    import titan.ingest.reference_browser as browser
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2025,1,7,18,0,0,tzinfo=tz)
    monkeypatch.setattr(browser, "datetime", Clock)
    p, panel, table, rows = (MagicMock() for _ in range(4))
    p.url = WEB_ORIGIN + ETF_PAGE
    p.goto.return_value.status = 200
    p.locator.return_value = panel
    panel.locator.side_effect = lambda s: table if s.startswith("table") else Obj(count=lambda:int(error=="page"))
    header = ["SYMBOL", "UNDERLYING\nASSET", "CATEGORY", "SUB-CATEGORY"]
    if error=="header":
        header.reverse()
    table.locator.side_effect = lambda s: rows if s.startswith("tbody") else Obj(all_inner_texts=lambda:header)
    date = "06" if error=="date" else "07"
    count = 3 if error=="count" else 1
    panel.inner_text.return_value = f"Advances\n{count}\nDeclines\n1\nUnchanged\n0\nAs on\n{date}-Jan-2025 16:00:00 IST"
    sample = ["TOTAL\t\t\t", "FUND\tIndex\tExample\tOne", "FUND2\tAsset\tExample\tTwo"]
    if error=="duplicate":
        sample[2] = sample[1]
    if error=="empty":
        sample = []
    rows.all_inner_texts.return_value = sample
    rows.count.return_value = len(sample)
    if error:
        with pytest.raises(ValueError):
            _funds(p)
    else:
        url, content = _funds(p)
        assert url == p.url and len(json.loads(content)["data"]) == 2
        p.expect_response.assert_not_called()


def test_isolated_bytes_must_match_watch_and_recorded_receipt():
    row = dict(news="sample",code="100100",attachment="a.pdf",url="https://example.invalid/a.pdf",
               page_hash="e"*64)
    original = b"%PDF-SYNTHETIC"
    proof = dict(row=row, schema=archive.VERSION, sha256=archive.checksum(original), assessed=False,
                 bytes=len(original), forecast_credit=False)
    buffer = BytesIO()
    with ZipFile(buffer,"w") as z:
        z.writestr("original.pdf",original)
        z.writestr("receipt.json",archive.pack(proof))
    blob = buffer.getvalue()
    name = archive.request_key(row) + ".source.zip"
    meta = dict(name=name,id="a",description=archive.description(blob,name))
    remote = Obj(download_bytes=lambda _:blob)
    assert archive.verified_prior(remote,meta,row)
    with pytest.raises(ValueError):
        archive.verified_prior(remote,meta,dict(row,page_hash="a"*64))
    with pytest.raises(ValueError):
        archive.verified_prior(remote,dict(meta,description="other"),row)
