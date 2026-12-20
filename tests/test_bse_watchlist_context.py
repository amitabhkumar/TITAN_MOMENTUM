"""No access inference or identity transfer from report-date BSE lists."""
import json
from types import SimpleNamespace

from titan.pipeline.bse_surveillance import dated_flags, digest, stamp
from titan.pipeline.research_records import access_record

DAY, TARGET = "2026-12-18", "2026-12-21"
CUTOFF = stamp("2026-12-18T20:55:00+05:30")
CODE, ISIN = "512345", "INE123A01018"


def _feed(root, term="GSM", bad=None):
    folder = root / "bse_data" / ("gsm" if term == "GSM" else "asm")
    folder.mkdir(parents=True, exist_ok=True)
    name = f"List_of_{term}_Securities_18122026"
    url = "https://www.bseindia.com/downloads1/" + name + ".CSV"
    base = ("00_" if term == "GSM" else "") + name
    field = "GSM Stage" if term == "GSM" else "ASM Stage"
    stage = "0" if term == "GSM" else "II"
    line = f"{CODE},{ISIN},{stage}\n"
    raw = (f"Scrip Code,ISIN,{field}\n" + line * (2 if bad == "duplicate" else 1)).encode()

    def write(filename, content):
        (folder / filename).write_bytes(content)
        return dict(file=filename, bytes=len(content), sha256=digest(content))

    original = write(base + ".CSV", raw)
    original.update(source_url=url, retrieved_at=DAY+"T20:50:00+05:30")
    if bad == "wrong URL":
        original["source_url"] = "https://example.invalid/file"
    rec = write(base + "_records.csv", raw.replace(b"512345", b"512346") if bad == "disagree" else raw)
    meta = dict(dataset=folder.name, status="VALIDATED_DATED_RECORDS", record_dates_match=True,
                requested_report_date=TARGET if bad == "date" else DAY,
                finished_at=DAY+("T21:10:00+05:30" if bad == "late" else "T20:51:00+05:30"),
                downloads=[original], exports=[dict(files=[rec], rows=2 if bad == "duplicate" else 1, source_url=url)])
    (folder / "manifest.json").write_text(json.dumps(meta))
    if bad == "tampered":
        (folder / original["file"]).write_bytes(raw+b" ")


def _access(flags, series="X", isin=ISIN, code=CODE, state="Verified"):
    sec = SimpleNamespace(exchange="BSE", ticker=code, scrip_code=code, series=series,
                          isin=isin, listing_id="id", identity_state=state)
    return access_record(SimpleNamespace(), sec, TARGET, CUTOFF.isoformat(), flags)


def test_exact_identity_survives_group_change_and_stage_zero(tmp_path):
    root = tmp_path / "ingest-eod" / DAY
    _feed(root)
    _feed(root, "Long_Term_ASM")
    flags = dated_flags(root, DAY, CUTOFF)
    assert flags == dated_flags(tmp_path / "ingest-morning" / TARGET, DAY, CUTOFF)
    assert len(flags[CODE, ISIN]) == 2
    old = _access({})
    for series in ("X", "XT", "T"):
        new = _access(flags, series)
        assert new["open_checks"] == old["open_checks"] + flags[CODE, ISIN]
        assert any("GSM stage 0" in row for row in new["open_checks"])
        assert any("LTASM stage II" in row for row in new["open_checks"])
        assert {k: v for k, v in new.items() if k != "open_checks"} == {
            k: v for k, v in old.items() if k != "open_checks"}
        assert new["target_session"] == TARGET and new["label"] == new["session_permission"] == "Unknown"
        assert new["surveillance_stage"] is None and not new["checks_complete"]


def test_never_transfer_across_isin_code_or_unverified_id(tmp_path):
    root = tmp_path / DAY
    _feed(root)
    flags = dated_flags(root, DAY, CUTOFF)
    for args in (dict(isin="INE123B01018"), dict(code="512346"), dict(state="Unresolved"), dict(isin=None)):
        assert _access(flags, **args) == _access({}, **args)


def test_reject_bad_feed_independently(tmp_path):
    root = tmp_path / DAY
    _feed(root, "Long_Term_ASM")
    good = dated_flags(root, DAY, CUTOFF)
    assert len(good[CODE, ISIN]) == 1
    for defect in ("late", "date", "duplicate", "tampered", "disagree", "wrong URL"):
        _feed(root, bad=defect)
        assert dated_flags(root, DAY, CUTOFF) == good
    assert not dated_flags(root, DAY, stamp("2026-12-18T20:49:00+05:30"))
    assert not dated_flags(root, DAY, None)
