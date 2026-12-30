"""Point-in-time NSE EQ rename evidence for prior-session recovery only.

The private build pins an adjudicated receipt bundle independently of the code.
A missing or inconsistent bundle confers no identity. A bridge changes neither
the original label on the price nor the listing master for any other session.
"""
from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
from pathlib import Path
import re
from uuid import UUID

from titan.common.calendar_gate import IST, next_trading_day, previous_trading_day


def _require(condition):
    if not condition:
        raise ValueError("Unverified listing change")


def _unique(pairs):
    result = dict(pairs)
    _require(len(result) == len(pairs))
    return result


def _stamp(s):
    dt = datetime.fromisoformat(s)
    _require(dt.utcoffset() is not None)
    return dt.astimezone(IST)


def _money(s):
    _require(re.fullmatch(r"[0-9]{1,12}(?:\.[0-9]{1,6})?", s) and Decimal(s) > 0)
    return Decimal(s)


def _evidence(change, prepared, day, previous, effective):
    items = change["evidence"]
    docs = _unique([(d["kind"], d) for d in items])
    _require(set(docs) == {
        "nse_previous_price", "nse_previous_master", "nse_price", "nse_master",
        "nse_notice", "bse_notice", "bse_price", "bse_reg1", "bse_scrip",
    })
    clocks = {k: _stamp(d["retrieved_at"]) for k, d in docs.items()}
    _require(max(clocks.values()) == _stamp(change["known_at"]) <= prepared)
    _require(len({d["sha256"] for d in items}) == len(items))
    for k, doc in docs.items():
        pin = "manifest_sha256" if k.endswith("_notice") or k == "bse_price" else "pack_sha256"
        _require(all(re.fullmatch("[a-f0-9]{64}", doc[f]) for f in ("sha256", pin)))
        if not k.endswith("_notice"):
            session = previous if k.startswith("nse_previous_") else day
            _require(doc["day"] == str(session) and
                     datetime.combine(session, time(15, 30), IST) <= clocks[k])

    old, new, isin = change["old"], change["new"], change["isin"]
    for prefix, session, symbol in (("nse_previous_", previous, old), ("nse_", day, new)):
        price, master = docs[prefix + "price"], docs[prefix + "master"]
        _require(master["symbol"] == symbol and master["isin"] == isin
                 and master["instrument"] == change["instrument"] and isinstance(master["marker"], str)
                 and price["symbol"] == old and master["series"] == price["series"] == "EQ"
                 and price["pack_sha256"] == master["pack_sha256"])
        for doc, suffix in ((price, f"/products/content/sec_bhavdata_full_{session:%d%m%Y}.csv"),
                            (master, f"/content/cm/NSE_CM_security_{session:%d%m%Y}.csv.gz")):
            _require(doc["source"] in {"https://nsearchives.nseindia." + tld + suffix for tld in ("com", "in")})
        _money(price["close"])
        _money(price["previous_close"])
    _require(docs["nse_master"]["marker"] == "SYMBOL CHANGE"
             and docs["nse_master"]["sha256"] == change["master_sha256"]
             and docs["nse_price"]["sha256"] == change["price_sha256"]
             and docs["nse_previous_price"]["pack_sha256"] != docs["nse_price"]["pack_sha256"]
             and _money(docs["nse_previous_price"]["close"]) == _money(docs["nse_price"]["previous_close"]))

    # Each exchange change is attested by a different issuer announcement on BSE.
    code = docs["bse_price"]["code"]
    _require(re.fullmatch("[0-9]{6}", code) and docs["nse_notice"]["news_id"] != docs["bse_notice"]["news_id"])
    for key in ("nse_notice", "bse_notice"):
        notice = docs[key]
        issued = _stamp(notice["public_at"])
        _require(notice["venue"] == "BSE" and notice["code"] == code
                 and str(UUID(notice["news_id"])) == notice["news_id"]
                 and issued <= clocks[key] and clocks[key].date() < effective)
        prefix = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w?pageno="
        suffix = (f"&strCat=-1&strPrevDate={issued:%Y%m%d}&strScrip=&strSearch=P"
                  f"&strToDate={issued:%Y%m%d}&strType=C&subcategory=-1")
        _require(re.fullmatch(re.escape(prefix) + "[1-9][0-9]*" + re.escape(suffix), notice["source"]))

    bar, scrip, reg = docs["bse_price"], docs["bse_scrip"], docs["bse_reg1"]
    _require(bar["isin"] == isin and bar["symbol"] == reg["symbol"] == old and scrip["symbol"] == new
             and scrip["code"] == reg["code"] == code and scrip["series"] == reg["series"] == bar["series"]
             and re.fullmatch("[A-Z0-9]{1,3}", bar["series"])
             and bar["source"] == f"https://www.bseindia.com/download/BhavCopy/Equity/BhavCopy_BSE_CM_0_0_0_{day:%Y%m%d}_F_0000.CSV"
             and scrip["source"] == reg["source"] == "https://www.bseindia.com/downloads/Help/file/scrip.zip"
             and scrip["pack_sha256"] == reg["pack_sha256"] and clocks["bse_scrip"] == clocks["bse_reg1"]
             and scrip["member"] == f"SCRIP/BSE_EQ_SCRIP_{day:%d%m%Y}.csv"
             and reg["member"] == f"SCRIP/REG1_IND{day:%d%m%y}.csv")
    return docs["nse_price"]


def bridges(root: Path, day: date, cutoff: datetime, price_sha: str, master_sha: str, ids, prices):
    """Return historical-key -> (master symbol, series, instrument), availability, pin.

    Optional evidence never relaxes the caller's file, identity or quarantine checks.
    The trusted deployment verifies the bundle pin at build time. Recheck it here.
    """
    try:
        folder = root / "listings"
        path = folder / "symbol_history.json"
        pin = path.with_suffix(".sha256")
        _require(not any(p.is_symlink() for p in (root, folder, path, pin))
                 and path.is_file() and 0 < path.stat().st_size <= 1_000_000
                 and pin.is_file() and pin.stat().st_size == 65)
        body = path.read_bytes()
        digest = sha256(body).hexdigest()
        _require(pin.read_bytes() == (digest + "\n").encode("ascii"))
        data = json.loads(body.decode("utf-8"), object_pairs_hook=_unique)
        _require(set(data) == {"version", "changes", "prepared_at"} and type(data["version"]) is int
                 and data["version"] == 1 and isinstance(data["changes"], list))
        prepared = _stamp(data["prepared_at"])
        _require(cutoff.utcoffset() is not None and prepared <= cutoff)
        previous = date.fromisoformat(previous_trading_day(str(day), root))
        effective = date.fromisoformat(next_trading_day(str(day), root))
        result, seen = {}, set()
        for change in data["changes"]:
            if change["price_day"] != str(day):
                continue
            old, new, isin = change["old"], change["new"], change["isin"]
            _require(change["venue"] == "NSE" and change["series"] == "EQ"
                     and change["master_day"] == str(day) and change["effective"] == str(effective)
                     and change["observed_from"] == str(previous) and change["price_sha256"] == price_sha
                     and change["master_sha256"] == master_sha and old != new
                     and all(re.fullmatch("[A-Z0-9&.-]{1,30}", s) and not s.endswith(("-RE", "-RT")) for s in (old, new))
                     and re.fullmatch("INE[A-Z0-9]{4}01[A-Z0-9]{2}[0-9]", isin)
                     and re.fullmatch("[1-9][0-9]*", change["instrument"]))
            _require(ids.get((new, "EQ")) == isin and isin not in seen and (old, "EQ") not in result
                     and all(sym != old and (sym == new) == (identity == isin)
                             for (sym, _), identity in ids.items()))
            evidence = _evidence(change, prepared, day, previous, effective)
            [row] = [p for p in prices if p.symbol in (old, new)]
            _require((row.symbol, row.series) == (old, "EQ") and row.session_date == row.bar.session_date == str(day)
                     and row.validation.is_valid is True and row.validation.is_quarantined is False
                     and Decimal(str(row.bar.close)) == _money(evidence["close"])
                     and Decimal(str(row.prev_close)) == _money(evidence["previous_close"]))
            result[old, "EQ"] = new, "EQ", change["instrument"]
            seen.add(isin)
        if result:
            return result, prepared, digest
    except (OSError, ValueError, TypeError, AttributeError, KeyError, OverflowError, RecursionError, InvalidOperation):
        pass
    return {}, None, None
