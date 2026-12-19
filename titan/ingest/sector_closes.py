"""Auditable NSE Indices price-index supplements. Never replace a daily file."""
from datetime import date, datetime, time
from hashlib import sha256
import json
import re

from titan.common.calendar_gate import IST
from titan.common.industry import encode
from titan.common.industry_reference import require, timestamp

FILE = "TITAN_Sector_Closes.json"
REPORT = "https://www.niftyindices.com/reports"


def digest(value):
    return sha256(encode(value)).hexdigest()


def seal(windows, received):
    """Keep observations and retrieval times even for overlaps between two report windows."""
    packet = dict(version=1, source=REPORT, report="Historical Index Data", category="Equity",
                  group="Sectoral Indices", field="CLOSE", available=received.isoformat(), windows=windows)
    return dict(packet=packet, sha256=digest(packet))


def reconcile(envelope, names, sessions, history, cutoff):
    """Plan missing cells only. Never give a new observation credit at a previous cutoff."""
    data = envelope["packet"]
    available = timestamp(data["available"])
    require(cutoff >= available and seal(data["windows"], available) == envelope, "Future or altered report")
    require(data["windows"] and len(set(sessions)) == len(sessions), "Missing report or duplicate session")
    known = {n.upper() for n in names}
    values, seen = {}, set()
    for window in data["windows"]:
        name = window["name"]
        start, end = date.fromisoformat(window["from"]), date.fromisoformat(window["to"])
        when = timestamp(window["observed"])
        key = name, start, end
        require(name in known and key not in seen and start <= end and
                datetime.combine(end, time(15, 30), IST) <= when <= available,
                "Unexpected index, duplicate window or invalid timing")
        seen.add(key)
        rows = window["closes"]
        require(rows and len(rows) == len({d for d, _ in rows}), "Missing or duplicate close")
        for day, value in rows:
            require(start <= date.fromisoformat(day) <= end and
                    re.fullmatch(r"[0-9]{1,10}(?:[.][0-9]{1,6})?", value) and float(value) > 0,
                    "Invalid date or price")
            if day not in sessions:
                continue
            v = float(value)
            require(values.setdefault((day, name), v) == v, "Conflicting historical reports")
    overlaps, additions, conflicts = {}, {}, set()
    for (day, name), value in values.items():
        current = history.get(day, {})
        if name not in current:
            additions[day, name] = value
        elif current[name] != value:
            conflicts.add(name)
        else:
            overlaps[name] = overlaps.get(name, 0) + 1
    # Check the historical series against existing price-index closes before using any additional dates.
    withheld = {n for _, n in additions if not overlaps.get(n)} | conflicts
    return dict(sha256=envelope["sha256"], available=data["available"], source=REPORT,
                overlaps=overlaps, withheld=sorted(withheld), conflicts=sorted(conflicts),
                added=[[d, n, v] for (d,n),v in sorted(additions.items()) if n not in withheld])


def include(data, path, cutoff):
    """Record the recovery separately in the inventory. Keep absent or disputed daily files as gaps."""
    from titan.pipeline.issuer_context import ADDITIONAL_SECTORS
    health = data.history_health
    sessions = health["sessions"]
    names = ADDITIONAL_SECTORS.values()
    if path.is_file():
        try:
            report = json.loads(path.read_bytes())
            result = reconcile(report, names, sessions, data.index_history, cutoff)
            for d, n, v in result["added"]:
                row = health["receipts"][d]
                if "gap" in row["indices"] or d not in data.index_history:
                    continue
                data.index_history[d][n] = v
                row.setdefault("sector_closes", {})[n] = dict(close=v, sha256=result["sha256"],
                        available_at=result["available"], source=REPORT)
            result["added_count"] = sum(len(r.get("sector_closes", {})) for r in health["receipts"].values())
            del result["added"]
            health["sector_supplement"] = result
        except (OSError, ValueError, TypeError, LookupError, AttributeError) as error:
            health["sector_supplement"] = {"gap": str(error)[:120] if isinstance(error, ValueError)
                                           else type(error).__name__}
    health["sector_close_gaps"] = {sessions[k]: missing for k in (0, 1, 3, 5, 20)
        if k < len(sessions) and (missing := [name for name in names
                                   if name.upper() not in data.index_history.get(sessions[k], {})])}
