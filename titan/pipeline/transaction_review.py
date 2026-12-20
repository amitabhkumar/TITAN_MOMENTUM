"""Descriptive exchange-flow reconciliation. Never infer beneficial ownership or trade permission."""
from collections import Counter, defaultdict
from decimal import Decimal, localcontext


def reconcile_flows(observations):
    """One observation per published row. Keep bulk/block and exchange keys separate."""
    records = list(observations)
    seen = set()
    totals = defaultdict(Counter)
    matches = defaultdict(lambda: defaultdict(list))
    volumes = {}
    for row in records:
        eid = row["event"]
        key = (row["venue"], row["trade_date"], row["symbol"], row["series"], row["isin"])
        if (not eid or eid in seen or not all(key) or row["venue"] not in ("NSE", "BSE")
                or row["category"] not in ("Bulk", "Block") or row["side"] not in ("BUY", "SELL")
                or not row["client"].strip()):
            raise ValueError("Missing or ambiguous trade identity")
        seen.add(eid)
        if row["volume_key"] != key:
            raise ValueError("Volume belongs to a different market, date, instrument or series")
        vol = row["session_volume"]
        q = row["quantity"]
        price = Decimal(str(row["price_inr"]))
        if (type(vol) is not int or vol <= 0 or type(q) is not int or q <= 0
                or not price.is_finite() or price <= 0 or volumes.setdefault(key, vol) != vol):
            raise ValueError("Invalid trade or inconsistent session volume")
        group = key + (row["client"],)
        totals[group + (row["category"],)][row["side"]] += q
        matches[group + (row["side"], q, price)][row["category"]].append(eid)

    output = []
    for row in records:
        group = row["volume_key"] + (row["client"],)
        cat = row["category"]
        price = Decimal(str(row["price_inr"]))
        q = row["quantity"]
        detail = matches[group + (row["side"], q, price)]
        other = detail.get("Block" if cat == "Bulk" else "Bulk", [])
        both = totals[group + (cat,)]
        net = both["BUY"] - both["SELL"]
        with localcontext() as ctx:
            ctx.prec = max(32, len(str(q)) + len(price.as_tuple().digits) + 8)
            pct = q * Decimal(100) / row["session_volume"]
            value = format(q * price, "f")
        out = dict(row)
        del out["volume_key"]
        out.update(value_inr=value, session_volume_pct=str(round(pct, 8)) if pct <= 100 else None,
                   volume_check="Same venue and session" if pct <= 100 else "Withhold ratio, quantity exceeds volume",
                   disclosed_buy=both["BUY"], disclosed_sell=both["SELL"], disclosed_net=net,
                   other_report_matches=other, both_sides=bool(both["BUY"] and both["SELL"]),
                   net_scope="One exact client name, instrument, date, exchange and report type. Do not sum repeated group values.",
                   ownership="Unverified")
        if cat == "Block" or other or row.get("within_range") is not True or pct > 100:
            out.update(session_volume_pct=None,
                       volume_check="Report scope, price range or quantity not comparable. Ratio withheld.")
        output.append(out)
    return output
