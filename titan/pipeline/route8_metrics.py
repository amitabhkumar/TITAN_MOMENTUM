"""Use validated Route 8 screens in the evidence digest without repeating comparison arithmetic."""
from collections import Counter
from titan.pipeline.route8_state import WINDOWS


def attach_screens(packet, metrics, securities):
    sessions = packet["sessions"]
    counts = Counter(securities[k].isin for k in metrics)
    ids = {s.isin: k for k, s in securities.items() if k in metrics and s.identity_state == "Verified"
           and counts[s.isin] == 1 and metrics[k]["adjustment_status"] == "Verified"}
    for k, m in metrics.items():
        s = securities[k]
        i = s.isin
        row = packet["rows"].get(i)
        m.update(comparisons=[], peer_status="Missing", sector_status="Missing", sector=None,
                 context_gaps=["No eligible unambiguous price comparison"])
        if (not row or ids.get(i) != k or row["day"] != m["signal_session"] or
                row["listing"] != [s.exchange, s.ticker, s.series]):
            continue
        m.update(sector=row["path"][3], sector_status="Partial", context_gaps=[])
        if "route8" not in m["evidence_ids"]:
            m["evidence_ids"].append("route8")
        reviewed = packet["reviews"].get(i, {}).get("decision")
        if packet.get("retrospective_only") or i not in packet.get("classification_receipts", {}):
            m["context_gaps"].append("Historical research screen only. Current classification not confirmed.")
        if reviewed != "reviewed":
            m["context_gaps"].append("Operating attribution withheld" if reviewed else "Operating review pending")
        if packet["status"] != "Done":
            m["context_gaps"].append("Route 8 incomplete. See source coverage.")

        def add(kind, name, pct, delta, peer=None):
            if not delta:
                m["context_gaps"].append(f"{kind} benchmark missing")
                return
            windows = [dict(sessions=n, start_session=sessions[n], end_session=sessions[0],
                            comparator_pct=pct.get(str(n)), excess_pp=delta.get(str(n)),
                            gap=None if str(n) in delta else "Aligned close missing") for n in WINDOWS]
            m["comparisons"].append(dict(kind=kind, name=name, peer_listing_id=peer, evidence_ids=["route8"],
                returns=windows, peer_results_status=("Reviewed" if reviewed == "reviewed" else "Missing")
                if peer else "N/A"))
        add("Index", "Nifty 50", row["nifty50_pct"], row["nifty50_excess_pp"])
        add("Sector", row["sector"], row["sector_pct"], row["sector_excess_pp"])
        for p, v in row["peers"].items():
            if p in ids and p != i:
                add("Peer", " ".join(v["listing"]), v["pct"], v["excess_pp"], ids[p])
                m["peer_status"] = "Partial"
        if m["peer_status"] == "Missing":
            m["context_gaps"].append("No comparable peer with aligned prices")

        elif (reviewed == "reviewed" and not packet.get("retrospective_only")
              and i in packet.get("classification_receipts", {}) and not set(row["peers"]) - ids.keys()
              and all(k in packet.get("classification_receipts", {}) for k in row["peers"])):
            from titan.pipeline.route8 import required_windows
            if required_windows(row):
                m.update(peer_status="Verified", sector_status="Verified")
        if i in packet.get("short_20", []):
            m["context_gaps"].append("Optional 20-session context incomplete")
