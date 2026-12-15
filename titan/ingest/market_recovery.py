"""One bounded, pre-cutoff pass over verified archive gaps. No live calls in discovery."""
import base64
from datetime import date, datetime, time
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from titan.common.calendar_gate import IST, previous_trading_day
from titan.ingest import bse_bhavcopy, nse_market_data
from titan.storage.eod_history import build_eod_bundle, bundle_paths, restore_eod_bundle, session_window
from titan.storage.eod_support import delivery_rows
from titan.storage.nse_historical_identity import udiff_name


def sources(day):
    nse = "https://nsearchives.nseindia.com/"
    bse = "https://www.bseindia.com/"
    return {"NSE": nse + day.strftime("products/content/sec_bhavdata_full_%d%m%Y.csv"),
            "identity": nse + "content/cm/" + udiff_name(day),
            "BSE": bse + "download/BhavCopy/Equity/" + Path(bundle_paths(day, "BSE")[0]).name[:-3] + "CSV",
            "indices": nse + day.strftime("content/indices/ind_close_all_%d%m%Y.csv"),
            "delivery": bse + day.strftime("BSEDATA/gross/%Y/SCBSEALL%d%m.zip")}


def verify_extra(raw, day, kind, cutoff):
    if kind not in ("indices", "delivery") or len(raw) > 12_000_000:
        raise ValueError("Invalid recovery object")
    obj = json.loads(raw)
    at = datetime.fromisoformat(obj["received_at"])
    body = base64.b64decode(obj["content"], validate=True)
    if (obj["url"] != sources(day)[kind] or obj["session"] != str(day)
            or obj["sha256"] != sha256(body).hexdigest() or not body
            or not datetime.combine(day, time(15, 30), IST) <= at <= cutoff):
        raise ValueError("Unverified recovery receipt")
    if kind == "indices":
        nse_market_data.validate(body, "indices", day)
    else:
        delivery_rows(body, day)
    return at, body


def equity_bundle(tmp, day, feed, get, clock):
    folder = tmp / str(day)
    path, manifest = (folder / rel for rel in bundle_paths(day, feed)[:2])
    path.parent.mkdir(parents=True, exist_ok=True)
    raw, proof = get(feed)
    row = dict(file=path.name, source_url=proof["url"], sha256=proof["sha256"])
    record = dict(report_date=str(day), receipt=proof)
    if feed == "NSE":
        row.update(nse_market_data.validate(raw, "equity_delivery", day),
                   dataset="equity_delivery", status="VALIDATED_DATED_CSV")
        archive, identity = get("identity")
        (path.parent / udiff_name(day)).write_bytes(archive)
        record.update(historical_identity=identity, datasets=[row])
    else:
        body, info = bse_bhavcopy.validate(raw, day)
        if body != raw:
            raise ValueError("Expected the original BSE CSV")
        record.update(info)
        record.update(row, status="VALIDATED_DOWNLOAD")
    path.write_bytes(raw)
    record["finished_at"] = clock().isoformat()
    manifest.write_text(json.dumps(record))
    result = build_eod_bundle(folder, feed)
    if not result:
        raise ValueError("Equity or dated identity verification failed")
    return result


def recover(staging, job, target, cutoff, *, clock=lambda: datetime.now(IST), fetch=None,
            max_requests=8, seconds=75):
    """Called once after sequential ingest. Never re-request the current ingest's price files."""
    from titan.ingest.filing_bodies import download
    from titan.pipeline.history_health import inventory
    from titan.pipeline.staged_loader import StagedSessionData
    from datetime import timedelta
    import requests

    now = clock()
    if (job not in ("run-morning", "run-evening") or now.date() != target or now >= cutoff
            or cutoff.date() != target or session_window(target, 1) != [target]):
        return {}
    morning = job == "run-morning"
    run = staging / ("ingest-morning" if morning else "ingest-eod") / str(target)
    signal = previous_trading_day(str(target)) if morning else str(target)
    snapshot = StagedSessionData(str(target), run)
    inventory(snapshot, signal, now)
    health = snapshot.history_health
    log = {"started": now.isoformat(), "before": health["gaps"], "attempts": [], "outcomes": {}}
    archive = staging.parent / "eod_history"
    deadline = min(now + timedelta(seconds=seconds), cutoff)
    packages = {}
    session = requests.Session()
    try:
        for feed in ("NSE", "BSE", "indices", "delivery"):
            for stamp in health["gaps"][feed]:
                day = date.fromisoformat(stamp)
                key = stamp + "/" + feed
                if stamp == signal and (not morning or feed == "indices"):
                    log["outcomes"][key] = "Current ingest already responsible"
                    continue
                if health["receipts"][stamp][feed]["gap"].lower().startswith("conflicting"):
                    log["outcomes"][key] = "Conflicting copies require review"
                    continue
                if (len(log["attempts"]) + (2 if feed == "NSE" else 1) > max_requests
                        or clock() >= deadline):
                    log["outcomes"][key] = "Request or time budget exhausted"
                    continue

                def get(kind):
                    url = sources(day)[kind]
                    if stamp == signal and kind in ("NSE", "BSE"):
                        from titan.ingest.prior_close import checked_price_file
                        p = run / bundle_paths(day, kind)[0]
                        body, at = checked_price_file(p.parent, p.name, "bse" if kind == "BSE" else "equity_delivery",
                                                      day, now)
                        return body, dict(source="morning source receipt", file=p.name, session=stamp,
                                          received_at=at, sha256=sha256(body).hexdigest(),
                                          url="local:" + str(p.relative_to(staging)))
                    if clock() >= deadline:
                        raise ValueError("Recovery window closed")
                    log["attempts"].append(url)
                    raw = fetch(url, 8_000_000) if fetch else download(session, url, 8_000_000)
                    received = clock()
                    if not raw or len(raw) > 8_000_000 or received > deadline:
                        raise ValueError("Outside acquisition budget")
                    return raw, dict(url=url, file=url.rsplit("/", 1)[1], session=stamp,
                                     received_at=received.isoformat(), sha256=sha256(raw).hexdigest())

                try:
                    path = archive / feed / stamp
                    if feed in ("NSE", "BSE"):
                        if path.exists():
                            raise ValueError("Preserve existing archive for review")
                        with TemporaryDirectory() as tmp:
                            name, payload = equity_bundle(Path(tmp), day, feed, get, clock)
                        if clock() > deadline:
                            raise ValueError("Verification completed late")
                        restore_eod_bundle(name, payload, path)
                    else:
                        body, proof = get(feed)
                        payload = json.dumps(dict(proof, content=base64.b64encode(body).decode())).encode()
                        verify_extra(payload, day, feed, deadline)
                        name = f"extra-v1_{stamp}_{feed}_{sha256(payload).hexdigest()}.json"
                        path.parent.mkdir(parents=True, exist_ok=True)
                        if clock() > deadline:
                            raise ValueError("Verification completed late")
                        with path.open("xb") as f:
                            f.write(payload)
                    packages[name] = payload
                    log["outcomes"][key] = name
                except Exception as exc:
                    log["outcomes"][key] = f"Unavailable ({type(exc).__name__}: {str(exc)[:160]})"
    finally:
        session.close()
    log["completed"] = clock().isoformat()
    run.mkdir(parents=True, exist_ok=True)
    (run / "market_recovery.json").write_text(json.dumps(log, sort_keys=True))
    return packages
