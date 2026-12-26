"""Bind dated exchange evidence to the existing weekly and daily jobs.

No external collection. The optional register contains reviewed exceptions only.
Listing observations can withhold a label but can never confer trading access.
"""
from __future__ import annotations

from collections import Counter
import csv
import io
import json
import re
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, date
from functools import lru_cache
from pathlib import Path

from titan.ingest.listing_scope import (BSE_STATES, TYPES, digest, instant,
                                        read_nse, require, verified_register)
from titan.ingest.ownership_review import read_master
from titan.ingest.ownership_selection import IST


@dataclass
class Scope:
    signal: str
    target: str
    bse: object = None
    nse: object = None
    events: dict = field(default_factory=dict)
    conflicts: dict = field(default_factory=dict)
    issues: list = field(default_factory=list)
    derivatives: object = None
    register_sha: str = ""
    exact: dict = field(default_factory=dict)
    access_review: dict = field(default_factory=dict)
    regulatory_rows: dict = field(default_factory=dict)

    def summary(self):
        return dict(signal=self.signal, target=self.target,
                    bse=self.bse.day.isoformat() if self.bse else None,
                    nse=self.nse.day.isoformat() if self.nse else None,
                    bse_sha256=self.bse.sha256 if self.bse else None,
                    nse_sha256=self.nse.sha256 if self.nse else None,
                    reviewed_exceptions_sha256=self.register_sha or None,
                    exceptions_exhaustive=False, holds=self.issues,
                    bse_derivatives_only=self.derivatives,
                    exact_nse_rows=len(self.exact), grants_access=False,
                    access_review=self.access_review)

    def observe(self, code, isin):
        pairs = self.bse.pairs.get(code, ()) if self.bse else ()
        flags = self.bse.statuses.get(code, ()) if self.bse else ()
        event = self.events.get(code)
        state = "unobserved" if not self.bse else "absent"
        if pairs:
            state = (BSE_STATES.get(flags[0], "unclassified")
                     if len(pairs) == len(flags) == 1 else "ambiguous")
        if event:
            state = ("event_conflict" if pairs and self.bse.day.isoformat() >= event["delisted"]
                     else TYPES[event["reason"]])
        conflict = bool(code in self.conflicts or (isin and pairs and pairs != (isin,)))
        return dict(bse=state, identity_hold=conflict,
                    nse=("unobserved" if not self.nse or not isin else
                         "isin_present" if isin in self.nse.by_isin else "absent"))


class Saved:
    """Read only exact existing paths. No create-on-lookup, retries or scans."""
    def __init__(self, client, staging=None):
        self.client = client
        self.root = Path(staging) if staging else None
        self.failures = 0
        self.index = lru_cache(maxsize=32)(self._list)

    def _call(self, method, arg):
        require(self.failures < 2, "Drive read limit")
        try:
            return method(arg)
        except Exception:
            self.failures += 1
            raise

    def _list(self, parts, folders):
        parent = self.client.root_folder_id
        for i, part in enumerate(parts):
            ids = [x["id"] for x in self.index(parts[:i], True) if x["name"] == part]
            require(len(ids) <= 1, "Ambiguous folder")
            if not ids:
                return []
            parent = ids[0]
        return self._call(self.client.list_folders if folders else self.client.list_files, parent)

    def get(self, parts, name, cutoff):
        if self.root and parts[0] == "staging":
            p = self.root.joinpath(*parts[1:], name)
            if p.is_file():
                return p.read_bytes()
        hits = [f for f in self.index(parts, False) if f["name"] == name]
        require(len(hits) == 1, "Missing or ambiguous input")
        f = hits[0]
        require(instant(f["modifiedTime"]) <= cutoff, "Later revision")
        data = self._call(self.client.download_bytes, f["id"])
        require(digest(data) == f.get("sha256Checksum"), "Unverified revision")
        return data


def bind_register(ctx, raw, pin, cutoff):
    events = verified_register(raw, pin, cutoff)
    holds = {}
    for x in json.loads(raw)["identity_holds"]:
        code = x["code"]
        pair = (x["master_isin"], x["reported_isin"])
        require(re.fullmatch(r"\d{6}", code) and code not in holds and code not in events
                and pair[0] != pair[1] and all(re.fullmatch(r"IN[A-Z0-9]{9}\d", i) for i in pair),
                "Bad identity hold")
        holds[code] = pair
    ctx.events, ctx.conflicts, ctx.register_sha = events, holds, pin


def derivatives(blob, manifest, master):
    """BSE MWPL rows describe derivatives on the file date only."""
    name = master.day.strftime("SCRIP/BannedSecurities_%d%m%Y.csv")
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        require(digest(blob) == master.sha256 and z.namelist().count(name) == 1
                and z.getinfo(name).file_size <= 2**20, "Unbound ban list")
        data = z.read(name)
    receipt, = [m for m in manifest["archive_members"] if m["member"] == name]
    require(digest(data) == receipt["sha256"] and len(data) == receipt["bytes"], "Changed ban list")
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig")))
    require(reader.fieldnames and {"Date", "ISIN", "Scrip Code", "MWPL", "Open Interest"}
            <= set(reader.fieldnames), "Unexpected ban file")
    result = {}
    for row in reader:
        code, isin = row["Scrip Code"].strip(), row["ISIN"].strip()
        require(row["Date"] == master.day.strftime("%d/%m/%Y") and code not in result
                and isin and master.pairs.get(code) == (isin,), "Ban identity mismatch")
        result[code] = isin
    require(len(result) + 1 == receipt["line_count"], "Short ban file")
    return result


def load(saved, session, cutoff, job):
    from titan.common.calendar_gate import previous_trading_day, next_trading_day
    from titan.pipeline.session_evidence import session_rows
    require(cutoff.utcoffset() is not None, "Undated review")
    target = session if job == "ingest-morning" else next_trading_day(session)
    signal = previous_trading_day(target)
    ctx = Scope(signal, target)
    try:
        name, = [f["name"] for f in saved.index(("processed",), False)
                 if re.fullmatch(r"sop_v3_listing_scope_[0-9a-f]{64}\.json", f["name"])]
        bind_register(ctx, saved.get(("processed",), name, cutoff), name[-69:-5], cutoff)
    except Exception as exc:
        ctx.issues.append("register:" + type(exc).__name__)

    # Most recent session first. A previous morning's dated SCRIP can
    # explain history only. Never treat its active flag as session clearance.
    current = ("staging", job, session)
    eod = ("staging", "ingest-eod", signal)
    paths = [current] if job == "ingest-morning" else []
    paths += [eod, ("staging", "ingest-morning", signal)]
    for path in dict.fromkeys(paths):
        folder = path + ("bse_data", "regulatory_files")
        try:
            m = json.loads(saved.get(folder, "manifest.json", cutoff))
            require(m["report_date"] == (previous_trading_day(path[2]) if path[1] == "ingest-morning" else signal)
                    and m["report_date"] <= signal and m["status"] == "VALIDATED_DATED_RECORDS",
                    "Wrong BSE date")
            entry, = [x for x in m["downloads"] if x["file"] == "00_scrip.zip"]
            blob = saved.get(folder, entry["file"], cutoff)
            ctx.bse = read_master(blob, m, entry["sha256"], cutoff)
        except Exception as exc:
            ctx.issues.append("/".join(path[1:]) + "/BSE:" + type(exc).__name__)
            continue
        if job != "ingest-weekly":
            from titan.pipeline.reference_refresh import regulatory
            try:
                ctx.regulatory_rows = regulatory(blob, ctx.bse)
            except (KeyError, TypeError, ValueError, OSError, csv.Error, zipfile.BadZipFile):
                ctx.issues.append("BSE:regulatory_identity_unavailable")
        if ctx.bse.day.isoformat() != signal:
            ctx.issues.append("BSE:historical_only")
        try:
            ctx.derivatives = derivatives(blob, m, ctx.bse)
        except Exception as exc:
            ctx.issues.append("derivatives:" + type(exc).__name__)
        break
    # A morning target must have its own access receipt. Never grant from
    # yesterday's labels. Weekly needs the dated master only.
    folder = (current if job == "ingest-morning" else eod) + ("nse_reports",)
    try:
        payload = json.loads(saved.get(folder, "security_access_evidence.json", cutoff))
        receipt = payload["master"]
        filename = date.fromisoformat(signal).strftime("NSE_CM_security_%d%m%Y.csv.gz")
        require(receipt["filename"] == filename, "Wrong NSE day")
        try:
            blob = saved.get(folder, filename, cutoff)
        except ValueError as exc:
            # Some morning receipts reference the last EOD master by hash.
            if job != "ingest-morning" or str(exc) != "Missing or ambiguous input":
                raise
            blob = saved.get(eod + ("nse_reports",), filename, cutoff)
        ctx.nse = read_nse(blob, receipt, receipt["sha256"], cutoff)
        rows, rejects = session_rows(payload, signal, target)
        if rejects:
            ctx.issues.append("NSE:excluded_rows=" + str(sum(rejects.values())))
        counts = Counter(pair for pairs in ctx.nse.by_isin.values() for pair in pairs)
        for key, proof in rows.items():
            sym, series, isin = json.loads(key)
            if (ctx.nse.by_isin.get(isin, []).count((sym, series)) == 1
                    and counts[(sym, series)] == 1):
                ctx.exact[(sym, series)] = (isin, proof)
    except Exception as exc:
        ctx.issues.append("NSE:" + type(exc).__name__)
    return ctx


def weekly_scope(client, target):
    return load(Saved(client), target, datetime.now(IST), "ingest-weekly")


def attach(staged, client, root, session, cutoff, job):
    from titan.pipeline.session_evidence import digest as row_digest
    from titan.schemas.sop_v3_models import AccessLabel, AccessStatus
    from titan.ingest.access_review import reviewed
    saved = Saved(client, root)
    ctx = load(saved, session, cutoff, job)
    approved, ctx.access_review = reviewed(saved, ctx, cutoff, staged.market_references)
    staged.listing_context = ctx
    if client and hasattr(staged, "bse_announcements"):
        from titan.pipeline.reference_refresh import prepare
        prepare(staged, client, saved, ctx, cutoff)
    held = {i for ids in ctx.conflicts.values() for i in ids}
    for key in list(staged.access_by_symbol_series):
        isin, proof = ctx.exact.get(key, ("", {}))
        record = staged.market_references.get(key)
        label = "Unknown"
        if isin and record and proof["sha"] == row_digest(record):
            label = proof["normal_market"]
            # A self-asserted row flag is never an independent admission.
            if (label == "Unknown" and key in approved and isin not in held
                    and ctx.register_sha and staged.access_by_symbol_series[key].label
                    not in (AccessLabel.UNAVAILABLE, AccessLabel.CONSTRAINED)):
                staged.access_by_symbol_series[key] = approved[key]
                continue
            if label != "Unavailable" and (isin in held or not ctx.register_sha):
                label = "Unknown"
        original = staged.access_by_symbol_series[key]
        if original.label == AccessLabel.UNAVAILABLE and isin and record and proof["sha"] == row_digest(record):
            label = AccessLabel.UNAVAILABLE.value
        if original.label.value != label:
            staged.access_by_symbol_series[key] = AccessStatus(
                label=AccessLabel(label), instrument_scope="NSE Cash Equity",
                effective_date=ctx.target, notes="Dated normal-market evidence only")
    return ctx


def access(staged, exchange, ticker, series, isin, code=None):
    if exchange != "NSE":
        return None
    key = (ticker, series)
    ctx = getattr(staged, "listing_context", None)
    if ctx is not None:
        if not isin or ctx.exact.get(key, (None,))[0] != isin:
            return None
        if code and (not ctx.bse or ctx.bse.day.isoformat() != ctx.signal
                     or ctx.bse.pairs.get(code) != (isin,) or code in ctx.events
                     or code in ctx.conflicts):
            return None
    return staged.access_by_symbol_series.get(key)
