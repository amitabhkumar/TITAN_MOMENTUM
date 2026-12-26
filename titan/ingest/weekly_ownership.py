"""Weekly BSE ownership capture with bounded, immutable private Drive batches."""
from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import time
import zipfile
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date, datetime
from pathlib import Path

from titan.ingest.bse_data import now, official, page_blocked
from titan.ingest.bse_details import Tables
from titan.ingest.ownership_selection import header, qualification
from titan.ingest.ownership_review import review_batch, table_evidence
from titan.ingest.listing_scope import check as listing_check

current_session = ContextVar("weekly_ownership_session", default=None)
COLLECT_SECONDS = 32 * 60  # measured from job start, including preceding ingest steps
BATCH = 80
GROUP = 8
MIB = 1024 * 1024
MAX_FILE = 8 * MIB
MAX_BATCH = 48 * MIB
SCHEMA = "weekly-ownership-v1"
NAME = re.compile(r"ownership_(\d{4}-\d{2}-\d{2})_([0-9a-f]{64})_([0-9a-f]{64})\.zip")
FIELDS = ("scrip_code", "url", "quarter", "publication_time", "index_end_date", "issuer")


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _check(ok, message):
    if not ok:
        raise ValueError(message)


def _key(row):
    return _sha(_json({k: row.get(k) for k in FIELDS}))


def _clock():
    return time.monotonic()


@contextmanager
def weekly_session(client, started):
    # Avoid passing credential objects through the public ingestion manifests.
    elapsed = max(0, (datetime.now(started.tzinfo) - started).total_seconds())
    token = current_session.set((client, _clock() + COLLECT_SECONDS - elapsed))
    try:
        yield
    finally:
        current_session.reset(token)


class Drive:
    """Use the existing TITAN client. New files only, outside the staging pruner."""
    def __init__(self, client):
        self.client = client
        self.files = client.service.files()
        self._private(client.root_folder_id)
        self.folder = client.ensure_folder("weekly_ownership")
        self._private(self.folder)

    def _private(self, file_id):
        meta = self.files.get(fileId=file_id, fields="id,trashed,shared").execute()
        _check(meta["id"] == file_id and not meta.get("trashed") and meta.get("shared") is False,
               "Private Drive location required")

    def batches(self, target):
        token = None
        while True:
            page = self.files.list(
                q=f"'{self.folder}' in parents and trashed = false and name contains 'ownership_'",
                fields="nextPageToken,files(id,name,description,shared,sha256Checksum,size)",
                pageSize=200, pageToken=token,
            ).execute()
            for meta in page.get("files", []):
                match = NAME.fullmatch(meta["name"])
                if not match or match[1] > target:
                    continue
                _check(meta.get("shared") is False and meta.get("sha256Checksum") in (None, match[3])
                       and 0 < int(meta["size"]) < 2 * MAX_BATCH, "Invalid archive metadata")
                desc = meta["description"].encode()
                _check(_sha(desc) == match[2], "Index digest mismatch")
                keys = json.loads(desc)
                _check(isinstance(keys, list) and 0 < len(keys) <= BATCH
                       and len(set(keys)) == len(keys), "Invalid ownership index")
                yield match[1], meta["id"], keys, match[3], meta["name"]
            token = page.get("nextPageToken")
            if not token:
                break

    def save(self, name, data, mime, description=None):
        file_id, _ = self.client.create_bytes(self.folder, name, data, mimetype=mime, description=description)
        result = self.files.get(
            fileId=file_id, fields="id,parents,name,description,size,sha256Checksum,shared,trashed"
        ).execute()
        _check(result["id"] == file_id and self.folder in result["parents"]
               and result["name"] == name and not result.get("trashed")
               and result.get("shared") is False and int(result["size"]) == len(data)
               and (result.get("sha256Checksum") == _sha(data)
                    or (result.get("sha256Checksum") is None and self.client.download_bytes(file_id) == data))
               and (description is None or result.get("description") == description),
               "Drive checkpoint readback failed")
        return file_id


def _decorate(entry, file_id, archive, target, reused):
    return dict(entry, archive_id=file_id, archive_name=archive,
                requested_report_date=target, validated_at=now(), reused_from_run=entry["captured_for"] if reused else None,
                retrieval_note="Verified private archive" if reused else "Live response")


def _restore(store, meta, wanted, target):
    captured, file_id, keys, checksum, name = meta
    raw = store.client.download_bytes(file_id)
    _check(_sha(raw) == checksum, "Archive content changed")
    records = {}
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        _check(len(z.infolist()) == 2 * len(keys) + 1 and
               sum(x.file_size for x in z.infolist()) <= 2 * MAX_BATCH, "Unbounded archive")
        _check(len(set(z.namelist())) == len(z.namelist()), "Duplicate archive member")
        def member(path):
            _check(z.getinfo(path).file_size <= MAX_FILE, "Oversized member")
            return z.read(path)
        manifest = json.loads(member("manifest.json"))
        rows = manifest["rows"]
        _check(manifest["schema"] == SCHEMA and manifest["target"] == captured
               and [_key(r) for r in rows] == keys, "Checkpoint identity mismatch")
        for entry in rows:
            key = _key(entry)
            if key not in wanted:
                continue
            _check(entry["captured_for"] == captured and entry["retrieved_at"]
                   and entry["tables"] > 0, "Missing original provenance")
            for obj in (entry, entry["table_file"]):
                body = member(obj["file"])
                _check(len(body) == obj["bytes"] and _sha(body) == obj["sha256"], "Invalid member")
            parsed = json.loads(body)
            _check(len(parsed) == entry["tables"], "Invalid ownership tables")
            entry["ownership_header"] = header(parsed)
            entry["table_evidence"] = table_evidence(parsed)
            records[key] = _decorate(entry, file_id, name, target, True)
    _check(records.keys() == wanted, "Incomplete checkpoint")
    return records


class Batch:
    def __init__(self):
        self.buf = io.BytesIO()
        self.zip = zipfile.ZipFile(self.buf, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=2)
        self.rows = []
        self.size = 0

    def member(self, name, data):
        self.zip.writestr(name, data)
        self.size += len(data)
        return dict(file=name, bytes=len(data), sha256=_sha(data))

    def add(self, item, raw, tables, count, target):
        stem = "ownership_" + item["scrip_code"] + "_" + _key(item)
        parsed = json.loads(tables)
        item = {**item, "ownership_header": header(parsed), "table_evidence": table_evidence(parsed)}
        self.rows.append(dict(item, **self.member(stem + ".html", raw),
                              table_file=self.member(stem + "_tables.json", tables),
                              tables=count, captured_for=target, retrieved_at=now(),
                              period_basis="Index quarter and original tables preserved",
                              interpretation="Ownership comparisons require a comparable prior filing"))

    def commit(self, store, target, population, completed):
        if not self.rows:
            self.zip.close()
            return {}
        keys = [_key(row) for row in self.rows]
        desc = _json(keys)
        self.zip.writestr("manifest.json", _json(dict(
            schema=SCHEMA, target=target, population=population,
            validated_before_batch=completed, rows=self.rows,
        )))
        self.zip.close()
        data = self.buf.getvalue()
        name = f"ownership_{target}_{_sha(desc)}_{_sha(data)}.zip"
        fid = store.save(name, data, "application/zip", desc.decode())
        return {key: _decorate(r, fid, name, target, False) for key, r in zip(keys, self.rows)}


# The existing browser session makes one request per missing filing. Limit the
# response as it arrives, including responses without a Content-Length header.
_FETCH = """async ({items,limit}) => Promise.all(items.map(async x => {
  try {
    const r = await fetch(x.url,{signal:AbortSignal.timeout(30000)});
    if(r.status !== 200) return {status:r.status};
    const reader = r.body.getReader();
    let pieces=[], length=0;
    for(;;) {
      const {done,value}=await reader.read();
      if(done) break;
      length+=value.length;
      if(length>limit) {await reader.cancel(); return {error:'oversize'};}
      for(let i=0;i<value.length;i+=8192)
        pieces.push(String.fromCharCode(...value.subarray(i,i+8192)));
    }
    return {status:r.status,url:r.url,b64:btoa(pieces.join(''))};
  } catch(e) {return {error:'unavailable'};}
}))"""


def _parse(item, reply):
    _check(reply.get("status") == 200 and reply.get("url") == item["url"], "Unverified response")
    raw = base64.b64decode(reply["b64"], validate=True)
    _check(0 < len(raw) <= MAX_FILE, "Invalid filing size")
    body = raw.decode("utf-8-sig")
    _check(not page_blocked(body[:4000]), "Blocked filing")
    parser = Tables()
    parser.feed(body)
    parser.close()
    _check("shareholding" in " ".join(parser.text).lower() and bool(parser.tables),
           "Missing shareholding tables")
    tables = _json(parser.tables)
    _check(len(tables) <= MAX_FILE, "Oversized tables")
    return raw, tables, len(parser.tables)


def _memory_pressure():
    """Reserve space for remaining ingest, reports and synchronization on Cloud Run."""
    for directory, usage, ceiling in (
        ("/sys/fs/cgroup", "memory.current", "memory.max"),
        ("/sys/fs/cgroup/memory", "memory.usage_in_bytes", "memory.limit_in_bytes"),
    ):
        try:
            limit = int((Path(directory) / ceiling).read_text())
            current = int((Path(directory) / usage).read_text())
            return 0 < limit and current >= limit * 0.80
        except (OSError, ValueError):
            continue
    return False


def _reserve_expired(deadline):
    return _clock() + 45 >= deadline


def _capture(store, page, pending, accepted, errors, target, total, deadline):
    batch = Batch()
    def flush():
        nonlocal batch
        if batch.rows:
            accepted.update(batch.commit(store, target, total, len(accepted)))
            print("WEEKLY_CHECKPOINT", len(accepted), total, len(errors), flush=True)
            batch = Batch()

    for i in range(0, len(pending), GROUP):
        if _reserve_expired(deadline):
            errors.append({"error": "WEEKLY_COLLECTION_BUDGET_EXHAUSTED"})
            break
        if _memory_pressure():
            errors.append({"error": "WEEKLY_MEMORY_RESERVE"})
            break
        group = pending[i:i + GROUP]
        try:
            replies = page.evaluate(_FETCH, {"items": group, "limit": MAX_FILE})
            _check(isinstance(replies, list) and len(replies) == len(group), "Incomplete browser batch")
        except Exception as exc:
            errors.append({"error": "BROWSER_INTERRUPTED", "reason": type(exc).__name__})
            break
        blocked = False
        for item, reply in zip(group, replies):
            if reply.get("status") in (401, 403, 429):
                blocked = True
            try:
                raw, tables, count = _parse(item, reply)
            except (KeyError, ValueError, TypeError, UnicodeError) as exc:
                if str(exc) == "Blocked filing":
                    blocked = True
                errors.append(dict(item, error=type(exc).__name__, http_status=reply.get("status")))
                continue
            if batch.size + len(raw) + len(tables) > MAX_BATCH:
                flush()
            batch.add(item, raw, tables, count, target)
            del raw, tables
            if len(batch.rows) == BATCH:
                flush()
        del replies
        if blocked:
            break
    flush()
    batch.zip.close()


def collect(session, page, items, dest: Path, target, *, dated_master=None,
            nse_master=None, register=None, review_cutoff=None):
    """Return only whole, confirmed records. A missing receipt never advances coverage."""
    client, deadline = session
    errors = []
    accepted = {}
    keys = [_key(row) for row in items]
    store = None
    try:
        _check(date.fromisoformat(target).isoformat() == target, "Invalid run date")
        _check(items and len(set(keys)) == len(items) == len({i["url"] for i in items}),
               "Duplicate weekly filing")
        _check(len({i["scrip_code"] for i in items}) == len(items) or
               all("selection" in i for i in items), "Ambiguous weekly population")
        for item in items:
            code = item["scrip_code"]
            _check(re.fullmatch(r"[0-9]{6}", code) and official(item["url"])
                   and re.search("/" + code + r"_[^/]+\.html$", item["url"], re.I),
                   "Unbound source")
        store = Drive(client)
        selected = {}
        for record in sorted(store.batches(target), reverse=True):
            for key in record[2]:
                selected.setdefault(key, record)
        grouped = {}
        for k, row in zip(keys, items):
            if k in selected and row.get("publication_time") and row.get("quarter"):
                grouped.setdefault(selected[k][1], set()).add(k)
        for wanted in grouped.values():
            if _reserve_expired(deadline):
                errors.append({"error": "WEEKLY_RESTORE_BUDGET_EXHAUSTED"})
                break
            if _memory_pressure():
                errors.append({"error": "WEEKLY_MEMORY_RESERVE"})
                break
            record = selected[next(iter(wanted))]
            accepted.update(_restore(store, record, wanted, target))
        pending = [item for item, k in zip(items, keys) if k not in accepted]
        if not errors and pending:
            _capture(store, page, pending, accepted, errors, target, len(items), deadline)
    except Exception as exc:
        # An uncertain write is reconciled from Drive on the next actual run.
        errors.append({"error": "WEEKLY_CHECKPOINT_HELD", "reason": type(exc).__name__})
        store = None

    rows = [accepted[k] for k in keys if k in accepted]
    reference = {}
    if any("selection" in i for i in items):
        from types import SimpleNamespace
        from titan.pipeline.four_levels import load
        levels = load(client, SimpleNamespace(session_date=target), datetime.fromisoformat(now()))
        reference = {r['bse']: isin for isin, r in levels.get('by_isin', {}).items() if r['bse']}
    for item, key in zip(items, keys):
        if key in accepted and "selection" in item:
            row = accepted[key]
            # The same immutable document can have a different role on a later run.
            row["selection"] = item["selection"]
            row["qualification"] = qualification(item, row["ownership_header"], reference)
    selected_rows = [r for r in rows if "qualification" in r]
    context = None
    if selected_rows:
        if dated_master is None and nse_master is None and register is None:
            from titan.ingest.listing_runtime import weekly_scope
            context = weekly_scope(client, target)
            dated_master, nse_master, register = context.bse, context.nse, context.events
            review_cutoff = dated_master.as_of if dated_master else datetime.fromisoformat(now())
        try:
            decisions = review_batch(selected_rows, target, master=dated_master,
                                     expected=[r for r in items if "selection" in r])
            for row in selected_rows:
                row["evidence_review"] = decisions[row["url"]]
                row.pop("listing_review", None)
                if dated_master is not None or nse_master is not None or register is not None:
                    cutoff = review_cutoff or (dated_master.as_of if dated_master else None)
                    if cutoff is None or cutoff.utcoffset() is None:
                        raise ValueError("A dated listing review needs a cutoff")
                    from titan.ingest.ownership_selection import IST
                    if cutoff.astimezone(IST).date().isoformat() != target:
                        raise ValueError("Listing cutoff does not match target")
                    if row["table_evidence"].get("valid"):
                        scope = dict(row, filing_nse_symbol=row["table_evidence"]["filing_nse_symbol"])
                        try:
                            result = listing_check(scope, dated_master, nse_master, register, cutoff)
                            if context and row["scrip_code"] in context.conflicts:
                                result["review_flags"].append("unresolved_change_of_isin")
                        except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
                            result = dict(bse_disposition="unverified_listing",
                                          review_flags=["inconsistent_filing_or_event"],
                                          approved_for_current_ownership=False,
                                          trading_permission="unverified", settlement_verified=False)
                        row["listing_review"] = result
                        decision = row["evidence_review"]
                        if result["review_flags"]:
                            decision.update(role="held", evidence_key=None, shared_observation=False,
                                            holds=sorted(set(decision["holds"] + result["review_flags"])))
                    else:
                        row["listing_review"] = dict(bse_disposition="invalid_evidence",
                            approved_for_current_ownership=False, trading_permission="unverified",
                            settlement_verified=False)
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
            errors.append({"error": "OWNERSHIP_REVIEW_HELD", "reason": type(exc).__name__})
            for row in selected_rows:
                row.pop("evidence_review", None)
                row.pop("listing_review", None)
    remaining = [row for row, k in zip(items, keys) if k not in accepted]
    if remaining and not errors:
        errors.append({"error": "UNFINISHED_OWNERSHIP"})
    progress = dict(schema=SCHEMA, target=target, population=len(items), validated=len(rows),
                    reused=sum(bool(r["reused_from_run"]) for r in rows), remaining=remaining,
                    errors=errors, finished_at=now(), complete=not errors and not remaining)
    progress.update(issuer_count=len({i["scrip_code"] for i in items}),
                    current_positions_verified=0,
                    selection_checks=sum(bool(r.get("qualification", {}).get("holds")) for r in rows))
    if context:
        progress["listing_scope"] = context.summary()
    receipts = _json(rows)
    if store is not None:
        try:
            audit = _json(dict(progress, receipts=rows))
            store.save(f"progress_{target}_{_sha(audit)}.json", audit, "application/json")
        except Exception as exc:
            errors.append({"error": "WEEKLY_PROGRESS_HELD", "reason": type(exc).__name__})
            progress["complete"] = False
    (dest / "ownership_receipts.json").write_bytes(receipts)
    (dest / "ownership_progress.json").write_bytes(_json(progress))
    print("WEEKLY_OWNERSHIP", len(rows), len(items), progress["reused"], len(errors), flush=True)
    return rows, errors
