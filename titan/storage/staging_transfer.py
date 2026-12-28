"""Group staging inventory calls by folder. Keep individual object IDs and verify each write."""
from collections import Counter
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from threading import local
from time import monotonic
import logging

LOG = logging.getLogger(__name__)
LARGE = 1024 * 1024


def _snapshot(client, folder, expected):
    result = {}
    for row in client.list_files(folder):
        name = row["name"]
        if name not in expected:
            continue
        if name in result or not row.get("id"):
            raise ValueError("Ambiguous staging destination")
        result[name] = (row["id"], row.get("sha256Checksum"))
    return result


def _batches(tasks):
    small = []
    for folder, path in tasks:
        large = path.stat().st_size > LARGE
        if small and (large or len(small) == 4):
            yield small
            small = []
        if large:
            yield [(folder, path)]
        else:
            small.append((folder, path))
    if small:
        yield small


def transfer(client, factory, tasks: Sequence, manifests, mime):
    started = monotonic()
    expected = {}
    for folder, path in tasks:
        names = expected.setdefault(folder, set())
        if path.name in names:
            raise ValueError("Duplicate staging path")
        names.add(path.name)
    # Replace N lookups with one paged listing before and after each dense folder.
    # Small folders retain the existing client path.
    before = {f: _snapshot(client, f, names) for f, names in expected.items() if len(names) >= 8}
    workers = local()
    counts = Counter()
    elapsed = Counter()

    def send(folder, path):
        if not hasattr(workers, "client"):
            workers.client = factory()
        transport = workers.client
        data = path.read_bytes()
        digest = sha256(data).hexdigest()
        old = before.get(folder, {}).get(path.name)
        start = monotonic()
        if old and old[1] == digest:
            fid, action = old[0], "reused"
        else:
            insert = folder in before and not old
            write = transport.create_bytes if insert else transport.upsert_bytes
            try:
                fid, _ = write(folder, path.name, data, mimetype=mime(path))
            except (TimeoutError, ConnectionError):
                # Inspect the uncertain object once. Never issue a second write.
                check = _snapshot(transport, folder, {path.name}).get(path.name)
                if not check or check[1] != digest:
                    raise
                fid = check[0]
            if not fid or (old and old[0] != fid):
                raise ValueError("Staging identity changed")
            action = "created" if insert else "upserted"
        return folder, path.name, fid, digest, action, len(data), monotonic() - start

    def phase(pool, items):
        written = {}
        for batch in _batches(items):
            futures = [pool.submit(send, *item) for item in batch]
            for future in futures:
                folder, name, fid, digest, action, size, seconds = future.result()
                written.setdefault(folder, {})[name] = (fid, digest)
                counts[action] += 1
                counts["bytes"] += size
                elapsed[action] += seconds
        for folder, files in written.items():
            if _snapshot(client, folder, files) != files:
                raise ValueError("Drive staging readback differs")
    with ThreadPoolExecutor(max_workers=4) as pool:
        def kind(item):
            name = item[1].name
            return 2 if name == "ingest_summary.json" else int(name in manifests or name == "manifest.json")
        for group in range(3):
            phase(pool, [item for item in tasks if kind(item) == group])
    LOG.info("TITAN_STAGING verified=%d wall_s=%.3f counts=%s cumulative_seconds=%s",
             len(tasks), monotonic() - started, dict(counts), dict(elapsed))
    return dict(counts)
