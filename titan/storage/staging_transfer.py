"""Group staging inventory calls by folder. Keep individual object IDs and verify each write."""
from collections import Counter
from collections.abc import Sequence
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from hashlib import sha256
from threading import local
from time import monotonic
import logging

LOG = logging.getLogger(__name__)
LARGE = 1024 * 1024
WINDOW = 4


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


def _completed(pool, send, tasks):
    """Refill only free slots. A large file owns the entire window until done."""
    pending = set()

    def collect():
        done, _ = wait(pending, return_when=FIRST_COMPLETED)
        pending.difference_update(done)
        # Surface any observed failure before authorizing another submission.
        return [future.result() for future in done]

    for folder, path in tasks:
        if path.stat().st_size > LARGE:
            while pending:
                yield from collect()
            yield pool.submit(send, folder, path).result()
        else:
            if len(pending) == WINDOW:
                yield from collect()
            pending.add(pool.submit(send, folder, path))
    while pending:
        yield from collect()


def transfer(client, factory, tasks: Sequence, manifests, mime):
    started = monotonic()
    expected = {}
    for folder, path in tasks:
        names = expected.setdefault(folder, set())
        if path.name in names:
            raise ValueError("Duplicate staging path")
        names.add(path.name)
    # Check sparse folders too. This avoids redundant writes and catches
    # ambiguous destinations before any file is created or replaced.
    workers = local()
    counts = Counter()
    elapsed = Counter()

    def connection():
        if not hasattr(workers, "client"):
            workers.client = factory()
        return workers.client

    def inventory(pool, folders):
        """Bound independent read-only listings to the existing worker window."""
        if len(folders) == 1:
            folder, names = next(iter(folders.items()))
            return {folder: _snapshot(client, folder, names)}

        def inspect(folder, names):
            return folder, _snapshot(connection(), folder, names)

        observed = {}
        pending = set()
        todo = iter(folders.items())
        while len(observed) < len(folders):
            while len(pending) < WINDOW:
                item = next(todo, None)
                if item is None:
                    break
                pending.add(pool.submit(inspect, *item))
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            observed.update(f.result() for f in done)
        return observed

    def send(folder, path):
        transport = connection()
        data = path.read_bytes()
        digest = sha256(data).hexdigest()
        old = before.get(folder, {}).get(path.name)
        start = monotonic()
        if old and old[1] == digest:
            fid, action = old[0], "reused"
        else:
            insert = not old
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

    identities = set()

    def phase(pool, items, label):
        if not items:
            return
        written = {}
        phase_start = monotonic()
        write_end = None
        verified = False
        largest_latency = 0
        large = 0
        try:
            for folder, name, fid, digest, action, size, seconds in _completed(pool, send, items):
                if fid in identities:
                    raise ValueError("Shared Drive staging identity")
                identities.add(fid)
                written.setdefault(folder, {})[name] = (fid, digest)
                counts[action] += 1
                counts["bytes"] += size
                elapsed[action] += seconds
                largest_latency = max(largest_latency, seconds)
                large += int(size > LARGE)
            write_end = monotonic()
            if inventory(pool, written) != written:
                raise ValueError("Drive staging readback differs")
            verified = True
        finally:
            end = monotonic()
            boundary = write_end if write_end is not None else end
            LOG.info("TITAN_TRANSFER_TIMING phase=%s verified=%s objects=%d large=%d "
                     "write_s=%.3f readback_s=%.3f slowest_write_s=%.3f",
                     label, verified, len(items), large, boundary - phase_start,
                     end - boundary, largest_latency)

    with ThreadPoolExecutor(max_workers=WINDOW) as pool:
        before = inventory(pool, expected)
        inventory_seconds = monotonic() - started
        existing = [fid for scope in before.values() for fid, _ in scope.values()]
        if len(existing) != len(set(existing)):
            raise ValueError("Shared Drive staging identity before transfer")

        def kind(item):
            name = item[1].name
            return 2 if name == "ingest_summary.json" else int(name in manifests or name == "manifest.json")
        for group, label in enumerate(("content", "manifest", "summary")):
            phase(pool, [item for item in tasks if kind(item) == group], label)
    LOG.info("TITAN_TRANSFER_TIMING inventory_s=%.3f folders=%d", inventory_seconds, len(before))
    LOG.info("TITAN_STAGING verified=%d wall_s=%.3f counts=%s cumulative_seconds=%s",
             len(tasks), monotonic() - started, dict(counts), dict(elapsed))
    return dict(counts)
