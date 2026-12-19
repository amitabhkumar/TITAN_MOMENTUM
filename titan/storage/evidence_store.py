"""Publish the verified evidence graph before advertising a review index."""
import json
import re

INDEX = "sop_v3_review_index.json"


def references(value):
    if isinstance(value, dict):
        if str(value.get("file_id", "")).startswith("research_archive/"):
            yield value
        else:
            for child in value.values():
                yield from references(child)
    elif isinstance(value, list):
        for child in value:
            yield from references(child)


def graph(root, index):
    from titan.pipeline.evidence_lookup import read_pin
    stack = list(references(index))
    seen = set()
    while stack:
        ref = stack.pop()
        digest = ref["sha256"]
        if ref["file_id"] != "research_archive/" + digest:
            raise ValueError("Archive ID mismatch")
        if digest in seen:
            continue
        raw = read_pin(root, ref)
        seen.add(digest)
        if raw.startswith((b"{", b"[")):
            stack.extend(references(json.loads(raw)))
        yield digest, raw


def publish_index(client, path):
    from titan.pipeline.evidence_lookup import Lookup, read_pin
    root = path.parent.parent / "research_archive"
    index = json.loads(path.read_bytes())
    Lookup(root, index)
    for key in ("audit", "decision_input"):
        doc = json.loads(read_pin(root, index[key]))
        if doc["digest_id"] != index["digest_id"]:
            raise ValueError("Mismatched research run")
    folder = client.ensure_folder("research_archive")
    # Only publish transitive dependencies of this run. Never upload a prior working directory.
    bindings = {}
    for digest, raw in graph(root, index):
        existing = client.find_file(folder, digest, require_unique=True)
        if existing:
            fid = existing["id"]
        else:
            fid, _ = client.create_bytes(folder, digest, raw, mimetype="application/octet-stream")
        if not fid or client.download_bytes(fid) != raw:
            raise ValueError(f"Evidence readback failed for {digest}")
        bindings[digest] = fid
    index["drive_file_ids"] = bindings
    return json.dumps(index, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def remote_lookup(client, index):
    """A cold reader retrieves only requested hashes. It never calls an exchange."""
    from titan.pipeline.evidence_lookup import Lookup
    bindings = index["drive_file_ids"]
    def load(digest):
        fid = bindings[digest]
        if not isinstance(fid, str) or not re.fullmatch("[A-Za-z0-9_-]+", fid):
            raise ValueError("Invalid Drive file ID")
        return client.download_bytes(fid)
    return Lookup(load, index)
