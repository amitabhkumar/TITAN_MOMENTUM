"""Local, hash-verified retrieval by handoff reference or full SOP identifier."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re

from titan.pipeline.research_archive import pin


def read_pin(root, ref):
    digest = ref["sha256"]
    if not re.fullmatch("[a-f0-9]{64}", digest) or ref["file_id"] != "research_archive/" + digest:
        raise ValueError("Invalid archive pointer")
    raw = root(digest) if callable(root) else (root / digest).read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError("Evidence checksum mismatch")
    return raw


def verified_locations(root, pins, drive_ids, client):
    """Read-only, optional Drive binding. Missing or unverified remote IDs never replace a local pin."""
    locations = {}
    for pin in pins:
        local = read_pin(root, pin)
        digest = pin["sha256"]
        if digest in locations:
            continue
        locator = drive_ids.get(digest)
        if locator and client.download_bytes(locator) != local:
            raise ValueError("Remote readback differs from pinned evidence")
        locations[digest] = dict(**pin, drive_file_id=locator or None,
                                 state="Drive verified" if locator else "Local only")
    return locations


class EvidenceIndex:
    """Full IDs are authoritative. Compact aliases are reversible within the pinned run."""
    def __init__(self, root, doc, audit):
        self.root = root
        self.audit = audit
        self.refs = {}
        self.ids = {}
        for field, key, prefix in (
                ("events", "event_id", "e"), ("evidence", "evidence_id", "s"),
                ("candidates", "candidate_id", "c"), ("metrics", "snapshot_id", "m"),
                ("securities", "listing_id", "l"), ("access", "access_id", "a"),
                ("warnings", "warning_id", "w")):
            for i, item in enumerate(doc[field]):
                uid = item[key]
                alias = prefix + sha256(uid.encode()).hexdigest()[:12]
                if uid in self.ids or alias in self.refs:
                    raise ValueError("Duplicate evidence identifier or alias")
                self.ids[uid] = alias
                self.refs[alias] = [uid, field, i]

    def resolve(self, uid):
        return self.ids[uid]

    def save(self, data, pages):
        bodies = {key: {"original": pin(self.root, pdf), "text": pin(self.root, text)}
                  for key, (pdf, text) in data.notice_bodies.items()}
        return pin(self.root, dict(audit=self.audit, references=self.refs, bodies=bodies, pages=pages))


class Lookup:
    def __init__(self, root, handoff):
        self.root = root
        self.index = json.loads(read_pin(root, handoff["retrieval_map"]))
        if self.index["audit"] != handoff["audit"]:
            raise ValueError("Wrong-run evidence index")
        self.digest_id = handoff["digest_id"]
        self.doc = None
        if sorted(self.index["pages"]) != handoff["page_ids"]:
            raise ValueError("Review page manifest mismatch")
        self.refs = self.index["references"]
        self.reverse = {entry[0]: key for key, entry in self.refs.items()}

    def fetch(self, key, *, attachment=None):
        if key in self.index["pages"]:
            page = json.loads(read_pin(self.root, self.index["pages"][key]))
            if page["digest_id"] != self.digest_id:
                raise ValueError("Wrong-run page")
            return page
        if self.doc is None:
            self.doc = json.loads(read_pin(self.root, self.index["audit"]))
        if self.doc["digest_id"] != self.digest_id:
            raise ValueError("Wrong-run research record")
        uid, field, offset = self.refs[self.reverse.get(key, key)]
        item = self.doc[field][offset]
        if uid not in item.values():
            raise ValueError("Evidence reference does not identify this record")
        if not attachment:
            return item
        if field != "evidence" or not uid.startswith("source."):
            raise ValueError("Specify the filing evidence ID")
        body = self.index["bodies"].get(uid.removeprefix("source."))
        if not body:
            raise ValueError("Body unavailable at cutoff. No network fallback.")
        if attachment == "text":
            return json.loads(read_pin(self.root, body["text"]))
        if attachment == "original" and item["archive_ref"] == body["original"]:
            return read_pin(self.root, body["original"])
        raise ValueError("Invalid attachment reference")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("reference")
    parser.add_argument("--text", action="store_true")
    args = parser.parse_args()
    reader = Lookup(args.input.parent.parent / "research_archive", json.loads(args.input.read_bytes()))
    print(json.dumps(reader.fetch(args.reference, attachment="text" if args.text else None), ensure_ascii=False))


if __name__ == "__main__":
    main()
