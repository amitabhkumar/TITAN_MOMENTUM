"""Private Drive journal adapter for a pre-reserved scheduled review.

The reservation is a trusted mapping pinned by the common publisher BEFORE
dispatch, shared by all invocations of the same mode and session. Never
allocate from inside a worker or fall back to a lookup by filename.
The caller owns routing and verification of the reservation.
"""
from hashlib import sha256
import re

from titan.pipeline.review_recovery import Hold, canonical


class DriveJournal:
    def __init__(self, client, folder, slot, ids, *, reservation_sha256):
        plan = dict(folder=folder, slot=slot, ids=ids)
        if (sha256(canonical(plan)).hexdigest() != reservation_sha256
                or not re.fullmatch("[a-f0-9]{64}", slot)
                or not folder or not ids or len(set(ids.values())) != len(ids)
                or any(not re.fullmatch("[a-zA-Z0-9_-]+", x) for x in ids.values())):
            raise Hold("Missing or conflicting Drive reservation")
        self.slot, self.folder, self.ids = slot, folder, dict(ids)
        self.client = client

    def _ref(self, key):
        if key not in self.ids:
            raise Hold("Unreserved journal step")
        return self.ids[key], "review-" + self.slot + "-" + key

    def get(self, key):
        file_id, name = self._ref(key)
        try:
            meta = self.client.service.files().get(
                fileId=file_id, fields="id,name,parents,trashed,shared,sha256Checksum"
            ).execute()
        except Exception as exc:
            if getattr(getattr(exc, "resp", None), "status", None) == 404:
                return None  # Only a create with the exact same ID is allowed.
            raise Hold("Drive journal unavailable") from None
        if (meta.get("id") != file_id or meta.get("name") != name
                or meta.get("parents") != [self.folder]
                or meta.get("trashed") is not False or meta.get("shared") is not False):
            raise Hold("Unverified journal object")
        data = self.client.download_bytes(file_id)
        if sha256(data).hexdigest() != meta.get("sha256Checksum"):
            raise Hold("Journal checksum mismatch")
        return data

    def create(self, key, data):
        file_id, name = self._ref(key)
        if self.get(key) is not None:
            return False
        try:
            saved = self.client.service.files().create(
                body=dict(id=file_id, name=name, parents=[self.folder]),
                media_body=self.client._make_media_upload(data, "application/octet-stream"),
                fields="id"
            ).execute()
        except Exception:
            # A concurrent winner or an ambiguous response is never ownership.
            if self.get(key) is None:
                raise Hold("Unknown Drive save") from None
            return False
        if saved.get("id") != file_id or self.get(key) != data:
            raise Hold("Unverified Drive save")
        return True


def reserve(client, folder, slot, inputs):
    """Publisher only, once per slot before dispatch. Persist and pin the
    returned plan alongside the selected handoff. Reuse on restart.
    """
    keys = {"pin", "extra-read", "complete"}
    keys.update("failure-" + name for name in ("input", "validation", "conflict"))
    for name in ("record", "pdf", "pdf-recovery"):
        keys.update((name, name + "-started", name + "-sha", "failure-" + name))
    for name in ("record", "pdf"):
        keys.update((name + "-save", name + "-verified"))
        keys.update("failure-" + name + "-" + suffix
                    for suffix in ("unknown", "mismatch", "lookup"))
    for value in inputs:
        if not re.fullmatch("[0-9a-f]{64}", value):
            raise Hold("Invalid input pin")
        keys.update(("read-" + value, "fetch-" + value))
    if not folder or not re.fullmatch("[0-9a-f]{64}", slot) or len(keys) > 1000:
        raise Hold("Invalid reservation")
    values = client.service.files().generateIds(count=len(keys), space="drive").execute()["ids"]
    if len(values) != len(keys) or len(set(values)) != len(keys):
        raise Hold("Incomplete reservation")
    return dict(folder=folder, slot=slot, ids=dict(zip(sorted(keys), values)))
