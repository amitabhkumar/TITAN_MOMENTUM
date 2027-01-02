"""Controlled recovery for a pinned, research-only handoff.

No job launches, dependencies outside Python's standard library or download
deadlines. Supply a private, persistent journal shared by every contender.
DirectoryJournal is for a single filesystem namespace, not independent
containers. Never infer exclusivity from a Drive filename or an mtime.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from hashlib import sha256
import importlib
import json
import os
from pathlib import Path
import re
import tempfile
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, build_opener


class Hold(RuntimeError):
    """Keep the original and the outstanding step. Never restart the job."""


def digest(data):
    return sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      allow_nan=False, separators=(",", ":")).encode()


def preflight(*optional_modules):
    """Call before any external operation. Never install during a run."""
    for name in ("hashlib", "urllib.request", "json", *optional_modules):
        try:
            importlib.import_module(name)
        except ImportError:
            raise Hold("Dependency preflight failed") from None


class DirectoryJournal:
    """Append-only records. A complete hard link wins or loses atomically."""
    def __init__(self, root, slot):
        if not re.fullmatch("[a-f0-9]{64}", slot):
            raise Hold("Invalid slot")
        self.slot = slot
        self.root = Path(root) / slot
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.root.is_symlink() or self.root.stat().st_mode & 0o077:
            raise Hold("Private journal required")

    def path(self, key):
        if not re.fullmatch("[a-z0-9_-]{1,96}", key):
            raise Hold("Invalid step")
        path = self.root / key
        if path.is_symlink():
            raise Hold("Untrusted state")
        return path

    def get(self, key):
        try:
            return self.path(key).read_bytes()
        except FileNotFoundError:
            return None

    def create(self, key, data):
        path = self.path(key)
        with tempfile.NamedTemporaryFile(dir=self.root) as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
            try:
                os.link(f.name, path)
            except FileExistsError:
                return False
            fd = os.open(self.root, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        return True


def slot_key(mode, session):
    if (mode not in {"MORNING_SCAN", "EVENING_DISCOVERY",
                     "POST_MARKET_REVIEW", "WEEKLY_REVIEW"}
            or date.fromisoformat(session).isoformat() != session):
        raise Hold("Invalid review slot")
    # A new invocation, different cutoff or conflicting target must not
    # generate a second review for an already occupied scheduled slot.
    return digest(canonical([mode, session]))


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Handoff:
    """journal.get must distinguish definite absence from lookup failure.
    journal.create is atomic create-if-absent, never an upsert.
    """
    def __init__(self, journal, *, mode, session, target, cutoff, run, revision):
        self.journal = journal
        self.slot = slot_key(mode, session)
        if journal.slot != self.slot:
            raise Hold("Journal slot mismatch")
        stamp = datetime.fromisoformat(cutoff)
        if (not run or not re.fullmatch("[0-9a-f]{64}", revision)
                or date.fromisoformat(target).isoformat() != target
                or stamp.utcoffset() is None or stamp.date().isoformat() != session):
            raise Hold("Missing or invalid review pin")
        self.pin = dict(mode=mode, session=session, target=target,
                        cutoff=cutoff, run=run, revision=revision)
        self._remember("pin", canonical(self.pin))

    def _remember(self, key, data):
        self.journal.create(key, data)
        if self.journal.get(key) != data:
            raise Hold("Conflicting or unreadable " + key)

    def _stop(self, stage):
        self.journal.create("failure-" + stage, canonical({
            "stage": stage, "at": datetime.now(timezone.utc).isoformat(),
            "slot": self.slot, "disposition": "hold",
        }))
        raise Hold(stage) from None

    def read(self, url, *, size, expected_sha256, opener=None):
        """One extra transient read shared by all files and restarts.
        Only connector-provided HTTPS URLs for previously saved inputs.
        No URL is included in any receipt or propagated error.
        """
        if self.journal.get("failure-input") is not None:
            raise Hold("Blocked input")
        try:
            u = urlsplit(url)
            if (u.scheme != "https" or not u.hostname or u.username is not None
                    or u.password is not None or u.fragment
                    or type(size) is not int or size < 1
                    or not re.fullmatch("[0-9a-f]{64}", expected_sha256)):
                self._stop("input")
            key = "read-" + expected_sha256
            data = self.journal.get(key)
            if data is None:
                if not self.journal.create("fetch-" + expected_sha256, b"started"):
                    raise Hold("Interrupted or concurrent attachment read")
                if opener is None:
                    opener = build_opener(_NoRedirect).open
                for attempt in (0, 1):
                    try:
                        with opener(url) as response:
                            if response.status != 200:
                                self._stop("input")
                            data = response.read(size + 1)
                        break
                    except (TimeoutError, URLError) as exc:
                        if isinstance(exc, HTTPError):
                            transient = (exc.code in (502, 503, 504)
                                         and not exc.headers.get("Retry-After"))
                            exc.close()
                        else:
                            transient = (isinstance(exc, TimeoutError)
                                         or isinstance(exc.reason, TimeoutError))
                        if (attempt or not transient or not self.journal.create(
                                "extra-read", expected_sha256.encode())):
                            self._stop("input")
            if len(data) != size or digest(data) != expected_sha256:
                self._stop("input")
            self._remember(key, data)
            return data
        except Hold:
            raise
        except Exception:
            self._stop("input")

    def _stage(self, key, producer, check):
        data = self.journal.get(key)
        if data is None:
            if not self.journal.create(key + "-started", b"claimed"):
                raise Hold("Concurrent or interrupted " + key)
            try:
                data = producer()
                if not isinstance(data, bytes) or not data or check(data) is not True:
                    self._stop(key)
                self._remember(key, data)
            except Hold:
                raise
            except Exception:
                self._stop(key)
        if not isinstance(data, bytes) or not data or check(data) is not True:
            self._stop(key)
        self._remember(key + "-sha", digest(data).encode())
        return data

    def _save(self, key, data, lookup, publish):
        """lookup must read back unique, private bytes or fail closed."""
        try:
            saved = lookup(key)
            if saved is None:
                if not self.journal.create(key + "-save", digest(data).encode()):
                    self._stop(key + "-unknown")
                try:
                    publish(key, data)
                except Exception:
                    # The server may have committed before the response was lost.
                    pass
                saved = lookup(key)
            if saved != data:
                self._stop(key + "-mismatch")
            self._remember(key + "-verified", digest(data).encode())
        except Hold:
            raise
        except Exception:
            self._stop(key + "-lookup")

    def deliver(self, *, validate, review, check_record, render, check_pdf,
                lookup, publish):
        """Run only after preflight. Revalidate on resume. Never repeat reasoning.

        A missing PDF can be rendered from the verified record without
        re-running review. An interrupted render has one recovery claim.
        An uncertain remote save is always read back before further action.
        """
        if self.journal.get("failure-input") is not None:
            raise Hold("Blocked input")
        try:
            if validate() is not True:
                self._stop("validation")
            if (self.journal.get("failure-validation") is not None
                    or self.journal.get("failure-conflict") is not None):
                raise Hold("Input previously rejected")
        except Hold:
            raise
        except Exception:
            self._stop("validation")

        def first_review():
            # Only the atomic winner can check for pre-existing output. A
            # slower peer might see the winner's just-published record and
            # permanently mark a valid slot as conflicting.
            if lookup("record") is not None or lookup("pdf") is not None:
                self._stop("conflict")
            return review()

        record = self._stage("record", first_review, check_record)
        self._save("record", record, lookup, publish)
        def check(data):
            return check_pdf(record, data)

        key = "pdf"
        if self.journal.get("failure-pdf") is not None:
            key = "pdf-recovery"
        try:
            pdf = self._stage(key, lambda: render(record), check)
        except Hold:
            if key != "pdf" or self.journal.get("failure-pdf") is None:
                raise
            pdf = self._stage("pdf-recovery", lambda: render(record), check)
        self._save("pdf", pdf, lookup, publish)
        proof = dict(self.pin, record_sha256=digest(record), pdf_sha256=digest(pdf))
        self._remember("complete", canonical(proof))
        return proof
