"""One-off offline import: python -m titan.storage.import_nse_history RAW.zip IDENTITY.zip OUTPUT_DIR."""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import tempfile
import zipfile
from datetime import date, datetime, timezone
from pathlib import Path

from titan.storage.eod_history import MAX_MEMBER, build_eod_bundle, bundle_paths, restore_eod_bundle
from titan.storage.nse_historical_identity import udiff_name


def member(archive: zipfile.ZipFile, name: str) -> bytes:
    if archive.getinfo(name).file_size > MAX_MEMBER:
        raise ValueError(f"Oversized archive member: {name}")
    return archive.read(name)


def import_files(raw_file: Path, identities: Path, output: Path) -> tuple[list[str], dict[str, str]]:
    output.mkdir(parents=True, exist_ok=True)
    ready = []
    gaps = {}
    with zipfile.ZipFile(raw_file) as raw, zipfile.ZipFile(identities) as proofs:
        for archive in (raw, proofs):
            if len(set(archive.namelist())) != len(archive.namelist()):
                raise ValueError("Duplicate ZIP member")
        [audit_file] = [n for n in raw.namelist() if n.startswith("history_validation_") and n.endswith(".csv")]
        rows = [r for r in csv.DictReader(io.StringIO(member(raw, audit_file).decode("utf-8-sig"))) if r["dataset"] == "NSE"]
        receipts = json.loads(member(proofs, "acquisition.json"))
        by_date = {r["session"]: r for r in receipts}
        if len(by_date) != len(receipts) or len({r["session"] for r in rows}) != len(rows):
            raise ValueError("Duplicate session in acquisition or source inventory")
        for row in rows:
            if row["production_bundle"]:
                continue
            session = row["session"]
            try:
                day = date.fromisoformat(session)
                receipt = by_date[session]
                name = udiff_name(day)
                source = member(proofs, name)
                price, manifest = bundle_paths(day, "NSE")[:2]
                csv_name = Path(price).name
                prices = member(raw, f"{day}/{csv_name}")
                price_sha = hashlib.sha256(prices).hexdigest()
                if price_sha != row["sha256"] or hashlib.sha256(source).hexdigest() != receipt["sha256"]:
                    raise ValueError("Source digest mismatch")
                with tempfile.TemporaryDirectory(dir=output) as tmp:
                    shadow = Path(tmp) / "shadow" / "NSE" / session
                    existing = list(output.glob(f"eod-v2_{day}_NSE_*.zip"))
                    if existing:
                        [bundle] = existing
                        restore_eod_bundle(bundle.name, bundle.read_bytes(), shadow)
                        if ((shadow / price).read_bytes() != prices or
                                (shadow / "nse_market_data" / name).read_bytes() != source):
                            raise ValueError("Existing recovery has different source bytes")
                        ready.append(bundle.name)
                        continue
                    stage = Path(tmp) / "staging" / session
                    market = stage / "nse_market_data"
                    market.mkdir(parents=True)
                    (stage / price).write_bytes(prices)
                    (market / name).write_bytes(source)
                    (stage / manifest).write_text(json.dumps({
                        "report_date": session, "finished_at": datetime.now(timezone.utc).isoformat(),
                        "historical_identity": receipt, "recovery": "one-off historical import",
                        "datasets": [{"dataset": "equity_delivery", "file": csv_name, "sha256": price_sha,
                                      "status": "VALIDATED_DATED_CSV", "source_url": row["source_url"]}],
                    }, sort_keys=True))
                    result = build_eod_bundle(stage, "NSE")
                    if result is None:
                        raise ValueError("Date, file, identity or price cross-check did not pass (see warning)")
                    archive_name, data = result
                    restore_eod_bundle(archive_name, data, shadow)
                    target = Path(tmp) / archive_name
                    target.write_bytes(data)
                    target.rename(output / archive_name)
                    ready.append(archive_name)
            except (KeyError, ValueError, OSError, zipfile.BadZipFile) as exc:
                gaps[session] = str(exc)
    return ready, gaps


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("prices", "identities", "output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    ready, gaps = import_files(args.prices, args.identities, args.output)
    print(json.dumps({"ready": len(ready), "gaps": gaps}, indent=2))
    return int(bool(gaps))


if __name__ == "__main__":
    raise SystemExit(main())
