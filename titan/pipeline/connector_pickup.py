"""Standard-library entry point for scheduled tasks using an authenticated Drive connector.

The trusted task supplies a fixed hash of the approved folder bindings and two
independent exact-name metadata exports around the downloads. Never accept an
inventory supplied by the research publisher. No access tokens in this reader.
"""
from argparse import ArgumentParser
from datetime import datetime
import json
from pathlib import Path
import re

from titan.pipeline.preliminary import FLAGS, sha
from titan.pipeline.review_contract import IST, parse, require
from titan.pipeline.review_delivery import read_delivery
from titan.pipeline.scheduled_reader import _TIMES, _pickup_claims


class _Export:
    """Every lookup, including an absent ordinary receipt, must be explicit."""
    def __init__(self, root):
        self.root = root
        self.tables = []
        self.calls = set()
        for phase in ('before', 'after'):
            inventory = parse((root / (phase + '.json')).read_bytes())
            table = {}
            for row in inventory:
                key = row['folder'], row['name']
                require(key not in table and row['complete'] is True)
                hits = row['matches']
                require(isinstance(hits, list) and len(hits) <= 1)
                entry = hits[0] if hits else None
                if hits:
                    require(entry['name'] == row['name'] and entry['parents'] == [row['folder']]
                            and re.fullmatch(r'[A-Za-z0-9_-]{1,200}', entry['id'])
                            and entry['modifiedTime'] and entry['sha256Checksum'])
                table[key] = entry
            self.tables.append(table)

    def find_file(self, folder, name, *, require_unique):
        key = folder, name
        require(require_unique and key in self.tables[0] and key in self.tables[1])
        phase = int(key in self.calls)
        self.calls.add(key)
        return self.tables[phase][key]

    def download_bytes(self, ident):
        require(re.fullmatch(r'[A-Za-z0-9_-]{1,200}', ident))
        source = self.root / 'objects' / ident
        require(not source.is_symlink() and not source.parent.is_symlink())
        return source.read_bytes()


def read_export(root, *, bindings, bindings_sha256, mode, target, as_of):
    try:
        require(sha(bindings) == bindings_sha256)
        config = parse(bindings)
        return read_delivery(_Export(Path(root)), folders=config['folders'],
                             withdrawals_id=config['withdrawals_id'], mode=mode, target=target, as_of=as_of)
    except (OSError, KeyError, ValueError, TypeError, AttributeError, RecursionError, OverflowError):
        return dict(status='REJECTED', claims=_pickup_claims(), worker=dict(status='NOT_CHECKED'), **FLAGS)


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('folder', type=Path)
    parser.add_argument('bindings', type=Path)
    parser.add_argument('bindings_sha256')
    parser.add_argument('mode', choices=tuple(_TIMES))
    parser.add_argument('target')
    args = parser.parse_args()
    try:
        raw = args.bindings.read_bytes()
    except OSError:
        raw = b''
    result = read_export(args.folder, bindings=raw, bindings_sha256=args.bindings_sha256,
                         mode=args.mode, target=args.target, as_of=datetime.now(IST))
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))
    return 0 if result['status'] == 'PRELIMINARY' else 1
