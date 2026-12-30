"""Build a reproducible, standard-library-only reader for a reviewed checkout."""
from pathlib import Path
import sys
from zipfile import ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ('titan/__init__.py', 'titan/pipeline/__init__.py',
           'titan/pipeline/review_contract.py', 'titan/pipeline/preliminary.py',
           'titan/pipeline/scheduled_reader.py')


def build(target):
    with ZipFile(target, 'x') as z:
        for name in SOURCES:
            z.writestr(ZipInfo(name), (ROOT / name).read_bytes())
        z.writestr(ZipInfo('__main__.py'), b'from titan.pipeline.scheduled_reader import main\nraise SystemExit(main())\n')


if __name__ == '__main__':
    build(sys.argv[1])
