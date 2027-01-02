"""Build a reproducible, standard-library-only reader for a reviewed checkout."""
from hashlib import sha256
import json
from pathlib import Path
import sys
from zipfile import ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ('titan/__init__.py', 'titan/pipeline/__init__.py',
           'titan/pipeline/ordinary_evidence.py', 'titan/pipeline/observation_register.py',
           'titan/pipeline/review_routes.py', 'titan/pipeline/route_scope.py',
           'titan/pipeline/window_evidence.py',
           'titan/pipeline/review_contract.py', 'titan/pipeline/preliminary.py',
           'titan/pipeline/scan_checklist.py', 'titan/pipeline/research_handoff.py', 'titan/pipeline/filing_subset.py',
           'titan/pipeline/review_worklist.py', 'titan/pipeline/review_batches.py', 'titan/pipeline/assessment_workflow.py',
           'titan/pipeline/worker_status.py', 'titan/pipeline/scheduled_reader.py',
           'titan/pipeline/review_delivery.py', 'titan/pipeline/connector_pickup.py')


def build(target):
    root = ROOT / 'titan'
    sources = {p.relative_to(root).as_posix(): sha256(p.read_bytes()).hexdigest()
               for p in root.rglob('*.py')}
    approved = sha256(json.dumps(sources, ensure_ascii=False, sort_keys=True,
                                separators=(',', ':')).encode()).hexdigest()
    with ZipFile(target, 'x') as z:
        z.writestr(ZipInfo('titan/pipeline/approved_source.sha256'), approved.encode('ascii'))
        for name in SOURCES:
            z.writestr(ZipInfo(name), (ROOT / name).read_bytes())
        z.writestr(ZipInfo('ordinary_reader.py'), (ROOT / 'tools/ordinary_reader.py').read_bytes())
        z.writestr(ZipInfo('review_pages.py'), (ROOT / 'tools/review_pages.py').read_bytes())
        z.writestr(ZipInfo('__main__.py'), b'''import sys
if sys.argv[1:2] == ['--ordinary']:
    from ordinary_reader import main
elif sys.argv[1:2] == ['--drive']:
    del sys.argv[1]
    from titan.pipeline.connector_pickup import main
elif sys.argv[1:2] in (['--drive-index'], ['--drive-page']):
    from review_pages import main
else:
    from titan.pipeline.scheduled_reader import main
raise SystemExit(main())
''')


if __name__ == '__main__':
    build(sys.argv[1])
