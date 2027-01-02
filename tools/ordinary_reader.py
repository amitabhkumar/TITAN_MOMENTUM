"""Local read-only projection after independently authenticated ordinary Drive pickup.

Supply the reviewed, unique six-file selection. Hashes produced from a folder
alone cannot establish sender identity. The calling reviewer must recheck the
exact Drive IDs, parents, versions, inventory and SHA-256 before and after export.
"""
import sys
from datetime import datetime
from pathlib import Path
from titan.pipeline.review_contract import IST, require, parse, read_set, digest
from titan.pipeline.preliminary import encode, sha, producer_source_sha256
from titan.pipeline.review_batches import page
from review_pages import CHECKLIST, _checked_page, MAX_OUTPUT


def view(root, contract, expected_hash, now, topic=None, offset=None, count=None):
    require(root.is_dir() and not root.is_symlink() and sha(contract)==expected_hash)
    spec = parse(contract)
    hashes, pin = spec['hashes'], spec['pin']
    require(len(hashes)==6 and len(set(hashes))==6 and set(hashes)=={p.name for p in root.iterdir()})
    data = {}
    for name in hashes:
        path = root/name
        require(path.name == name and path.is_file() and not path.is_symlink()
                and path.stat().st_size==hashes[name]['bytes'])
        data[name] = path.read_bytes()
    obj = read_set(data,hashes=hashes,pin=pin,as_of=now)
    require('ordinary_research_sha256' in obj)
    q = obj['review_queue']
    check = obj['scan_checklist']
    out = dict(status='ORDINARY_RESEARCH',source=producer_source_sha256(),view_only=True,
               slot=q['slot'],inventory_sha256=q['inventory_sha256'],contract_sha256=expected_hash,
               evidence_sha256=obj['ordinary_research_sha256'],checklist_sha256=digest(check),
               trade_clearance=False, forecast_credit=False, original_questions_closed=False,
               decision_verified=False,pdf_delivery_verified=False)
    if topic is None:
        require(offset is count is None)
        exposure = obj['filing_exposure']
        out.update(same_run_delivered=exposure['same_run_delivered'],
                   worker_dispositions=exposure['worker_dispositions'],
                   missing_ids=len(exposure['unverified_ids']), batch=obj['review_batch_index'],instruction=obj['review_instruction'],
                   checklist_counts=check['counts'],priority_new=q['priority_new'],
                   warning_count=len(obj['warnings']),gaps=obj['research_gaps'],
                   research_accounting=obj['research_handoff']['accounting'])
    elif topic in CHECKLIST:
        out = _checked_page(out,check,topic,offset,count)
    else:
        require(topic=='assigned')
        batch = page(q,offset,count)
        out.update(topic=topic,offset=offset,total=batch['total'],items=[])
        for row in batch['items']:
            if len(encode(row)) > 11000:
                row = dict(task_id=row['task_id'],item_sha256=digest(row),pointer=row['pointer'],
                           pointer_only=True,review_required=True)
            end = offset+len(out['items'])+1
            updated = dict(out,items=out['items']+[row],next_offset=end if end<batch['total'] else None)
            if len(encode(updated))>=MAX_OUTPUT:
                break
            out = updated
        require(out['items'])
    require(len(encode(out))<MAX_OUTPUT)
    return out


def main():
    try:
        require(len(sys.argv) in (5,8))
        _,_,root,pins,h,*page_args = sys.argv
        path = Path(pins)
        require(not path.is_symlink() and path.is_file())
        args = (page_args[0],int(page_args[1]),int(page_args[2])) if page_args else ()
        answer = view(Path(root),path.read_bytes(),h,datetime.now(IST),*args)
    except Exception:
        print('{"status":"REJECTED","trade_clearance":false,"forecast_credit":false}')
        return 1
    sys.stdout.buffer.write(encode(answer))
    return 0
