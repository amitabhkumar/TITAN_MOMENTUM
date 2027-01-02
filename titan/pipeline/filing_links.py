"""Read exact notice attachments already witnessed in the same BSE UI capture.

These references are original-document leads only. No implicit download, synthetic
URL, secondary search, or clearance of a missing assessment is permitted here.
"""
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256
import re
from time import monotonic

from titan.pipeline.review_contract import IST, parse, require


def _read(path, ref=None):
    require(not path.is_symlink() and path.is_file() and 0 < path.stat().st_size <= 8 * 1024**2)
    raw = path.read_bytes()
    checksum = sha256(raw).hexdigest()
    if ref is not None:
        require(ref['file'] == path.name and ref['bytes'] == len(raw) and checksum == ref['sha256'])
    return parse(raw), checksum


def observed_links(doc, staging, started, observed, stop):
    from titan.pipeline.partial_review import _JOBS
    from titan.pipeline.staged_loader import _announcement_public_time
    from titan.pipeline.consolidation import instant, notice_map
    from titan.ingest.filing_archive import attachment
    run = doc['run_metadata']
    job, group = _JOBS[run['mode']]
    day = run['session_date']
    require(started.astimezone(IST).date().isoformat() == day == observed.date().isoformat())
    base = staging / job / day
    folder = base / group / 'announcements'
    require(not any(p.is_symlink() for p in (staging, base.parent, base, folder.parent, folder)))
    summary, summary_sha = _read(base/'ingest_summary.json')
    source, manifest_sha = _read(folder/'manifest.json')
    top = summary['steps'][group]['manifest']
    embedded, = [x for x in top['datasets'] if x['dataset'] == 'announcements']
    require(summary['job'] == job and summary['date_tag'] == day
            and summary['started_at_ist'] == started.isoformat()
            and not any((top['date_plan']['historical_replay'], top['date_plan']['announcement_window_truncated']))
            and source == {k:v for k,v in embedded.items() if k not in ('execution_calendar_date', 'date_policy')}
            and source['requested_report_date'] == day and not source.get('access_errors')
            and source['status'] == 'VALIDATED_DATED_RECORDS' and source['page_http_status'] == 200
            and source['record_dates_match'] is source['unique_ids'] is True
            and source['source_url'] == 'https://www.bseindia.com/corporates/ann.html')
    start = datetime.fromisoformat(source['started_at'])
    end = datetime.fromisoformat(source['finished_at'])
    require(started <= start <= end <= datetime.fromisoformat(summary['finished_at_ist']) <= observed)
    # The post-market gap is current-day work. No previous session URL is silently substituted.
    rec, = [x for x in source['daily_reconciliation'] if x['date'] == day]
    require(rec['status'] == source['status'] and 1 <= len(rec['requests']) <= 300)
    ann = notice_map(doc)
    seen = Counter(x['attachment'] for x in ann.values() if x)
    leads, candidates = {}, defaultdict(set)
    for req in rec['requests']:
        require(monotonic() < stop)
        name = req['file']
        when = datetime.fromisoformat(req['retrieved_at'])
        require(re.fullmatch(day+r'_ann_(?:page|recheck)_\d+(?:_recheck)?[.]json', name)
                and req['url'].partition('?')[0] == 'https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w'
                and req['http_status'] == 200 and start <= when <= end)
        page, page_sha = _read(folder/name, req)
        dom, dom_sha = _read(folder/(name[:-5]+'_after_dom.json'), req['after_dom'])
        require(dom['url'] in (source['source_url'], source['source_url'].removesuffix('.html')))
        available = defaultdict(set)
        for node in dom.get('links', []):
            url = node.get('url') or ''
            file = attachment(url)
            if file:
                available[file].add(url)
                candidates[file].add(url)
        for r in page['Table']:
            k = str(r['NEWSID']).strip().lower()
            item = ann.get(k)
            file = str(r.get('ATTACHMENTNAME') or '').strip()
            if not item or not file or len(available[file]) != 1 or seen[file] != 1:
                continue
            public = _announcement_public_time(r)
            require(public is not None)
            public = public.astimezone(IST)
            require(item['scrip_code'] == str(r['SCRIP_CD']).strip() and item['attachment'] == file
                    and item['subject'] == r['NEWSSUB'].strip() and instant(item['news_dt']) == public
                    and public.date().isoformat() == day and public <= when)
            leads[k] = dict(news_id=k, file=file, url=next(iter(available[file])),
                            page_sha256=page_sha, dom_sha256=dom_sha, received=req['retrieved_at'],
                            manifest_sha256=manifest_sha, summary_sha256=summary_sha, body_verified=False)
    return {k:v for k,v in leads.items() if len(candidates[v['file']]) == 1}
