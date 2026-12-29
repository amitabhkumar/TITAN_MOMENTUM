"""Retain verified discovery leads across the post-sync boundary. No trading actions."""
from collections import Counter, defaultdict
import json
import re

from titan.pipeline.primary_evidence import instant, check, _object, digest

MAX_PLAN = 32_000_000


class Watch(dict):
    """Negative review receipts only. Prior answers are never promoted from this cache."""
    def __init__(self, mapping, history):
        super().__init__(mapping)
        archive = (history.get("primary") or {}).get("case_intake") or {}
        self.reviewed = defaultdict(list)
        for lead in archive.get("receipts", []):
            if lead.get("reusable") is True:
                self.reviewed[lead["news"]].append(lead)


def watch_rows(prior, captured, watch, verified):
    """Keep evidence pointers separate from the pending download list and all answers."""
    from titan.ingest.filing_archive import attachment, request_key
    rows = {x["row"]["news"]: x for x in prior}
    check(len(rows) == len(prior))
    for x in captured:
        code = x.get("code")
        if code not in watch or not verified or x.get("state") != "Listed":
            continue
        isin = watch[code]
        if (not re.fullmatch(r"[0-9]{6}", code) or not re.fullmatch(r"IN[A-Z0-9]{10}", isin)
                or not x.get("news") or not x.get("attachment") or attachment(x["url"]) != x["attachment"]):
            continue
        row = {k:x[k] for k in ("news","code","attachment","public","subject","page_hash","url","collected")}
        old = rows.get(row["news"])
        if old:
            if (old["isin"] != isin or request_key(old["row"]) != request_key(row)
                    or any(old["row"][k] != row[k] for k in ("public","subject","url"))):
                rows[row["news"]] = dict(old, conflict=True)
        else:
            rows[row["news"]] = {"isin":isin, "row":row}
    for name,leads in getattr(watch, "reviewed", {}).items():
        if name in rows:
            rows[name] = dict(rows[name], reviewed=leads)
    return [rows[k] for k in sorted(rows)]


def archive_index(client):
    folder = client.root_folder_id
    for part in ("filing_evidence","bse_v1"):
        matches = [v for v in client.list_folders(folder) if v["name"] == part]
        if not matches:
            return {}
        [entry] = matches
        folder = entry["id"]
    result = defaultdict(list)
    for v in client.list_files(folder):
        result[v["name"]].append(v)
    return dict(result)


def carried(client, index, cutoff, questions, bindings):
    """Only read the last private plan visible at cutoff. No new browser requests."""
    from titan.ingest.filing_archive import attachment, description, VERSION
    plans = [k for k in index if re.fullmatch(r"plan-[0-9]{20}\.json", k)
             and any(instant(f["modifiedTime"]) <= cutoff for f in index[k])]
    if not plans:
        return [], set()
    name = max(plans)
    [item] = index[name]
    check(int(item.get("size",0)) <= MAX_PLAN)
    raw = client.download_bytes(item["id"])
    check(len(raw) <= MAX_PLAN and description(raw,name)==item.get("description"))
    data = json.loads(raw, object_pairs_hook=_object)
    saved = instant(data["as_of"])
    check(data["schema"]==VERSION and saved <= instant(item["modifiedTime"]) <= cutoff)
    selected = {q["isin"] for q in questions}
    rows, conflicts = [], set()
    for ref in data.get("case_sources", []):
        isin = ref["isin"]
        if isin not in selected:
            continue
        x = ref["row"]
        code = x["code"]
        if (ref.get("conflict") or not re.fullmatch(r"\d{6}",code)
            or (code in bindings and bindings[code] != isin)
            or not x["news"] or not x["attachment"] or attachment(x["url"]) != x["attachment"]
            or not re.fullmatch(r"[a-f0-9]{64}",x["page_hash"])
            or not instant(x["public"]) <= instant(x["collected"]) <= saved):
            conflicts.add(isin)
            continue
        rows.append(dict(x, isin=isin, public=instant(x["public"]), reviewed=ref.get("reviewed", [])))
    return rows, conflicts


def discovery_floor(q, start, sources):
    """Expand discovery to the underlying event. No change to evidence admission or cutoff."""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    source = q["source"].casefold()
    if q.get("kind") == "Ownership":
        parts = source.split("|")
        dates = {p.split("/")[0] for p in parts}
        if len(dates) == 1 and all(re.fullmatch(r"\d{4}-\d\d-\d\d/(?:bulk|block)_deals/[1-9]\d*", p)
                                   for p in parts):
            try:
                return min(start, datetime.fromisoformat(next(iter(dates))).replace(tzinfo=ZoneInfo("Asia/Kolkata")))
            except ValueError:
                return start
    anchors = {v["public"] for v in sources if v["news"].casefold() == source and v["isin"] == q["isin"]}
    if len(anchors) == 1:
        return min(start, next(iter(anchors)))
    return start


def collect(client, ledger, rows, cutoff, bindings, inspect):
    """Receive prior receipts even when a notice is absent from today's export."""
    from titan.ingest.filing_archive import request_key, read_isolated_sources
    primary = ledger["primary"]
    start = instant(ledger["recorded_at"])
    questions = [q for q in ledger["questions"] if q["id"] not in primary["resolved"]]
    if not questions:
        return [], set()
    index = archive_index(client)
    prior, conflicts = carried(client, index, cutoff, questions, bindings)
    watched = {q["isin"] for q in questions}
    sources = [x for x in prior + rows if x["isin"] in watched and x["public"] <= cutoff]
    floors = {q["id"]: discovery_floor(q, start, sources) for q in questions}
    def within(x):
        return x["public"] <= cutoff and any(q["isin"] == x["isin"]
            and (floors[q["id"]] < x["public"] or
                 (floors[q["id"]] < start and floors[q["id"]] == x["public"])) for q in questions)
    rows = [x for x in rows if within(x)]
    prior = [x for x in prior if within(x)]
    by_news = {}
    counts = Counter(x["news"].casefold() for x in rows)
    for x in prior + rows:
        name = x["news"].casefold()
        old = by_news.get(name)
        if counts[name] > 1 or (old and any(x[k] != old[k] for k in
                ("isin","public","subject","code","attachment","news"))):
            conflicts.add(x["isin"])
            if old:
                conflicts.add(old["isin"])
        if name:
            by_news[name] = dict(x, reviewed=old["reviewed"]) if old and "reviewed" in old else x
    bad = {q["id"] for q in questions if q["isin"] in conflicts}
    candidates = [(q,x) for q in questions for name,x in by_news.items()
                  if q["id"] not in bad and q["isin"] == x["isin"]
                  and q["source"].casefold() != name and x["attachment"]
                  and (floors[q["id"]] < x["public"] or
                       (floors[q["id"]] < start and floors[q["id"]] == x["public"]))]
    primary["issuer_candidates"] = sum(q["kind"]=="Issuer" for q,x in candidates)
    leads, accepted, missing = [], [], []
    # A single notice can block several questions. Retain every link separately.
    diagnostics = primary["archive_issues"] = []
    fallback = None
    for q,x in candidates:
        token = request_key(x)
        copies = index.get(token+".zip",[]) + index.get(token+".source.zip",[])
        if not copies:
            if fallback is None:
                fallback = read_isolated_sources(client)
            if token in fallback:
                copies = [fallback[token]]
        if len(copies)!=1 or instant(copies[0]["modifiedTime"])>cutoff:
            reason = ("MISSING" if not copies else
                      "AMBIGUOUS" if len(copies) != 1 else "AFTER_CUTOFF")
            diagnostics.append(dict(id=q["id"], news=x["news"], key=token,
                                    reason=reason, copies=len(copies)))
            missing.append(x["news"])
            bad.add(q["id"])
            continue
        item = copies[0]
        tag = (item.get("description") or "").split(":")
        checked = [a for a in x.get("reviewed", []) if a.get("reusable") is True
                   and a.get("question_hash")==digest(q) and a.get("news")==x["news"]
                   and a.get("isin")==x["isin"] and a.get("archive_tag")==item.get("description")]
        if (len(checked)==1 and item.get("version")=="1" and len(tag)==4
                and tag[1]==item["name"] and item.get("md5Checksum")==tag[3]
                and re.fullmatch(r"[a-f0-9]{32}",tag[3])):
            leads.append(checked[0])
            continue
        try:
            answer = inspect(client, copies[0], x, q, cutoff, leads=leads)
            if x["public"] <= start:
                # Earlier bodies are discovery evidence only. Do not reuse them as a new answer.
                if answer:
                    leads.append(dict(id=q["id"], news=x["news"], isin=x["isin"],
                                      admitted=False, pre_registration=True))
                elif leads:
                    leads[-1].update(pre_registration=True, admitted=False, question_hash=digest(q),
                                     archive_tag=item["description"], reusable=True)
            elif answer:
                accepted.append(answer)
            else:
                leads[-1].update(question_hash=digest(q), archive_tag=item["description"], reusable=True)
        except (OSError, KeyError, ValueError, TypeError, IndexError, AttributeError) as exc:
            diagnostics.append(dict(id=q["id"], news=x["news"], key=token,
                                    reason="INSPECTION_FAILED", error_type=type(exc).__name__))
            bad.add(q["id"])
    primary["missing_or_ambiguous_archives"] = sorted(set(missing))
    primary["case_intake"] = dict(retained=len(prior), candidates=len(candidates), receipts=leads,
                                  new_access=False, forecast_credit=False)
    return accepted, bad


def qualify(q, row, evidence, pages):
    """Record a traceable lead, never infer a final outcome from keyword or volume."""
    rules = {
        "Ownership": r"shareholding|beneficial|acquir|dispos|promoter|sast|29\s*\(",
        "Settlement": r"depository|settle|debit|short\s*delivery|close[- ]?out|clearing",
        "Issuer": r"question.and.answer|transcript|guidance|clarif|trading window|agenda|board meeting"
    }
    matches = [i+1 for i,p in enumerate(pages) if re.search(rules[q["kind"]],p,re.I)]
    return dict(id=q["id"],kind=q["kind"],isin=q["isin"],news=row["news"],
                source_sha256=evidence["sha256"],pages=matches,available=evidence["saved_for_review_at"],
                source_locator=evidence["row"]["url"],admitted=False)
