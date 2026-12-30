"""Recognise explicit NSE refusals without treating absent files as HTTP denials."""
import re


NSE_STEPS = frozenset({"nse_market_data", "nse_reports", "nse_deals", "reference_data"})
DENIAL_CODES = (401, 403, 429)
DENIAL = re.compile(
    r"\b(?:NseAccessDenied|NSE access denied|NSE access restriction|site access restriction"
    r"|HTTP(?: status)?[: ]+(?:401|403|429)|(?:401|403|429) Client Error)\b", re.I,
)


def denied(receipt):
    """Inspect connector evidence, never arbitrary filing text or filenames."""
    if not isinstance(receipt, dict):
        return False
    if receipt.get("nse_denied") is True:
        return True
    page = receipt.get("reports_page") or {}
    obs = receipt.get("observation") or {}
    if (page.get("status") in DENIAL_CODES or "access denied" in str(page.get("title")).lower()
            or receipt.get("http_status") in DENIAL_CODES or obs.get("page_http_status") in DENIAL_CODES
            or any(n in DENIAL_CODES for n in obs.get("file_http_statuses", ()))):
        return True
    if any(DENIAL.search(str(receipt.get(k, ""))) for k in ("error", "reason", "navigation_error")):
        return True
    return (any(denied(item) for item in (receipt.get("datasets") or ()))
            or any(denied(item) for k in ("files", "fetches")
                   for item in (receipt.get(k) or {}).values()))


def blocked(step, cause, day):
    return dict(status="BLOCKED_PRIOR_NSE_DENIAL", blocked_by=cause, network_attempted=False,
                report_date=day, retry_policy="NONE",
                **({"fetches": {}} if step == "reference_data" else {"datasets": []}))
