"""Live NSE web origin and exact legacy receipt compatibility. Archive hosts are separate."""
from urllib.parse import urlsplit

WEB_HOST = "www.nseindia.in"
WEB_ORIGIN = "https://" + WEB_HOST
RECEIPT_HOSTS = frozenset((WEB_HOST, "www.nseindia.com"))
CA_PATH = "/api/corporates-corporateActions"


def corporate_action_source(url: str) -> bool:
    """Accept the original dated API on either official host, never a redirect target by suffix."""
    if not isinstance(url, str) or any(c.isspace() for c in url):
        return False
    try:
        source = urlsplit(url)
    except (ValueError, TypeError):
        return False
    return (source.scheme == "https" and source.netloc in RECEIPT_HOSTS
            and source.path == CA_PATH and bool(source.query) and not source.fragment)
