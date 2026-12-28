"""Refuse unreliable text even when the PDF reader only logs a font warning."""
import logging
from threading import get_ident


class _FontWarning(logging.Handler):
    def __init__(self):
        super().__init__(logging.WARNING)
        self.owner = get_ident()
        self.seen = False

    def emit(self, record):
        if record.thread == self.owner:
            self.seen = True


def page_text(page, document, number):
    """Never use a partially decoded page to answer or dismiss a filing."""
    child = logging.getLogger("pypdf._cmap")
    flag = _FontWarning()
    child.addHandler(flag)
    try:
        text = page.extract_text() or ""
    finally:
        child.removeHandler(flag)
        flag.close()
    if flag.seen:
        logging.getLogger(__name__).warning(
            "TITAN_PDF_TEXT_HELD sha256=%s page=%d reason=font_encoding", document, number)
        raise ValueError("Unverified PDF character mapping")
    return text

