"""Point-in-time holiday context. No new momentum signals or decision credit."""
from datetime import date, timedelta
from types import SimpleNamespace

from titan.common.calendar_gate import previous_trading_day
from titan.pipeline.momentum import _listing_evidence
from titan.pipeline.momentum_history import read_momentum_history
from titan.pipeline.price_basis import bind
from titan.pipeline.scan_validation import screen, identity, linked
from titan.storage.eod_history import session_window


def bind_closed(staged, cutoff):
    """Use the last two normal sessions only. An empty mapping disables raw fallbacks."""
    staged.price_basis = {}
    staged.momentum_holds = set()
    staged.momentum_by_listing.clear()
    note = staged.closed_comparison = {"status": "Withheld", "eligible": 0}
    try:
        latest = previous_trading_day(staged.session_date)
        older = previous_trading_day(latest)
        days = session_window(date.fromisoformat(staged.session_date) - timedelta(days=1), 2)
        if [str(d) for d in days] != [latest, older]:
            raise ValueError("Unconfirmed calendar or intervening special session")
        note.update(signal_session=latest, prior_session=older)
        history = read_momentum_history(staged, cutoff=cutoff, closed_context=True)
        if history.signal_session != latest or history.reference is None:
            raise ValueError("Missing dated prices")
        pairs, validation = screen(history, _listing_evidence)
        checked = []
        book = history.reference
        for _, row in pairs:
            key = identity(row)
            if (not row.adjustment_verified or key not in book.verified or
                    row.signal_session != latest or row.history_end != older or row.prior_sessions != 1):
                continue
            bars = book.window(key)
            if (len(bars) == 2 and [v.day for v in bars] == days and
                    all(v.volume > 0 for v in bars) and linked(bars[1].close, row.previous_close)
                    and linked(bars[0].close, row.close)):
                checked.append(row)
        bind(staged, SimpleNamespace(signal_session=latest, listings=checked))
        staged.momentum_by_listing = {
            (*identity(row), latest): row for row in staged.price_basis.values()
        }
        note.update(eligible=len(staged.price_basis), considered=len(history.listings),
                    held_by_validator=len(validation["held"]), sources=history.sources,
                    issues=history.gaps)
        if staged.price_basis:
            note["status"] = "Checked subset"
        else:
            raise ValueError("No independently verified price pairs")
    except (OSError, LookupError, ValueError, TypeError, ArithmeticError, AttributeError) as exc:
        staged.price_basis = {}
        staged.momentum_by_listing.clear()
        note.update(status="Withheld", eligible=0, reason=str(exc)[:250])
        staged.price_load_errors.append("Closed-day comparison withheld: " + note["reason"])
