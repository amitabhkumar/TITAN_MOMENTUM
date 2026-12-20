"""Check reporting periods and financial definitions independently of price screens."""
from datetime import date, timedelta
from math import isfinite


def _quarter_start(end):
    # Each item covers three calendar months ending on a month-end.
    if (end + timedelta(days=1)).day != 1:
        raise ValueError("Quarter must end on the final calendar day")
    month = (end.month - 3) % 12 + 1
    return date(end.year - int(month > end.month), month, 1)


def common_basis(results):
    """Fail closed when two reports could have different economic denominators."""
    if not isinstance(results, dict) or not 2 <= len(results) <= 4:
        return False
    try:
        scopes = set()
        for isin, row in results.items():
            end = date.fromisoformat(row["quarter_end"])
            if (not isin or row["isin"] != isin or row["currency_unit"] != "INR crore"
                    or row["basis"] not in ("Consolidated", "Standalone")
                    or date.fromisoformat(row["quarter_start"]) != _quarter_start(end)
                    or row["income_measure"] not in ("operating_revenue", "interest_earned",
                                                       "net_sales", "total_income")
                    or row["profit_measure"] not in ("period_total", "attributable_to_owners")
                    or any(type(row[key]) not in (int, float) or not isfinite(row[key]) for key in ("sales","net"))):
                return False
            scopes.add(tuple(row[k] for k in ("quarter_start","quarter_end","basis",
                                                "income_measure","profit_measure")))
        return len(scopes) == 1
    except (KeyError, ValueError, TypeError, OverflowError):
        return False


def change(current, prior):
    """Show the amount, never a misleading percentage when the base is zero or negative."""
    if any(type(x) not in (float, int) or not isfinite(x) for x in (current, prior)):
        return dict(delta=None, pct=None, reason="Incomplete")
    delta = current-prior
    if prior <= 0:
        return dict(delta=delta, pct=None, reason="Nonpositive base")
    return dict(delta=delta, pct=100*delta/prior, reason=None)
