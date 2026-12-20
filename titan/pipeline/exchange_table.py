"""Validate a saved BSE table without promoting it to a dated official CSV receipt."""
from collections import Counter
from datetime import datetime
import re


def displayed(pages, heading, page_size):
    """Return lossless records only if paging, layout and the final control reconcile."""
    rows = []
    if not pages or page_size < 1:
        raise ValueError("Empty page sequence")
    for n, page in enumerate(pages, 1):
        if (page["current"] != [str(n)] or page["next"] != [n < len(pages)]
                or len(page["next"]) != 1 or type(page["next"][0]) is not bool
                or not page["rows"] or page["rows"][0] != list(heading)):
            raise ValueError(f"Unverified page {n}")
        cells = page["rows"][1:]
        if heading[2] == "Ex Date" and cells[-2:] == [
                ["BC-Book Closure\nND-No Delivery"], ["Note: Kindly download the csv file to view all records."]]:
            cells = cells[:-2]
        if not 1 <= len(cells) <= page_size or n < len(pages) and len(cells) != page_size:
            raise ValueError(f"Unexpected rows on page {n}")
        for data in cells:
            if (len(data) != len(heading) or not all(isinstance(v, str) for v in data)
                    or not re.fullmatch(r"[0-9]{6}", data[0])):
                raise ValueError("Unverified exchange row")
            if heading[2] == "Ex Date":
                datetime.strptime(data[2], "%d %b %Y")
                if not data[3].strip():
                    raise ValueError("Missing action")
            rows.append(tuple(data))
    if "ISIN No" in heading and len({r[0] for r in rows}) != len(rows):
        raise ValueError("Repeated security code")
    return rows


def compare_table(current, previous):
    """Preserve multiplicities including multiple actions on one scrip and date."""
    def records(table):
        return Counter(tuple(" ".join(v.split()) for v in row) for row in table)
    left, right = records(current), records(previous)
    return dict(matched=sum((left & right).values()), current_only=list((left-right).elements()),
                prior_only=list((right-left).elements()))
