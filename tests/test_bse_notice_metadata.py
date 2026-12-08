import pytest

from titan.pipeline.bse_triage import classify_bse_notice


@pytest.mark.parametrize(
    ("notice", "routine", "priority"),
    [
        ({"HEADLINE": "Intimation of Closure of Trading Window"}, True, False),
        ({"HEADLINE": "Trading window will remain closed until 48 hours after declaration of quarterly financial results"}, True, False),
        ({"HEADLINE": "Closure of Trading Window", "MORE": "The closure is for a qualified institutions placement."}, False, True),
        ({"HEADLINE": "Closure of Trading Window", "SUBCATNAME": "Financial Results"}, False, True),
        ({"HEADLINE": "Closure of Trading Window", "CATEGORYNAME": "Result"}, False, True),
        ({"HEADLINE": "Closure of Trading Window", "NEWSSUB": "Example Ltd - 500001 - Outcome of Board Meeting"}, False, True),
        ({"HEADLINE": "Newspaper advertisement regarding loss of share certificate", "SUBCATNAME": "Newspaper Publication"}, True, False),
        ({"HEADLINE": "Newspaper advertisement regarding loss of share certificate", "MORE": "A tax demand was also received."}, False, True),
        ({"HEADLINE": "Schedule of Institutional Investors / Analyst Meetings with respect to fund raising"}, False, True),
        ({"HEADLINE": "Newspaper Publication", "ATTACHMENTNAME": "results.pdf"}, False, False),
        ({"HEADLINE": "Details attached", "CRITICALNEWS": 1}, False, True),
        ({"SUBCATNAME": "Closure of Trading Window"}, False, False),
    ],
)
def test_classify_bse_notice(notice, routine, priority):
    reason, question, why, is_priority = classify_bse_notice(notice)
    assert bool(reason) is routine
    assert bool(question) is not routine
    assert bool(why) is not routine
    assert is_priority is priority
