import pytest

from titan.features.restrictions import evaluate_access_restrictions
from titan.ingest.nse_access import reconciled_record_to_access_status
from titan.ingest.nse_reports import map_reg1_to_access_status
from titan.schemas.sop_v3_models import AccessLabel


@pytest.mark.parametrize("series", ["SM", "SZ", "ST", "BZ", "BE", "EQ"])
def test_nse_series_legend(series):
    expected = series in {"BE", "BZ", "ST", "SZ"}
    reg = map_reg1_to_access_status({"series": series, "snapshot_status": "Active"})
    joined = reconciled_record_to_access_status({"series": series, "trading_access": "Unknown"})
    direct = evaluate_access_restrictions(exchange="NSE", series=series)
    for result in (reg, joined, direct):
        assert result.tft_gross_delivery is expected
        if expected:
            assert result.label == AccessLabel.CONSTRAINED
    if series == "SM":
        assert reg.label == joined.label == AccessLabel.UNKNOWN


@pytest.mark.parametrize("blocked", [True, False])
def test_sm_specific_rule_and_suspension_preserved(blocked):
    constraints = {"rules": [{"rule": "ESM_STAGE_I", "trade_for_trade": True}],
                   "blockers": ["SUSPENDED"] if blocked else []}
    data = {"series": "SM", "session_constraints": constraints, "gsm_esm_constraints": constraints}
    for convert in (map_reg1_to_access_status, reconciled_record_to_access_status):
        result = convert(data)
        assert result.tft_gross_delivery
        assert result.label == (AccessLabel.UNAVAILABLE if blocked else AccessLabel.CONSTRAINED)


def test_sm_stage_alone_is_not_gross():
    record = {"series": "SM", "gsm_esm_constraints": {"rules": ["GSM_STAGE_1"]}}
    result = reconciled_record_to_access_status(record)
    assert result.label == AccessLabel.CONSTRAINED
    assert not result.tft_gross_delivery


def test_bse_classification_intact():
    assert evaluate_access_restrictions(exchange="BSE", series="MT").tft_gross_delivery
    assert not evaluate_access_restrictions(exchange="BSE", series="SZ").tft_gross_delivery
