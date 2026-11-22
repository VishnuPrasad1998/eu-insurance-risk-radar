from datetime import date

import pytest

from riskradar.landing import parse_landing_path


def test_parses_volume_path():
    p = "dbfs:/Volumes/risk_radar/landing/raw/eiopa_fsr/ingest_date=2026-11-21/EIOPA_FSR_June_2026_data.xlsb"
    assert parse_landing_path(p) == ("eiopa_fsr", date(2026, 11, 21), "EIOPA_FSR_June_2026_data.xlsb")


def test_rejects_path_outside_layout():
    with pytest.raises(ValueError):
        parse_landing_path("/Volumes/risk_radar/landing/eiopa_fsr/x.xlsb")      # no raw/ and no ingest_date=