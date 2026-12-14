"""Which CDM version the DQD checks a hospital's database as."""

import pytest

from pc_dqd.dqd import cdm_version


@pytest.mark.parametrize("recorded, expected", [
    ("v5.4", "5.4"),
    ("5.4.1", "5.4"),
    ("CDM v5.3.1", "5.3"),
])
def test_reads_the_version_the_database_records_in_cdm_source(recorded, expected):
    assert cdm_version(configured=None, recorded=recorded) == expected


def test_the_hospital_setting_wins():
    assert cdm_version(configured="5.3", recorded="v5.4") == "5.3"


@pytest.mark.parametrize("recorded", [None, "", "unknown"])
def test_falls_back_to_the_dqd_default(recorded):
    assert cdm_version(configured=None, recorded=recorded) == "5.3"
