"""A DQD run at one hospital: the checks and custom rules on one cohort, left
in the session as one row per check, with the cohort snapshot."""

from datetime import UTC, datetime

from pc_dqd.extract import build_run
from pc_dqd.federated import read_latest_run

# What the @data_extraction decorator passes as connection_details.
CONNECTION_DETAILS = {
    "uri": "jdbc:postgresql://db:5432/omop",
    "type": "omop",
    "DBMS": "postgresql",
    "USER": "omop_admin",
    "PASSWORD": "change-me",
    "CDM_DATABASE": "omop_cdm",
    "CDM_SCHEMA": "cdm",
    "RESULTS_SCHEMA": "results",
}
STARTED = datetime(2026, 3, 1, 10, 0, tzinfo=UTC)


class FakeDqd:
    """Stands in for the R side: DataQualityDashboard and the cohort table."""

    def __init__(self, subjects: int = 40, checks: list[dict] | None = None):
        self.subjects = subjects
        self.checks = checks if checks is not None else [
            {"check_name": "pc_vitals_hr_01", "check_status": "failed",
             "num_violated_rows": 12, "num_denominator_rows": None,
             "pct_violated_rows": None},
            {"check_name": "isRequired", "check_status": "passed",
             "num_violated_rows": 0, "num_denominator_rows": 120,
             "pct_violated_rows": 0.0},
        ]
        self.calls: list[tuple] = []

    def count_subjects(self, connection_details: dict, cohort_id: int) -> int:
        self.calls.append(("count_subjects", cohort_id))
        return self.subjects

    def run_checks(self, connection_details: dict, cohort_id: int) -> list[dict]:
        self.calls.append(("run_checks", cohort_id))
        return self.checks


def records(run) -> list[dict]:
    """The rows, with pandas' NaN for a missing number read back as None."""
    return run.astype(object).where(run.notna(), None).to_dict("records")


def test_leaves_one_row_per_check_with_the_cohort_snapshot():
    dqd = FakeDqd()

    run = build_run(CONNECTION_DETAILS, cohort_id=55, cohort_name="Liver tx", dqd=dqd,
                    now=lambda: STARTED)

    assert ("run_checks", 55) in dqd.calls
    assert records(run) == [
        {"cohort_id": 55, "cohort_name": "Liver tx", "cohort_subjects": 40,
         "run_started_at": "2026-03-01T10:00:00+00:00", "status": "success",
         "message": None, "error_kind": None, **check}
        for check in dqd.checks
    ]


def test_does_not_run_the_checks_on_an_empty_or_missing_cohort():
    dqd = FakeDqd(subjects=0)

    run = build_run(CONNECTION_DETAILS, cohort_id=55, cohort_name="Liver tx", dqd=dqd,
                    now=lambda: STARTED)

    assert ("run_checks", 55) not in dqd.calls
    [row] = records(run)
    assert row["status"] == "error"
    assert row["error_kind"] == "missing_cohort"
    assert row["cohort_subjects"] == 0
    assert row["check_name"] is None
    assert "55" in row["message"]


class BrokenDqd(FakeDqd):
    def run_checks(self, connection_details, cohort_id):
        raise RuntimeError("Error executing SQL: relation cdm.cdm_source does not exist")


def test_a_failure_in_r_is_left_in_the_session_instead_of_crashing():
    run = build_run(CONNECTION_DETAILS, cohort_id=55, cohort_name="Liver tx",
                    dqd=BrokenDqd(), now=lambda: STARTED)

    [row] = records(run)
    assert row["status"] == "error"
    assert row["error_kind"] == "technical"
    assert "cdm_source does not exist" in row["message"]
    assert row["cohort_subjects"] == 40


def test_a_review_reads_what_the_run_leaves_in_the_session(tmp_path):
    # vantage6 writes the extraction output to <session folder>/<dataframe>.parquet
    build_run(CONNECTION_DETAILS, cohort_id=55, cohort_name="Liver tx", dqd=FakeDqd(),
              now=lambda: STARTED).to_parquet(tmp_path / "dqd_c55_20260301.parquet")

    result = read_latest_run(tmp_path, cohort_id=55, minimum=5)

    assert result["dqd_run"] == "dqd_c55_20260301"
    assert [(c["check_name"], c["num_violated_rows"]) for c in result["checks"]] == [
        ("pc_vitals_hr_01", 12), ("isRequired", 0)]
