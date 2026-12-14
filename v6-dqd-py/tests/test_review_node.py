"""Reading a review at one hospital: the latest DQD run of a cohort, from the
session folder (ADR 0004), with small counts withheld (ADR 0003)."""

from pathlib import Path

import pandas as pd
import pytest

from pc_dqd.federated import read_latest_run, review_node


@pytest.fixture(autouse=True)
def _node_environment(monkeypatch):
    """vantage6 always passes the hospital's organization id."""
    monkeypatch.setenv("ORGANIZATION_ID", "3")


def check(name: str, status: str, violated: int, denominator: int | None = None) -> dict:
    return {
        "check_name": name,
        "check_status": status,
        "num_violated_rows": violated,
        "num_denominator_rows": denominator,
        "pct_violated_rows": None if not denominator else violated / denominator,
    }


def write_run(
    folder: Path,
    name: str,
    cohort_id: int,
    started: str,
    checks: list[dict],
    cohort_subjects: int = 40,
) -> None:
    """A DQD run as run_dqd leaves it in the session: one row per check."""
    rows = [
        {
            "cohort_id": cohort_id,
            "cohort_name": f"cohort {cohort_id}",
            "cohort_subjects": cohort_subjects,
            "run_started_at": started,
            "status": "success",
            **c,
        }
        for c in checks
    ]
    pd.DataFrame(rows).to_parquet(folder / f"{name}.parquet")


def test_reads_the_latest_run_of_the_cohort(tmp_path):
    write_run(tmp_path, "dqd_c55_20260301", 55, "2026-03-01T10:00:00+00:00",
              [check("pc_vitals_hr_01", "failed", 12)])
    write_run(tmp_path, "dqd_c55_20260305", 55, "2026-03-05T10:00:00+00:00",
              [check("pc_vitals_hr_01", "passed", 0)])
    write_run(tmp_path, "dqd_c56_20260310", 56, "2026-03-10T10:00:00+00:00",
              [check("pc_vitals_hr_01", "failed", 30)])

    result = read_latest_run(tmp_path, cohort_id=55, minimum=5)

    assert result["status"] == "success"
    assert result["dqd_run"] == "dqd_c55_20260305"
    assert result["run_started_at"] == "2026-03-05T10:00:00+00:00"
    assert [(c["check_name"], c["check_status"], c["num_violated_rows"])
            for c in result["checks"]] == [("pc_vitals_hr_01", "passed", 0)]


def test_ignores_files_that_are_not_dqd_runs(tmp_path):
    # vantage6's own session state file, and a dataframe another algorithm left
    pd.DataFrame([{"action": "create", "message": "", "dataframe": ""}]).to_parquet(
        tmp_path / "session_state.parquet")
    pd.DataFrame([{"status": "success", "count": 38}]).to_parquet(tmp_path / "cohort.parquet")
    write_run(tmp_path, "dqd_c55_20260301", 55, "2026-03-01T10:00:00+00:00",
              [check("pc_vitals_hr_01", "passed", 0)])

    result = read_latest_run(tmp_path, cohort_id=55, minimum=5)

    assert result["dqd_run"] == "dqd_c55_20260301"


def test_withholds_counts_below_the_minimum(tmp_path):
    write_run(tmp_path, "dqd_c55_20260301", 55, "2026-03-01T10:00:00+00:00", [
        check("pc_tx_date_01_not_future", "failed", 3, denominator=40),
        check("pc_vitals_hr_01", "failed", 5, denominator=40),
        check("pc_rh_factor_01", "passed", 0, denominator=2),
    ], cohort_subjects=4)

    result = read_latest_run(tmp_path, cohort_id=55, minimum=5)

    small, at_minimum, small_denominator = result["checks"]
    assert small["check_status"] == "failed"
    assert small["num_violated_rows"] is None
    assert small["num_denominator_rows"] == 40
    assert small["pct_violated_rows"] is None
    assert small["below_minimum"] is True
    assert at_minimum["num_violated_rows"] == 5
    assert at_minimum["pct_violated_rows"] == 5 / 40
    assert at_minimum["below_minimum"] is False
    assert small_denominator["num_violated_rows"] == 0
    assert small_denominator["num_denominator_rows"] is None
    assert small_denominator["pct_violated_rows"] is None
    assert result["cohort_subjects"] is None
    assert result["minimum_count"] == 5


def test_counts_are_whole_numbers(tmp_path):
    """R hands the DQD counts over as doubles; the review shows 12 records, not 12.0."""
    write_run(tmp_path, "dqd_c55_20260301", 55, "2026-03-01T10:00:00+00:00",
              [check("pc_vitals_hr_01", "failed", 12.0, denominator=40.0)], cohort_subjects=40)

    (checked,) = read_latest_run(tmp_path, cohort_id=55, minimum=5)["checks"]

    assert repr(checked["num_violated_rows"]) == "12"
    assert repr(checked["num_denominator_rows"]) == "40"


def test_reports_when_the_hospital_has_no_run_of_the_cohort(tmp_path):
    write_run(tmp_path, "dqd_c56_20260301", 56, "2026-03-01T10:00:00+00:00",
              [check("pc_vitals_hr_01", "passed", 0)])

    result = read_latest_run(tmp_path, cohort_id=55, minimum=5)

    assert result["status"] == "error"
    assert result["error_kind"] == "no_run"
    assert "55" in result["message"]


def test_the_hospital_sets_its_minimum_and_the_session_folder(tmp_path, monkeypatch):
    write_run(tmp_path, "dqd_c55_20260301", 55, "2026-03-01T10:00:00+00:00",
              [check("pc_vitals_hr_01", "failed", 7, denominator=40)])
    monkeypatch.setenv("SESSION_FOLDER", str(tmp_path))
    monkeypatch.setenv("DQD_MINIMUM_COUNT", "10")

    result = review_node.__wrapped__(cohort_id=55)

    assert result["minimum_count"] == 10
    assert result["checks"][0]["num_violated_rows"] is None


@pytest.mark.parametrize("setting", ["0", "five", "-3"])
def test_shares_nothing_when_the_minimum_is_misconfigured(tmp_path, monkeypatch, setting):
    write_run(tmp_path, "dqd_c55_20260301", 55, "2026-03-01T10:00:00+00:00",
              [check("pc_vitals_hr_01", "failed", 7, denominator=40)])
    monkeypatch.setenv("SESSION_FOLDER", str(tmp_path))
    monkeypatch.setenv("DQD_MINIMUM_COUNT", setting)

    result = review_node.__wrapped__(cohort_id=55)

    assert result["status"] == "error"
    assert result["error_kind"] == "node_configuration"
    assert "checks" not in result


@pytest.mark.parametrize("minimum", ["5", "0"])
def test_every_answer_names_the_hospital(tmp_path, monkeypatch, minimum):
    # The central step cannot tell which hospital sent a result otherwise.
    write_run(tmp_path, "dqd_c55_20260301", 55, "2026-03-01T10:00:00+00:00",
              [check("pc_vitals_hr_01", "passed", 0)])
    monkeypatch.setenv("SESSION_FOLDER", str(tmp_path))
    monkeypatch.setenv("DQD_MINIMUM_COUNT", minimum)
    monkeypatch.setenv("ORGANIZATION_ID", "7")

    result = review_node.__wrapped__(cohort_id=55)

    assert result["organization_id"] == 7


def write_failed_run(folder: Path, name: str, cohort_id: int, started: str) -> None:
    """A run that failed at the hospital: one row with no check."""
    pd.DataFrame([{
        "cohort_id": cohort_id, "cohort_name": f"cohort {cohort_id}", "cohort_subjects": 40,
        "run_started_at": started, "status": "error", "error_kind": "technical",
        "message": "RuntimeError: relation cdm.cdm_source does not exist",
        **dict.fromkeys(["check_name", "check_status", "num_violated_rows",
                         "num_denominator_rows", "pct_violated_rows"]),
    }]).to_parquet(folder / f"{name}.parquet")


def test_skips_a_later_run_that_failed(tmp_path):
    write_run(tmp_path, "dqd_c55_20260301", 55, "2026-03-01T10:00:00+00:00",
              [check("pc_vitals_hr_01", "passed", 0)])
    write_failed_run(tmp_path, "dqd_c55_20260305", 55, "2026-03-05T10:00:00+00:00")

    result = read_latest_run(tmp_path, cohort_id=55, minimum=5)

    assert result["dqd_run"] == "dqd_c55_20260301"


def test_reports_when_every_run_of_the_cohort_failed(tmp_path):
    write_failed_run(tmp_path, "dqd_c55_20260305", 55, "2026-03-05T10:00:00+00:00")

    result = read_latest_run(tmp_path, cohort_id=55, minimum=5)

    assert result["status"] == "error"
    assert result["error_kind"] == "run_failed"
    assert "cdm_source does not exist" in result["message"]
