"""The central step of a review: the latest DQD run of a cohort at each
hospital, side by side."""

from types import SimpleNamespace

from pc_dqd.central import run_review

ORGANIZATIONS = [{"id": 1, "name": "Hospital A"}, {"id": 2, "name": "Hospital B"}]


class FakeClient:
    """The parts of vantage6's AlgorithmClient a review uses, answering with
    what each hospital's review_node returned."""

    def __init__(self, answers: list[dict], organizations=ORGANIZATIONS):
        self.created: list[dict] = []
        self.organization = SimpleNamespace(list=lambda: organizations)
        self.task = SimpleNamespace(create=self._create)
        self.run = SimpleNamespace(
            from_task=lambda task_id: [{"status": "completed"} for _ in answers])
        self.result = SimpleNamespace(from_task=lambda task_id: answers)

    def _create(self, **task):
        self.created.append(task)
        return {"id": 99}


def answer(org: int, run: str, checks: list[dict]) -> dict:
    return {
        "status": "success", "organization_id": org, "dqd_run": run,
        "run_started_at": "2026-03-01T10:00:00+00:00", "cohort_subjects": 40,
        "minimum_count": 5, "checks": checks,
    }


def check(name: str, status: str, violated, below: bool = False) -> dict:
    return {"check_name": name, "check_status": status, "num_violated_rows": violated,
            "num_denominator_rows": None, "pct_violated_rows": None, "below_minimum": below}


def test_lays_the_hospitals_side_by_side():
    client = FakeClient([
        answer(1, "dqd_c55_20260301", [check("pc_vitals_hr_01", "failed", 12),
                                       check("pc_rh_factor_01", "passed", 0)]),
        answer(2, "dqd_c55_20260305", [check("pc_vitals_hr_01", "failed", None, below=True),
                                       check("pc_rh_factor_01", "passed", 0)]),
    ])

    result = run_review(client, cohort_id=55)

    assert client.created[0]["method"] == "review_node"
    assert client.created[0]["arguments"] == {"cohort_id": 55}
    assert result["comparison"] == [
        {"check": "pc_vitals_hr_01", "Hospital A": "failed: 12 records",
         "Hospital B": "failed: fewer than 5 records"},
        {"check": "pc_rh_factor_01", "Hospital A": "passed", "Hospital B": "passed"},
    ]
    assert result["hospitals"] == [
        {"hospital": "Hospital A", "organization_id": 1, "dqd_run": "dqd_c55_20260301",
         "run_started_at": "2026-03-01T10:00:00+00:00", "cohort_subjects": 40},
        {"hospital": "Hospital B", "organization_id": 2, "dqd_run": "dqd_c55_20260305",
         "run_started_at": "2026-03-01T10:00:00+00:00", "cohort_subjects": 40},
    ]


def test_shows_hospitals_that_could_not_take_part():
    organizations = ORGANIZATIONS + [{"id": 3, "name": "Hospital C"},
                                     {"id": 4, "name": "Hospital D"}]
    client = FakeClient([
        answer(1, "dqd_c55_20260301", [check("pc_vitals_hr_01", "passed", 0)]),
        {"status": "error", "organization_id": 2, "error_kind": "no_run",
         "message": "This hospital has no DQD run of cohort 55"},
        {"status": "error", "organization_id": 3, "error_kind": "node_configuration",
         "message": "DQD_MINIMUM_COUNT must be a positive integer, not 'five'"},
        # Hospital D crashed and sent nothing.
    ], organizations=organizations)

    result = run_review(client, cohort_id=55)

    assert result["comparison"] == [
        {"check": "pc_vitals_hr_01", "Hospital A": "passed", "Hospital B": "no run",
         "Hospital C": "not available", "Hospital D": "not available"},
    ]
    assert [(e["hospital"], e["error_kind"]) for e in result["errors"]] == [
        ("Hospital B", "no_run"), ("Hospital C", "node_configuration"),
        ("Hospital D", "no_answer"),
    ]
    assert result["status"] == [{
        "outcome": "partial",
        "message": "Results from 1 of 4 hospitals. Hospital B has not run the data "
                   "quality checks on this cohort yet. Hospital C and Hospital D could "
                   "not take part; the technical team can see why in the log.",
    }]


def test_a_failed_check_without_a_count_reads_failed():
    # e.g. cdmTable: a missing table fails with no row count at all.
    client = FakeClient([answer(1, "dqd_c55_20260301", [check("table_cdmtable_cohort", "failed", None)])],
                        organizations=ORGANIZATIONS[:1])

    result = run_review(client, cohort_id=55)

    assert result["comparison"] == [{"check": "table_cdmtable_cohort", "Hospital A": "failed"}]
