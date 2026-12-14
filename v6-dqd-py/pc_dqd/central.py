"""Central step of a review: the latest DQD run of a cohort at each hospital,
side by side.

The review_node subtasks declare no dataframe: each hospital reads its own
DQD runs from the session folder (ADR 0004).
"""

from __future__ import annotations

import time
from typing import Any

from vantage6.algorithm.client import AlgorithmClient
from vantage6.algorithm.decorator.action import central
from vantage6.algorithm.decorator.algorithm_client import algorithm_client
from vantage6.algorithm.tools.util import error
from vantage6.common.enum import RunStatus


def _wait_for_every_run(client: AlgorithmClient, task_id: int, poll_interval: float) -> None:
    # HQ marks a task finished as soon as one of its runs fails, while the
    # other hospitals may still be running; their answers would be missed.
    while True:
        runs = client.run.from_task(task_id)
        if runs and all(RunStatus.has_finished(run["status"]) for run in runs):
            return
        time.sleep(poll_interval)


def _cell(check: dict[str, Any], minimum: int) -> str:
    """One hospital's outcome of one check, as the clinician reads it."""
    status = check["check_status"]
    if status != "failed":
        return status
    if check["below_minimum"]:
        return f"failed: fewer than {minimum} records"
    if check["num_violated_rows"] is None:  # e.g. cdmTable: the table is missing, nothing to count
        return "failed"
    return f"failed: {check['num_violated_rows']} records"


def run_review(
    client: AlgorithmClient, cohort_id: int, poll_interval: float = 1.0
) -> dict[str, Any]:
    organizations = client.organization.list()
    names = {org["id"]: org["name"] for org in organizations}
    task = client.task.create(
        method="review_node",
        arguments={"cohort_id": cohort_id},
        organizations=list(names),
        name=f"DQD review of cohort {cohort_id}",
        description="Read the latest DQD run of the cohort at each hospital",
    )
    _wait_for_every_run(client, task["id"], poll_interval)
    answers = {a["organization_id"]: a for a in client.result.from_task(task_id=task["id"])}

    comparison: dict[str, dict[str, str]] = {}
    hospitals, errors = [], []
    for org_id, hospital in sorted(names.items()):
        answer = answers.get(org_id) or {
            "status": "error", "error_kind": "no_answer",
            "message": "The hospital sent no answer; see its run in the task",
        }
        if answer["status"] != "success":
            error(f"{hospital} (organization {org_id}): {answer['message']}")
            errors.append({"hospital": hospital, "organization_id": org_id,
                           "error_kind": answer["error_kind"], "message": answer["message"]})
            continue
        hospitals.append({
            "hospital": hospital,
            "organization_id": org_id,
            "dqd_run": answer["dqd_run"],
            "run_started_at": answer["run_started_at"],
            "cohort_subjects": answer["cohort_subjects"],
        })
        for check in answer["checks"]:
            row = comparison.setdefault(check["check_name"], {"check": check["check_name"]})
            row[hospital] = _cell(check, answer["minimum_count"])

    # Every hospital gets a column, in the same order, also one that could not answer.
    # A hospital that answered but lacks a check ran an older rule set: "not run".
    missing = {e["hospital"]: "no run" if e["error_kind"] == "no_run" else "not available"
               for e in errors}
    columns = [names[org_id] for org_id in sorted(names)]
    return {
        "comparison": [
            {"check": row["check"], **{h: row.get(h, missing.get(h, "not run")) for h in columns}}
            for row in comparison.values()
        ],
        "hospitals": hospitals,
        "errors": errors,
        "status": [_summary(len(names), len(hospitals), errors)],
    }


def _names(hospitals: list[str]) -> str:
    return hospitals[0] if len(hospitals) == 1 else ", ".join(hospitals[:-1]) + " and " + hospitals[-1]


def _summary(asked: int, answered: int, errors: list[dict[str, Any]]) -> dict[str, str]:
    """The outcome of the review in one plain-language message for the user."""
    sentences = [f"Results from {answered} of {asked} hospitals."]
    no_run = [e["hospital"] for e in errors if e["error_kind"] == "no_run"]
    failed = [e["hospital"] for e in errors if e["error_kind"] != "no_run"]
    if no_run:
        verb = "has" if len(no_run) == 1 else "have"
        sentences.append(f"{_names(no_run)} {verb} not run the data quality checks "
                         "on this cohort yet.")
    if failed:
        sentences.append(f"{_names(failed)} could not take part; the technical team "
                         "can see why in the log.")
    outcome = "completed" if not errors else "partial" if answered else "failed"
    return {"outcome": outcome, "message": " ".join(sentences)}


@central
@algorithm_client
def review(client: AlgorithmClient, cohort_id: int) -> dict[str, Any]:
    """The latest DQD run of ``cohort_id`` at each hospital, side by side."""
    return run_review(client, cohort_id)
