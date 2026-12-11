"""Federated step of a review: the latest DQD run of a cohort at this hospital.

The review task declares no dataframe; it reads the DQD runs straight from the
session folder (ADR 0004).
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq
from vantage6.algorithm.decorator.action import federated
from vantage6.algorithm.tools.util import error

MINIMUM_COUNT_ENV = "DQD_MINIMUM_COUNT"
DEFAULT_MINIMUM_COUNT = 5

CHECK_FIELDS = (
    "check_name",
    "check_status",
    "num_violated_rows",
    "num_denominator_rows",
    "pct_violated_rows",
)
RUN_FIELDS = {"cohort_id", "run_started_at", "cohort_subjects", "status", *CHECK_FIELDS}


@federated
def review_node(cohort_id: int) -> dict[str, Any]:
    """The latest DQD run of ``cohort_id`` at this hospital, with counts below
    the hospital's minimum withheld."""
    # Results reach the central step without the organization that sent them.
    hospital = {"organization_id": int(os.environ["ORGANIZATION_ID"])}
    raw = os.environ.get(MINIMUM_COUNT_ENV) or str(DEFAULT_MINIMUM_COUNT)
    # A mistyped setting shares nothing, rather than counts under a minimum the
    # hospital did not choose.
    if not raw.isdigit() or int(raw) < 1:
        message = f"{MINIMUM_COUNT_ENV} must be a positive integer, not {raw!r}"
        error(message)
        return {"status": "error", "error_kind": "node_configuration", "message": message,
                **hospital}
    return {**read_latest_run(Path(os.environ["SESSION_FOLDER"]), cohort_id, int(raw)),
            **hospital}


def read_latest_run(session_folder: Path, cohort_id: int, minimum: int) -> dict[str, Any]:
    """The latest DQD run of ``cohort_id`` in ``session_folder``."""
    runs = []
    for path in Path(session_folder).glob("*.parquet"):
        # The folder also holds vantage6's session state and other dataframes.
        if not RUN_FIELDS.issubset(pq.read_schema(path).names):
            continue
        df = pd.read_parquet(path)
        if (df["cohort_id"] == cohort_id).all():
            runs.append((pd.Timestamp(df["run_started_at"].iloc[0]), path.stem, df))
    if not runs:
        return {
            "status": "error",
            "error_kind": "no_run",
            "message": f"This hospital has no DQD run of cohort {cohort_id}",
        }
    # A failed attempt stays in the history, but the review shows the latest
    # run that has results; its date tells the clinician how recent it is.
    succeeded = [run for run in runs if run[2]["status"].iloc[0] == "success"]
    if not succeeded:
        _, name, df = max(runs, key=lambda run: run[0])
        return {
            "status": "error",
            "error_kind": "run_failed",
            "message": f"Every DQD run of cohort {cohort_id} failed; the latest, "
                       f"{name}: {df['message'].iloc[0]}",
        }
    _, name, df = max(succeeded, key=lambda run: run[0])
    return {
        "status": "success",
        "dqd_run": name,
        "run_started_at": df["run_started_at"].iloc[0],
        "cohort_subjects": _shareable(df["cohort_subjects"].iloc[0], minimum),
        "minimum_count": minimum,
        "checks": [_withhold(row, minimum) for row in df[list(CHECK_FIELDS)].to_dict("records")],
    }


def _plain(value: Any) -> Any:
    """Parquet hands back numpy scalars and NaN; the client expects JSON types."""
    if hasattr(value, "item"):
        value = value.item()
    return None if value != value else value  # NaN


def _shareable(count: Any, minimum: int) -> Any:
    """``count``, or None when it is from 1 to ``minimum - 1`` (ADR 0003)."""
    count = _plain(count)
    if count is None:
        return None
    # R hands counts over as doubles.
    return None if 0 < count < minimum else int(count)


def _withhold(check: dict[str, Any], minimum: int) -> dict[str, Any]:
    check = {key: _plain(value) for key, value in check.items()}
    violated = _shareable(check["num_violated_rows"], minimum)
    denominator = _shareable(check["num_denominator_rows"], minimum)
    below = violated is None and check["num_violated_rows"] is not None
    hidden = below or (denominator is None and check["num_denominator_rows"] is not None)
    return {
        **check,
        "num_violated_rows": violated,
        "num_denominator_rows": denominator,
        "pct_violated_rows": None if hidden else check["pct_violated_rows"],
        "below_minimum": below,
    }
