"""Data-extraction step: a DQD run on one cohort at this hospital.

Only a data-extraction step receives the OMOP connection on vantage6 5. The run
is left in the session as one row per check (ADR 0001); the review steps read it
back later without running the checks again.
"""

from __future__ import annotations

from collections.abc import Callable
import traceback
from datetime import UTC, datetime
from typing import Any, Protocol

import pandas as pd
from vantage6.algorithm.decorator.action import data_extraction
from vantage6.algorithm.tools.util import error, info

from .federated import CHECK_FIELDS


class Dqd(Protocol):
    """The R side: DataQualityDashboard and the cohort table."""

    def count_subjects(self, connection_details: dict, cohort_id: int) -> int: ...

    def run_checks(self, connection_details: dict, cohort_id: int) -> list[dict]: ...


def build_run(
    connection_details: dict,
    cohort_id: int,
    cohort_name: str,
    dqd: Dqd,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> pd.DataFrame:
    """Run every check and custom rule on the cohort; one row per check."""
    run = {
        "cohort_id": cohort_id,
        "cohort_name": cohort_name,
        "cohort_subjects": None,
        "run_started_at": now().isoformat(),
        "status": "success",
        "message": None,
        "error_kind": None,
    }
    # An extraction step that raises leaves no dataframe, and the history would
    # only show that the run crashed, not why.
    try:
        run["cohort_subjects"] = dqd.count_subjects(connection_details, cohort_id)
        if not run["cohort_subjects"]:
            return _failed(run, "missing_cohort",
                           f"Cohort {cohort_id} has no patients in this hospital's results "
                           "cohort table; generate it first")
        # The log reaches HQ: no counts in it (ADR 0003).
        info(f"Running the DQD on cohort {cohort_id}")
        checks = dqd.run_checks(connection_details, cohort_id)
    except Exception as exc:  # pylint: disable=broad-exception-caught
        error(traceback.format_exc())
        return _failed(run, "technical", f"{type(exc).__name__}: {exc}")
    return pd.DataFrame([{**run, **check} for check in checks])


def _failed(run: dict[str, Any], kind: str, message: str) -> pd.DataFrame:
    """A failed run is still left in the session, with the same columns, so the
    history shows the attempt."""
    error(message)
    return pd.DataFrame([{**run, "status": "error", "error_kind": kind, "message": message,
                          **dict.fromkeys(CHECK_FIELDS)}])


@data_extraction
def run_dqd(connection_details: dict, cohort_id: int, cohort_name: str) -> pd.DataFrame:
    """Run the Data Quality Dashboard and the PROTECT-CHILD custom rules on one
    cohort in this hospital's OMOP database."""
    from .dqd import RDqd  # pylint: disable=import-outside-toplevel  # needs R

    return build_run(connection_details, cohort_id, cohort_name, RDqd())
