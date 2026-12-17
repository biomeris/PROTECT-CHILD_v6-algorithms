"""
This file contains all central algorithm functions. It is important to note
that the central method is executed on a node, just like any other method.

The results in a return statement are sent to the vantage6 server (after
encryption if that is enabled).
"""

from typing import Any, Literal

from importlib import import_module

from vantage6.algorithm.decorator.algorithm_client import algorithm_client
from vantage6.algorithm.decorator.action import central
from vantage6.algorithm.client import AlgorithmClient
from vantage6.algorithm.tools.exceptions import UserInputError
from .globals import COHORT_COLUMN

_fisher = import_module("v6-fisher-exact-test-py")


@central
@algorithm_client
def fisher_exact_central(
    client: AlgorithmClient,
    outcome_columns: list[str],
    organizations_to_include: list[int] | None = None,
    alternative: Literal["two-sided", "less", "greater"] = "two-sided",
    confidence_level: float = 0.95,
    apply_bh_correction: bool = False,
    cohort_1_name: str = "cohort_1",
    cohort_2_name: str = "cohort_2",
) -> Any:
    group_column = COHORT_COLUMN

    if cohort_1_name == cohort_2_name:
        raise UserInputError("The two cohorts must have different names.")

    fisher_results = _fisher.compute_fisher_exact_test(
        # Despite its name, this is the real client: passing it here prevents the
        # decorator of the Fisher package from creating a second one
        mock_client=client,
        group_column=group_column,
        outcome_columns=outcome_columns,
        organizations_to_include=organizations_to_include,
        alternative=alternative,
        confidence_level=confidence_level,
        apply_bh_correction=apply_bh_correction,
    )

    # Rename the cohorts in the final result. The nodes use fixed names, because the
    # groups are sorted by name and that determines the direction of the odds ratio
    names = {"cohort_1": cohort_1_name, "cohort_2": cohort_2_name}
    fisher_results["group_values"] = [
        names[group] for group in fisher_results["group_values"]
    ]
    for table in fisher_results["contingency_tables"].values():
        for row in table:
            row["group"] = names[row["group"]]

    return fisher_results
