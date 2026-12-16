import math
from collections import Counter
from typing import Any, Literal

from scipy.stats import fisher_exact, false_discovery_control
from scipy.stats.contingency import odds_ratio

from vantage6.algorithm.tools.exceptions import AlgorithmExecutionError, UserInputError
from vantage6.algorithm.tools.util import info, warn
from vantage6.algorithm.decorator.algorithm_client import algorithm_client
from vantage6.algorithm.decorator.action import central
from vantage6.algorithm.client import AlgorithmClient

ALTERNATIVES = ("two-sided", "less", "greater")


@central
@algorithm_client
def compute_fisher_exact_test(
    client: AlgorithmClient,
    group_column: str,
    outcome_columns: list[str],
    organizations_to_include: list[int] | None = None,
    alternative: Literal["two-sided", "less", "greater"] = "two-sided",
    confidence_level: float = 0.95,
    apply_bh_correction: bool = False,
) -> Any:
    """
    Compute an independent Fisher's exact test between the group variable and each
    of the outcome variables, on the data of all selected organizations.

    All local contingency tables are collected with a single subtask per
    organization, regardless of the number of outcomes.

    The tests are independent: if one outcome cannot be tested (e.g. because it is not
    binary), the reason is reported in "errors" and the others are still computed.
    By default, p-values corrected for multiple testing with the Benjamini-Hochberg
    procedure are reported next to the original ones. The correction is based on the
    number of outcomes that were actually tested, so excluding those in "errors".

    Parameters
    ----------
    group_column : str
        The column defining the two groups whose outcome distributions are compared.
    outcome_columns : list[str]
        The columns containing the binary outcome variables. A single column name is
        also accepted.
    organizations_to_include : list[int] | None, optional
        The identifiers of the organizations to include in the analysis. If None,
        all available organizations are included.
    alternative : {"two-sided", "less", "greater"}, default="two-sided"
        Defines the alternative hypothesis for 2×2 contingency tables.
    confidence_level : float, default=0.95
        Confidence level used to compute the exact confidence interval
        for the conditional odds ratio. Must be between 0 and 1.
    apply_bh_correction : bool, default=True
        Whether to add the Benjamini-Hochberg corrected p-values, as "P-value (BH)".

    Returns
    -------
    dict
        A dictionary containing:
        - "fisher": list with one record per tested outcome, with the odds ratio,
          p-value(s) and confidence interval. Infinite or undefined numbers are None, as
          they do not exist in JSON; "Note" then explains an odds ratio of None
        - "contingency_tables": the aggregated contingency table per outcome
        - "group_values": values of the grouping variable
        - "outcome_values": values of the outcome variable, per outcome
        - "errors": the reason per outcome that could not be tested
    """

    if isinstance(outcome_columns, str):
        outcome_columns = [outcome_columns]
    outcome_columns = list(dict.fromkeys(outcome_columns))  # remove duplicates

    if not outcome_columns:
        raise UserInputError("At least one outcome column is required.")

    if alternative not in ALTERNATIVES:
        raise UserInputError(
            f"Invalid alternative: {alternative}. "
            f"Allowed values are: {', '.join(ALTERNATIVES)}"
        )
    if not 0 < confidence_level < 1:
        raise ValueError(
            "Invalid confidence_level: must be between 0 and 1 (exclusive)."
        )

    # If organization_to_include is None, get all organizations
    if organizations_to_include is None:
        # get all organizations (ids) within the collaboration so you can send a
        # task to them.
        organizations = client.organization.list()
        organizations_to_include = [
            organization.get("id") for organization in organizations
        ]

    # create a subtask for all organizations in the collaboration.
    info("Creating subtask to compute local contingency tables")
    task = client.task.create(
        method="compute_local_contingency_table",
        arguments={"group_column": group_column, "outcome_columns": outcome_columns},
        organizations=organizations_to_include,
        name="Local 2x2 contingency table",
        description="Computes the local counts for each combination of group and binary"
        " outcome, for all outcomes",
    )

    # wait for node to return results of the subtask.
    info("Waiting for results")
    results = client.wait_for_results(task_id=task.get("id"))
    info("Results obtained!")

    group_values = _merge_values([r["group_values"] for r in results])
    if len(group_values) != 2:
        raise AlgorithmExecutionError(
            "Fisher's exact test requires exactly 2 group values. Found in "
            f"'{group_column}': {group_values}"
        )

    info(f"Running Fisher's exact test for {len(outcome_columns)} outcome(s)")
    tests, contingency_tables, outcome_values, errors = {}, {}, {}, {}
    for column in outcome_columns:
        try:
            values, table = _aggregate_tables(results, column, group_values)
        except ValueError as exc:
            warn(f"Outcome '{column}' skipped: {exc}")
            errors[column] = str(exc)
            continue
        tests[column] = _fisher_test(table, alternative, confidence_level)
        contingency_tables[column] = [
            {"group": group, **dict(zip(values, row))}
            for group, row in zip(group_values, table)
        ]
        outcome_values[column] = values

    if not tests:
        raise AlgorithmExecutionError(f"None of the outcomes can be tested: {errors}")

    if apply_bh_correction:
        info("Applying Benjamini-Hochberg correction")
        corrected = false_discovery_control(
            [test["P-value"] for test in tests.values()], method="bh"
        )
        for test, p_value in zip(tests.values(), corrected):
            test["P-value (BH)"] = float(p_value)

    # Fixed column order, with the corrected p-value next to the original one
    columns = ["odds ratio", "P-value"]
    if apply_bh_correction:
        columns.append("P-value (BH)")
    columns += ["CI lower", "CI upper", "Confidence level", "Note"]

    # return the final results of the algorithm
    info("Returning results!")
    return {
        "fisher": [
            {"Outcome": outcome, **{column: test[column] for column in columns}}
            for outcome, test in tests.items()
        ],
        "contingency_tables": contingency_tables,
        "group_values": group_values,
        "outcome_values": outcome_values,
        "errors": errors,
    }


def _merge_values(values_per_node: list[list]) -> list:
    """Return the sorted union of the values observed at the nodes."""
    values = set().union(*values_per_node)
    try:
        return sorted(values)
    except TypeError:
        # e.g. 0/1 at one node and "0"/"1" at another
        return sorted(values, key=str)


def _aggregate_tables(
    results: list[dict], column: str, group_values: list
) -> tuple[list, list[list[int]]]:
    """
    Sum the local contingency tables of one outcome over all nodes.

    Returns the two outcome values and the 2x2 table, with one row per group value.
    Raises a ValueError if the outcome cannot be tested.
    """
    local_tables = [r["outcomes"][column] for r in results]

    node_errors = Counter(t["error"] for t in local_tables if "error" in t)
    if node_errors:
        raise ValueError(
            "; ".join(
                f"{error} at {count} of {len(results)} nodes"
                for error, count in node_errors.items()
            )
        )

    outcome_values = _merge_values([t["outcome_values"] for t in local_tables])
    if len(outcome_values) != 2:
        raise ValueError(f"exactly 2 outcome values are required, got {outcome_values}")

    counts = Counter()
    for result, local_table in zip(results, local_tables):
        for group, row in zip(result["group_values"], local_table["counts"]):
            for outcome, count in zip(local_table["outcome_values"], row):
                counts[group, outcome] += count

    return outcome_values, [
        [counts[group, outcome] for outcome in outcome_values] for group in group_values
    ]


def _fisher_test(
    table: list[list[int]], alternative: str, confidence_level: float
) -> dict:
    """Run Fisher's exact test on a 2x2 table, returning JSON-compatible numbers."""
    p_value = fisher_exact(table, alternative=alternative).pvalue
    conditional_or = odds_ratio(table, kind="conditional")
    ci = conditional_or.confidence_interval(
        confidence_level=confidence_level, alternative=alternative
    )

    note = None
    if math.isnan(conditional_or.statistic):
        note = "Odds ratio undefined: a group or an outcome value has no records"
    elif math.isinf(conditional_or.statistic):
        note = "Odds ratio infinite: zero count in the table"

    return {
        "odds ratio": _finite_or_none(conditional_or.statistic),
        "P-value": float(p_value),
        "CI lower": _finite_or_none(ci.low),
        "CI upper": _finite_or_none(ci.high),
        "Confidence level": confidence_level,
        "Note": note,
    }


def _finite_or_none(value: float) -> float | None:
    return float(value) if math.isfinite(value) else None
