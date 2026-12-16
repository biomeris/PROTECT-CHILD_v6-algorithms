import pandas as pd
from typing import Any

from vantage6.algorithm.tools.util import info, get_env_var
from vantage6.algorithm.decorator.action import federated
from vantage6.algorithm.decorator.data import dataframe
from vantage6.algorithm.tools.exceptions import InputError
from .globals import FISHER_MINIMUM_CELL_COUNT, FISHER_MINIMUM_NUMBER_OF_RECORDS


@federated
@dataframe(1)
def compute_local_contingency_table(
    df: pd.DataFrame, group_column, outcome_columns: list[str]
) -> Any:
    """
    Compute the local contingency table of the group column against each of the
    outcome columns.

    Each node reports the categories it observes together with the counts, so that
    the central function can align and sum the tables without a separate round to
    discover the categories.

    A column with more than 2 distinct values is never shared: its values are not
    needed, as Fisher's exact test cannot be computed, and might be identifying.
    Neither is a table with a cell count between 1 and the minimum cell count.

    Parameters
    ----------
    df : pd.DataFrame
        The data for the data station
    group_column :
        The column defining the two groups whose outcome distributions are compared.
    outcome_columns : list[str]
        The columns containing the binary outcome variables.


    Returns
    -------
    A dictionary containing:
        - "group_values": unique non-null values in the group column
        - "outcomes": for each outcome column, either
          {"outcome_values": [...], "counts": [[...], ...]}, with one row of counts
          per group value and one column per outcome value, or {"error": "..."} if
          that outcome cannot be computed at this node
    """

    info("Checking number of records in the DataFrame.")
    MINIMUM_NUMBER_OF_RECORDS = get_env_var(
        "FISHER_MINIMUM_NUMBER_OF_RECORDS",
        FISHER_MINIMUM_NUMBER_OF_RECORDS,
        as_type="int",
    )

    if len(df) <= MINIMUM_NUMBER_OF_RECORDS:
        raise InputError(
            "Number of records in 'df' must be greater than "
            f"{MINIMUM_NUMBER_OF_RECORDS}."
        )

    minimum_cell_count = get_env_var(
        "FISHER_MINIMUM_CELL_COUNT", FISHER_MINIMUM_CELL_COUNT, as_type="int"
    )

    # Without a valid group column none of the tests can be computed
    if group_column not in df.columns:
        raise InputError(f"Column '{group_column}' not found in DataFrame.")
    group_values = df[group_column].dropna().unique().tolist()
    if len(group_values) > 2:
        raise InputError(f"Column '{group_column}' has more than 2 distinct values.")

    info(f"Calculating {len(outcome_columns)} local contingency table(s).")
    group_masks = [df[group_column] == value for value in group_values]
    outcomes = {}
    for column in outcome_columns:
        if column not in df.columns:
            outcomes[column] = {"error": "column not found"}
            continue

        outcome_values = df[column].dropna().unique().tolist()
        if len(outcome_values) > 2:
            outcomes[column] = {"error": "more than 2 distinct values"}
            continue

        # Missing values never match, so incomplete records are not counted
        outcome_masks = [df[column] == value for value in outcome_values]
        counts = [
            [int((group & outcome).sum()) for outcome in outcome_masks]
            for group in group_masks
        ]
        if any(0 < count < minimum_cell_count for row in counts for count in row):
            outcomes[column] = {
                "error": f"nonzero cell count below the minimum of {minimum_cell_count}"
            }
            continue

        outcomes[column] = {"outcome_values": outcome_values, "counts": counts}

    info("Returning results!")
    return {"group_values": group_values, "outcomes": outcomes}
