import pandas as pd
from typing import Any

from importlib import import_module

from vantage6.algorithm.decorator.action import federated
from vantage6.algorithm.decorator.data import dataframe
from .globals import COHORT_COLUMN

_fisher = import_module("v6-fisher-exact-test-py")


# Do not rename: the central function of the Fisher package calls it by this name
@federated
@dataframe(2)
def compute_local_contingency_table(
    df1: pd.DataFrame, df2: pd.DataFrame, group_column, outcome_columns: list[str]
) -> Any:
    df = pd.concat(
        [
            df1.assign(**{COHORT_COLUMN: "cohort_1"}),
            df2.assign(**{COHORT_COLUMN: "cohort_2"}),
        ],
        ignore_index=True,
    )

    return _fisher.compute_local_contingency_table(
        # Despite its name, this is the real data: passing it here makes the decorator
        # of the Fisher package use the combined cohorts instead of reading from disk
        mock_data=[df],
        group_column=group_column,
        outcome_columns=outcome_columns,
    )
