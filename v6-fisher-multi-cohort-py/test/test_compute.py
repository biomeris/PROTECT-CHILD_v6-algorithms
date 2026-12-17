"""
Run this script to test your compute functions locally (without building a Docker
image) using MockNetwork.

Run as:

    uv sync --group dev
    uv run python test/test_compute.py

Requires vantage6-algorithm-tools.

The test data is synthetic: one file per cohort, in which the column "Node" tells at
which of the four nodes a patient is. Each outcome covers a different case:

- Outcome, Complication: regular binary outcomes (0/1)
- Infection: binary outcome with text values (yes/no) and missing values
- Rejection: never occurs in cohort 1, so the odds ratio is infinite
- RareEvent: cell counts below the privacy threshold at node 3, so it is not tested
- Severity: three categories, so it is not tested
"""

import json
from pathlib import Path

import pandas as pd
from scipy.stats import fisher_exact

from vantage6.algorithm.mock.network import MockNetwork

current_path = Path(__file__).parent

OUTCOMES = [
    "Outcome",
    "Complication",
    "Infection",
    "Rejection",
    "RareEvent",
    "Severity",
]

cohort_1 = pd.read_csv(current_path / "test_data_cohort_1.csv")
cohort_2 = pd.read_csv(current_path / "test_data_cohort_2.csv")

# Each node has both cohorts, but only its own patients
network = MockNetwork(
    datasets=[
        {
            "cohort_1": {"database": cohort_1[cohort_1["Node"] == node]},
            "cohort_2": {"database": cohort_2[cohort_2["Node"] == node]},
        }
        for node in (1, 2, 3, 4)
    ],
    module_name="v6-fisher-multi-cohort-py",
)

# Once the network is created, we can get the client to interact with the MockNetwork.
client = network.user_client
org_ids = [organization["id"] for organization in client.organization.list()]

# The order matters: the first dataframe is cohort 1, the second is cohort 2
DATABASES = [
    {"type": "dataframe", "dataframe_id": dataframe["id"]}
    for dataframe in network.hq.dataframes
]


def run(**arguments) -> dict:
    """Run the central method on 1 node and get the results."""
    task = client.task.create(
        method="fisher_exact_central",
        arguments=arguments,
        organizations=[org_ids[0]],
        databases=DATABASES,
    )
    return client.wait_for_results(task.get("id"))[0]


def test_results_match_pooled_data():
    result = run(outcome_columns=OUTCOMES)
    tested = [row["Outcome"] for row in result["fisher"]]
    assert tested == ["Outcome", "Complication", "Infection", "Rejection"]
    assert result["group_values"] == ["cohort_1", "cohort_2"]

    pooled = pd.concat(
        [cohort_1.assign(cohort=1), cohort_2.assign(cohort=2)], ignore_index=True
    )
    for row in result["fisher"]:
        table = pd.crosstab(pooled["cohort"], pooled[row["Outcome"]]).to_numpy()
        assert row["P-value"] == fisher_exact(table)[1]


def test_outcomes_that_cannot_be_tested():
    assert run(outcome_columns=OUTCOMES)["errors"] == {
        "RareEvent": "nonzero cell count below the minimum of 3 at 1 of 4 nodes",
        "Severity": "more than 2 distinct values at 4 of 4 nodes",
    }


def test_bh_correction_is_optional():
    default = run(outcome_columns=OUTCOMES)
    corrected = run(outcome_columns=OUTCOMES, apply_bh_correction=True)
    assert "P-value (BH)" not in default["fisher"][0]
    assert "P-value (BH)" in corrected["fisher"][0]


if __name__ == "__main__":
    test_results_match_pooled_data()
    test_outcomes_that_cannot_be_tested()
    test_bh_correction_is_optional()

    results = run(outcome_columns=OUTCOMES, apply_bh_correction=True)
    print(json.dumps(results, indent=2))
    print(pd.DataFrame(results["fisher"]).to_string(index=False))
    print("\nAll tests passed")
