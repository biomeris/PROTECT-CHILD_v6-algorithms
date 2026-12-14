# A review reads each hospital's DQD runs from the session folder, not from a declared dataframe

A review shows the latest DQD run of a cohort at each hospital side by side, and those runs usually sit in different history entries (hospital B ran a week after A and C). vantage6 cannot express that as a dataframe task: HQ refuses a task on a dataframe missing at any requested organization (`task_post_base.py`, `_check_data_extract_ready_for_requested_orgs`), and subtasks created by a central function inherit the parent's dataframes (`AlgorithmClient.task.create`). So the review task declares no dataframe; each hospital's federated step reads the DQD run files directly from `SESSION_FOLDER`, the same `<name>.parquet` layout the `@dataframe` decorator reads (`vantage6/algorithm/decorator/data.py`), and the central step lays them side by side.

## Considered Options

- **Combine in the client**: one review task per history entry and the app merges them; stays within vantage6's dataframe model but moves "latest run per hospital" out of the algorithm into every client.

## Consequences

- HQ does not record which DQD run a review used at each hospital, so each hospital's part of the review names its DQD run and date.
- The review depends on the session folder layout; a vantage6 upgrade that changes it breaks reviews.
- Not yet verified on a live HQ that a compute task with no dataframe is accepted.
