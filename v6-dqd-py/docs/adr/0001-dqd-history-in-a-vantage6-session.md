# Keep the DQD history as dataframes in a collaboration-scoped vantage6 session

Users must be able to review a past DQD run without re-running it. Each DQD run leaves its check results as one dataframe, named after the cohort and date, in a long-lived vantage6 session shared with the collaboration; a review is a quick compute task that reads those dataframes back (see ADR 0004). vantage6 5 keeps session dataframes as parquet files on each node's persistent volume with no expiry (see `docs/research/vantage6-session-persistence.md`), and the results never leave the hospital until someone asks for them.

## Considered Options

- **Task results stored at HQ only**: no node storage, but the history is just a list of tasks, and HQ may purge old results (`runs_data_cleanup_days`).
- **JSON files in a node folder**: a folder can only be mounted as a database in the extraction step, which already uses its single database slot for OMOP.
- **The DQD's own results table in the OMOP results schema**: reading it back needs another database step, and concurrent runs overwrite each other's custom rule rows.

## Consequences

- Deleting the session in HQ makes the whole history unreachable and leaves orphan files at every hospital: only delete single dataframes, and restrict who may delete the session.
- Each hospital must set `node.persistence.tasks.hostPath` to a stable, backed-up path; disk use grows with every run.
