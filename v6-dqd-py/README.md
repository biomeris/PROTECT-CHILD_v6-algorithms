# pc-dqd

A vantage6 5 algorithm that runs the OHDSI Data Quality Dashboard (DQD), with
the PROTECT-CHILD custom rules, on one cohort at each hospital. It keeps every
run as the cohort's history and shows the latest run of each hospital side by
side, without running the checks again. The words used here are defined in
[GLOSSARY.md](GLOSSARY.md), and the decisions are recorded in [docs/adr](docs/adr).

## Use

1. **Run the checks.** Run `run_dqd` (a data-extraction step) with the
   `cohort_id` the cohort builder generated and the cohort's name. Each hospital
   runs the DQD on that cohort (`cohortDefinitionId`) and leaves the run in the
   session as a dataframe. Name the dataframe after the cohort and the date,
   such as `dqd_c55_20260301`. The runs in the session are the history (ADR 0001).
2. **Review.** Run `review` (a central step) with the same `cohort_id`. It
   reads the latest run of the cohort at each hospital and returns:
   - `comparison`: one row per check, with one column per hospital;
   - `hospitals`: the run each hospital's results come from, with its date and
     the cohort's patients;
   - `errors`: the hospitals that could not take part;
   - `status`: a summary in plain language.

   The review takes no dataframe: each hospital reads its runs from the session
   folder (ADR 0004).

A hospital that misses a run takes part again with its next run, and the review
shows that run's date. Running `run_dqd` again on a cohort adds a new entry to
the history.

## Hospital (node) configuration

- **Database.** The `omop` database entry needs these env settings: `DBMS`,
  `USER`, `PASSWORD`, `CDM_DATABASE`, `CDM_SCHEMA` and `RESULTS_SCHEMA`. They
  are the same as for the cohort builder. The `cdm_source` table must have a
  row: the DQD refuses to run without it, and the algorithm reads the CDM
  version from its `cdm_version` (`v5.4` is 5.4; 5.3 when it is empty). Set
  `CDM_VERSION` to override it. The cohort must be in `RESULTS_SCHEMA.cohort`.
- **Minimum count.** Counts from 1 to the minimum minus one are withheld
  (ADR 0003). The default minimum is 5; a hospital can set its own:

  ```yaml
  algorithm_env:
    DQD_MINIMUM_COUNT: 5
  ```

- **Keep the history.** The runs live in the session folder of the node's task
  volume. Set `node.persistence.tasks.hostPath` so that it survives a
  reinstall, and do not delete the session (ADR 0001).

The algorithm only reads the OMOP database: the DQD runs with
`writeToTable = FALSE`.

## Build

The image installs the PROTECT-CHILD DQD fork
([rubensancor/PC_DataQualityDashboard](https://github.com/rubensancor/PC_DataQualityDashboard)),
pinned to a commit (`DQD_COMMIT` in the [Dockerfile](Dockerfile)). The build needs
no credentials; when `gh` is logged in, the Makefile passes its token
(`gh auth token`, or `GH_TOKEN`) as a BuildKit secret, which only lifts GitHub's
rate limit:

```sh
make image                 # build
make image PUSH_REG=true   # build and push, with the Docker v2 manifest the store needs
```

## Test

```sh
uv run pytest
```
