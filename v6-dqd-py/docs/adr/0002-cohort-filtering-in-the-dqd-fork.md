# Filter custom rules by cohort in the PC_DataQualityDashboard fork, and never write to OMOP

The fork's custom rule runner (`.runCustomChecks`) ignores `cohortDefinitionId` and inserts its results into the results schema, so custom rules would check the whole database and concurrent runs would delete each other's rows. We change the fork (a colleague's repository, changed by PR) rather than reimplementing the runner here: it gains a `cohortDefinitionId` argument that keeps only violations whose `person_id` (`recipient_person_id` for `pc_donor_age_01`) is in the cohort, and it returns its results instead of only writing them. The standard checks run with `writeToTable = FALSE`, so the algorithm only reads the OMOP database.

## Consequences

- The algorithm image pins the fork to the commit that contains this change.
- A new custom rule must return a `person_id` column, or it cannot be filtered by cohort.
