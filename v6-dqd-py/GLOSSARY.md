# PROTECT-CHILD Data Quality

Runs the OHDSI Data Quality Dashboard, with the PROTECT-CHILD custom rules, on a cohort at each hospital and keeps every run so it can be reviewed again without re-running it.

## Language

### What is checked

**Cohort**:
A set of patients in a hospital's OMOP database, stored in its results `cohort` table under a cohort id. The same cohort id names the same definition at every hospital.
_Avoid_: patient list, population

**Cohort snapshot**:
The cohort as it was when a DQD run started: its name and number of patients. A cohort id can later be regenerated with other patients; a DQD run always refers to its snapshot.
_Avoid_: cohort version

**Check**:
One standard Data Quality Dashboard test on one table, field or concept, with a failure threshold.
_Avoid_: test, validation

**Custom rule**:
One PROTECT-CHILD clinician-defined test (identified as `pc_...`) that lists violating records; any violation makes it fail.
_Avoid_: custom check, PC rule

**Check result**:
The outcome of one check or custom rule at one hospital: its status and how many records violated it.

**Check status**:
One of passed, failed, error (the test could not run) or not applicable (no data to test).

### Runs and history

**DQD run**:
One execution of all checks and custom rules on exactly one cohort at one hospital, at one moment. There is no DQD run on a whole database.
_Avoid_: DQD analysis, DQD job, execution

**History entry**:
The DQD runs launched together for one cohort at a set of hospitals, on one date. A hospital that could not take part is run later in a new history entry, with its own date.
_Avoid_: batch, round, launch

**DQD history**:
All history entries kept at the hospitals, from which any past DQD run can be reviewed.
_Avoid_: archive, log

**Review**:
Reading, hospital beside hospital, the check results of the latest DQD run of one cohort at each hospital, without running the checks again. The runs may come from different history entries. There is no review of an older run.
_Avoid_: re-run, reload

### Privacy

**Node minimum**:
The smallest number of violating records a hospital lets leave the node; each hospital sets its own.
_Avoid_: threshold (that word belongs to checks)

**Withheld count**:
A number of violating records between 1 and the node minimum, reported only as "below the minimum".
_Avoid_: hidden count, masked count
