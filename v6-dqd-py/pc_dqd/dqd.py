"""The R side of a DQD run: the cohort table, DataQualityDashboard and the
PROTECT-CHILD custom rules of the fork (ADR 0002). Needs the image's R."""

from __future__ import annotations

import re
import tempfile
from typing import Any

# The standard checks and the custom rules, on one cohort, without writing to
# the hospital's database; one row per check in the columns of CHECK_FIELDS.
# COHORT_DEFINITION is skipped on top of DQD's default exclusions: OHDSI tools
# (CohortGenerator, ATLAS) never fill it, so its checks only report it missing.
_RUN_CHECKS = """
function(connectionDetails, cdmSchema, resultsSchema, cdmSourceName, cdmVersion,
         cohortId, outputFolder) {
  excluded <- c(eval(formals(DataQualityDashboard::executeDqChecks)$tablesToExclude),
                "COHORT_DEFINITION")
  standard <- DataQualityDashboard::executeDqChecks(
    connectionDetails = connectionDetails, cdmDatabaseSchema = cdmSchema,
    resultsDatabaseSchema = resultsSchema, cdmSourceName = cdmSourceName,
    cdmVersion = cdmVersion, outputFolder = outputFolder,
    cohortDefinitionId = cohortId, writeToTable = FALSE,
    tablesToExclude = excluded)$CheckResults
  custom <- DataQualityDashboard:::.runCustomChecks(
    connectionDetails = connectionDetails, cdmDatabaseSchema = cdmSchema,
    resultsDatabaseSchema = resultsSchema, outputFolder = outputFolder,
    sqlOnly = FALSE, cohortDefinitionId = cohortId, writeToTable = FALSE)
  columns <- c("checkId", "isError", "notApplicable", "failed",
               "numViolatedRows", "numDenominatorRows", "pctViolatedRows")
  checks <- rbind(standard[, columns], custom[, columns])
  data.frame(
    check_name = checks$checkId,
    check_status = ifelse(checks$isError == 1, "error",
                   ifelse(checks$notApplicable == 1, "not applicable",
                   ifelse(checks$failed == 1, "failed", "passed"))),
    num_violated_rows = as.numeric(checks$numViolatedRows),
    num_denominator_rows = as.numeric(checks$numDenominatorRows),
    pct_violated_rows = as.numeric(checks$pctViolatedRows),
    stringsAsFactors = FALSE)
}
"""

_COUNT_SUBJECTS = """
function(connectionDetails, resultsSchema, cohortId) {
  connection <- DatabaseConnector::connect(connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection))
  DatabaseConnector::renderTranslateQuerySql(connection,
    "SELECT COUNT(DISTINCT subject_id) FROM @schema.cohort WHERE cohort_definition_id = @id",
    schema = resultsSchema, id = cohortId)[[1]][1]
}
"""

_RECORDED_CDM_VERSION = """
function(connectionDetails, cdmSchema) {
  connection <- DatabaseConnector::connect(connectionDetails)
  on.exit(DatabaseConnector::disconnect(connection))
  version <- DatabaseConnector::renderTranslateQuerySql(connection,
    "SELECT cdm_version FROM @schema.cdm_source", schema = cdmSchema)[[1]]
  if (length(version) == 0 || is.na(version[1])) "" else as.character(version[1])
}
"""

# DataQualityDashboard's own default.
DEFAULT_CDM_VERSION = "5.3"


def cdm_version(configured: str | None, recorded: str | None) -> str:
    """The CDM version to check the database as: the hospital's CDM_VERSION
    setting, else the one its cdm_source records (``v5.4.1`` is 5.4), else the
    DQD default. Checking a 5.4 database as 5.3 makes the renamed fields error."""
    if configured:
        return configured
    found = re.search(r"5\.\d", recorded or "")
    return found.group(0) if found else DEFAULT_CDM_VERSION


class RDqd:
    """DataQualityDashboard through rpy2, on the node's OMOP database."""

    def __init__(self) -> None:
        # python-ohdsi loads the R packages on import.
        from ohdsi import common, database_connector  # pylint: disable=import-outside-toplevel
        from rpy2 import robjects  # pylint: disable=import-outside-toplevel

        self._common = common
        self._database_connector = database_connector
        self._run_checks = robjects.r(_RUN_CHECKS)
        self._count_subjects = robjects.r(_COUNT_SUBJECTS)
        self._recorded_cdm_version = robjects.r(_RECORDED_CDM_VERSION)

    def _connect(self, details: dict) -> Any:
        # python-ohdsi points DatabaseConnector at the JDBC driver it ships.
        return self._database_connector.create_connection_details(
            dbms=details["DBMS"],
            connection_string=normalize_jdbc_uri(details["uri"], details["CDM_DATABASE"]),
            user=details["USER"],
            password=details["PASSWORD"],
        )

    def count_subjects(self, connection_details: dict, cohort_id: int) -> int:
        count = self._count_subjects(self._connect(connection_details),
                                     connection_details["RESULTS_SCHEMA"], cohort_id)
        return int(count[0])

    def run_checks(self, connection_details: dict, cohort_id: int) -> list[dict]:
        connection = self._connect(connection_details)
        recorded = self._recorded_cdm_version(connection, connection_details["CDM_SCHEMA"])[0]
        with tempfile.TemporaryDirectory(prefix="dqd_") as output_folder:
            checks = self._run_checks(
                connection,
                connection_details["CDM_SCHEMA"],
                connection_details["RESULTS_SCHEMA"],
                connection_details["CDM_DATABASE"],
                cdm_version(connection_details.get("CDM_VERSION"), recorded),
                cohort_id,
                output_folder,
            )
            return self._common.convert_from_r(checks).to_dict("records")


def normalize_jdbc_uri(uri: str, database: str, default_port: int = 5432) -> str:
    """Complete a JDBC URI that names only the host, as node configurations
    tend to give it: ``jdbc:postgresql://host`` -> ``jdbc:postgresql://host:5432/db``.
    The same as the cohort builder's."""
    prefix, sep, rest = uri.partition("://")
    if not sep:
        return uri
    hostpart, _, path = rest.partition("/")
    if ":" not in hostpart:
        hostpart = f"{hostpart}:{default_port}"
    return f"{prefix}://{hostpart}/{path or database}"
