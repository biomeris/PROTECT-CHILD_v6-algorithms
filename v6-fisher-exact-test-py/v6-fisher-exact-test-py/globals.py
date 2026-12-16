# Defaults; each node can override them with an environment variable of the same name

# A node only takes part if it has MORE than this number of records
FISHER_MINIMUM_NUMBER_OF_RECORDS = 3

# A node does not share a contingency table with a cell count below this number. Zero
# counts are allowed. Set to 1 to disable.
FISHER_MINIMUM_CELL_COUNT = 3
