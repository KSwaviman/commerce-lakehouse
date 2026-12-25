# SQL reporting cloud runbook

## Purpose

Assignment requirement 5 / AC-09. Generate four reports with explicit
Spark SQL SELECT, GROUP BY and ORDER BY queries via `spark.sql` and
validate each report against the current, audited Gold snapshot. The
independent reconciliation uses the PySpark DataFrame API. The notebook
is read-only: no new business tables, audit rows or pipeline writes.

## Preconditions

1. Bronze, Silver and Gold are successfully published in the same catalog.
2. Databricks Git folder is on the reporting branch containing the GREEN
   implementation and the new notebook. Pull the latest committed revision.
3. No concurrent pipeline writes or manual mutations of managed data.
4. Use the existing Python serverless notebook compute; configure `catalog`
   (default `commerce`) and optional `repo_root` if automatic discovery fails.
5. Run `notebooks/06_sql_reporting.py` from the Git folder. There is no
   need to rerun upstream publication solely to produce reports.

## Execution sequence

`run_reporting` first calls the existing `verified_gold` gate, including
latest successful upstream lineage, audit and exact Gold-content checks.
Only then does it issue the four SQL queries and independently reconcile
all schemas, groups and exact signed values. It propagates validation
failures instead of returning an accepted result.

The notebook separately checks the known source snapshot, expected
report counts, exact totals, and independent annual controls. No
business metrics are hardcoded in the reusable query implementation.
The output cells display the four results only after successful acceptance.
Customer output is authorized workspace data: do not export it, commit
notebook output, or paste customer names or IDs into public evidence.
The `show_customer_details` widget can suppress customer display while
still running full validation of both customer reports.

## Expected snapshot controls

| Report | Rows | Exact signed profit |
|---|---:|---:|
| profit_by_year | 4 | 278,417.03 |
| profit_by_year_category | 16 | 278,417.03 |
| profit_by_customer | 793 | 278,417.03 |
| profit_by_customer_year | 2,499 | 278,417.03 |

| Order year | Profit |
|---|---:|
| 2014 | 39,185.75 |
| 2015 | 63,073.09 |
| 2016 | 65,073.23 |
| 2017 | 111,084.96 |

The accepted Gold input has 8,129 groups, 9,994 order lines and
278,417.03 exact profit. The notebook should print eight PASS checks,
four SHA-256 report fingerprints, the current Gold/Silver/Bronze run IDs
and `SQL reporting SUCCEEDED (read-only; no new table publication)`.

## Repeat execution

Run the full notebook a second time without upstream publication.
All four fingerprints and all three lineage IDs should match the first
run. The fingerprint is a snapshot-specific order-independent digest
of sorted row hashes, with null fields retained. It is bounded by
the expected report size plus one row; excess rows fail the count gate.
The helper is limited to reports of at most 100,000 expected rows, not
an unbounded production hashing service.

Record actual outputs and repeat comparison in the eventual acceptance
document. No new run ID is created for read-only reporting; the upstream
IDs refer to the existing managed snapshots. Never report cloud success
from local unit results alone.

## Troubleshooting

- A lineage or Gold-content failure: investigate the upstream audit and
  snapshot integrity before running any reporting outputs.
- A count/financial/group mismatch: stop, inspect the specific report
  or source contract, and correct the logic instead of lowering gates.
- A module import error: check the branch, pull status, repo-root widget
  and notebook session; do not modify the code directly in Databricks.
- Avoid sharing customer-level report screenshots or source records.

## Local verification

Author-side Linux / Spark 4.2.0: 13 new targeted unit tests passed
in 21.64 seconds, with 100% line coverage of the new reporting pipeline
module. The test suite covers verification-before-query order, failed
lineage and reconciliation gates, real SQL wiring using a local temporary
view with mocked managed-table verification, exact bounded diagnostics,
nulls and repeat/change fingerprint behavior. Ruff passed and the full
unit collection is 339 cases. The full new suite has not yet executed;
the previous 326-case suite passed locally and CI at dbe06e9.

Actual Databricks execution is pending. Dedicated CI and the user's
cloud execution are independent acceptance evidence.

## SQL closeout — 25 December 2026

The runbook was executed successfully twice in Databricks. Eight of eight checks passed on each run, all four report fingerprint comparisons matched, and the upstream lineage remained unchanged. See [SQL cloud acceptance](sql_cloud_acceptance.md). The earlier pending status describes the pre-execution state only.
