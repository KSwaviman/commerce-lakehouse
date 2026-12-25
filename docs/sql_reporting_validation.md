# SQL reporting implementation and validation

## Scope

Assignment requirement 5 (AC-09). The four reports are built using four
explicit SELECT / GROUP BY / ORDER BY statements executed through
`spark.sql`. No additional persisted tables are required for this read-only
reporting increment. The managed Gold snapshot is the reporting source.
The later cloud notebook will verify the current successful lineage and
report reconciliation before displaying results.

## Business and engineering decisions

- Use customer ID as identity; take the invariant display name from Gold.
  Retain missing names as nulls, and never merge different customer IDs
  sharing a name. The independent validator groups all output attributes.
- Sum signed DECIMAL(38,2) values. TRY_SUM surfaces overflow as null,
  which fails reconciliation rather than silently rounding or dropping data.
- Retain Unknown classifications and groups with zero or negative profit.
- Query only a validated, quoted one-part view or three-part managed table
  identifier. Reject arbitrary SQL fragments before calling Spark.
- Validate report keys, column order and types, exact group/value multisets
  (bidirectional EXCEPT ALL), and exact signed totals. A matching total on
  its own does not prove correctness.
- The validator uses PySpark independently of the SQL query construction.
  It checks counts and mismatch existence without collecting customer data.
- Require a stable, validated Gold snapshot; upstream writers and the
  reporting notebook must execute serially. No concurrent-write snapshot
  isolation or cross-table transaction is claimed by this increment.

## Expected private snapshot

| Report | Rows | Signed profit |
|---|---:|---:|
| Profit by year | 4 | 278,417.03 |
| Profit by year and category | 16 | 278,417.03 |
| Profit by customer | 793 | 278,417.03 |
| Profit by customer and year | 2,499 | 278,417.03 |

The expected results belong in tests; production logic does not hardcode
these values. The regression oracle independently parses the authorized
Excel, CSV and JSON inputs, then groups the source-derived order lines in
Python with exact Decimal arithmetic. All four report outputs are compared
group by group, not only by total or row count. A fifth regression case
runs the distributed reconciliation against the real Gold snapshot.

## RED evidence

- Windows local Spark: 21 tests failed with the deliberate
  NotImplementedError, 15.43 seconds (reported terminal output).
- Ruff passed; RED checkpoint committed and pushed as `027cebe`.
- The original 21 unit test assertions remain unchanged.

## GREEN verification

Author-side Linux / Python 3.12.16 / Spark 4.2.0:

- 21 unchanged SQL unit cases plus 17 private regression cases passed
  in one execution (38 passed, 73.81 seconds). SQL module line coverage
  for that execution: 87%.
- 11 additional defensive unit cases passed separately (23.82 seconds).
  They cover invalid source identifier types, malformed schemas, null
  mandatory fields, empty input, overflow and conflicting customer names.
  SQL module coverage in that guard-only execution: 89%. Combined coverage
  has not been measured in a single run.
- Full unit suite collection: 326 cases (315 previous collection plus 11
  additional guard tests); full suite execution is pending on Windows/CI.
- Ruff passed. An initial author-side Spark driver bind error was resolved
  by setting SPARK_LOCAL_IP=127.0.0.1; the subsequent executions succeeded.
  Both passing runs had one third-party pytest deprecation warning.

The two successful executions cover 32 SQL unit cases and 17 regression
cases. These are local results, not a claim of a successful Databricks run.

## Remaining gates

Run the complete local unit suite, private regression suite, Ruff and
GitHub Actions on the GREEN commit. The cloud integration notebook and
lineage checks are a separate delivery; AC-09 is not yet cloud-accepted.
Customer-level outputs must remain in the authorized workspace; do not
commit source data, identity-bearing test output or notebook exports.

## Windows GREEN acceptance (25 December 2026)

Reported terminal output for commit `dbe06e9`:

- Full suite: 326 passed in 1883.38 seconds; 95% package line coverage.
- SQL reporting module: 96% line coverage (45 statements, 2 uncovered).
- Private regression: 17 passed in 126.55 seconds; independently verified
  all four business-report group distributions and exact profit values.
- Ruff passed; GitHub Actions passed as reported by the user.

The GREEN milestone is accepted locally. The new read-only cloud adapter and
notebook are a subsequent increment; see [SQL cloud runbook](sql_cloud_runbook.md).
AC-09 cloud acceptance remains pending until actual Databricks results
and a matching repeat-run fingerprint are recorded.

## SQL closeout — 25 December 2026

Managed SQL reporting acceptance completed at b413efb. Both Databricks runs passed eight gates, all four report fingerprints matched, and the same Gold/Silver/Bronze run IDs were reported. CI passed as reported. See [SQL cloud acceptance](sql_cloud_acceptance.md) for the exact observed controls and limitations. Previous cloud-pending statements are historical.
