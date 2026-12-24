# Silver enriched order fact: implementation and validation

## Change and TDD evidence

- User-reported RED checkpoint: commit `2bc5cfb` on
  `feature/silver-transformation`, 70 intentional NotImplementedError
  failures on Windows, Ruff passed, and push succeeded.
- The 70 executable RED cases remain unchanged in this increment.
- The GREEN implementation exposes the existing normalization, enrichment
  and composition functions in `commerce_lakehouse.orders`.

## Implementation notes

1. Validate exact consumed names and data types before projection, including
   case-ambiguous column resolution.
2. Convert the eleven Bronze strings with native Spark Column expressions.
   Integer/decimal lexical checks precede safe casts; strict day-first date
   shape and ISO DATE conversion avoid locale guessing or timestamp zones.
3. Profit uses DECIMAL(28,9) staging, HALF_UP rounding and a safe final
   DECIMAL(20,2) conversion. Reject invalid fields or overflow. A single
   aggregate quality summary checks required values, chronology and numeric
   row-ID uniqueness; no original values enter exception messages.
4. Validate normalized dimension key uniqueness and mandatory nonempty lookups
   before joining, then perform two many-to-one left joins. Preserve each
   original order-line key and financial value. Lookup markers distinguish
   missing references from matched records with missing attributes.
5. Missing classification attributes become Unknown independently and flags
   indicate missingness. The reserved exact normalized classification literal
   is rejected to avoid collision with the missing-data bucket. All
   transformations use PySpark, not business SQL or Python UDFs.

The composition entry point `build_order_fact` is the supported pipeline
entry point. `enrich_order_lines` expects validated typed orders from
`normalize_order_lines`; it checks consumed types but does not repeat the
order value/grain validation. Inputs must remain stable between validation and
materialization. Spark chooses the physical join strategy; there is no forced
broadcast or arbitrary repartitioning.

## Independent source reconciliation

The regression suite is deliberately outside normal synthetic CI and reads the
three authorized private files only when COMMERCE_SOURCE_ROOT is set.
Install the optional test dependency first:

    python -m pip install -r requirements-regression.txt
    python -m pytest tests/regression -v

The local workbook fixture adapter uses openpyxl strictly in the test suite.
It does not replace the production native Databricks Excel reader, and only
projects fields needed for the customer dimension. The JSON/CSV Bronze
readers and actual dimension/fact transformations are used. Independently,
the test oracle reads the original files with Python JSON/CSV/workbook
and uses Decimal and Python calendar dates. It compares all 21 columns for
every fact row privately without printing names, IDs or other raw records
on failures. The snapshot aggregate checks independently verify:

| Control | Expected |
|---|---:|
| Order lines / unique row IDs | 9,994 / 9,994 |
| Distinct order IDs | 5,009 |
| Exact total profit | 278,417.03 |
| Unmatched product order lines / IDs | 204 / 44 |
| Unmatched product line profit | 1,999.23 |
| Unmatched customer order lines | 0 |
| Missing customer-name order lines | 137 |
| Negative-profit order lines | 1,870 |
| Zero-profit order lines | 82 |

Annual profit and row counts are checked against the independent source
benchmarks documented in [data_quality_findings.md](data_quality_findings.md).

## Boundary of this increment

The pure transformations and private local regression do not write any tables.
Native Excel ingestion, managed Delta publication, audit, repeated execution
and source-to-target reconciliation on the cloud remain integration acceptance
gates. The branch must remain unmerged until Silver cloud integration passes.

Windows and CI results should be recorded only after executing this increment
in those environments. No private source files, notebook exports containing
PII, or credentials should be committed.

## Author-side GREEN execution evidence

Local Linux Spark 4.2.0: 195 unit tests passed in 88.97 seconds, with 100%
order module line coverage and 94% total package line coverage. Nine private
snapshot regression tests passed in 39.22 seconds, including exact per-line
fact comparison, join cardinality, quality flags and the annual control totals.
Ruff passed. The RED order tests were compared byte-for-byte and unchanged.
A pre-existing pytest plugin deprecation warning appeared without test
failures. The Windows and GitHub Actions GREEN results are pending verification.
