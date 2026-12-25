# Acceptance criteria and requirements traceability

Status: planned; source measurements independently verified. All implementation and execution claims require evidence from actual tests or runs.

## Acceptance gates

| Gate | Acceptance criterion | Snapshot expectation |
|---|---|---|
| AC-01 | Exact authorized files identified, with source manifest and strict expected columns. | 3 inputs with expected formats and checksums |
| AC-02 | All three raw tables contain all source records and fields, plus lineage metadata. | 793 / 1,851 / 9,994 rows |
| AC-03 | Customer dimension has exactly one row per valid customer ID. Missing names retained and flagged. | 793 rows; 8 missing names |
| AC-04 | Product dimension is unique by product ID; classification is deterministic; conflicts exposed. | 1,818 rows; 33 IDs with multiple source rows |
| AC-05 | Fact has unique valid row IDs and preserves every order line across enrichment. | 9,994 rows; no fan-out |
| AC-06 | Required types, date parsing, signed profit and two-decimal rounding are correct. | Exact schema; total 278,417.03 |
| AC-07 | Missing dimensions/names do not drop order lines or profit. | 204 unmatched product lines; 44 distinct unmatched IDs; 137 missing-name lines; 0 unmatched customer lines |
| AC-08 | Gold aggregate has unique requested grain and sum/count conservation. | 8,129 groups; 9,994 order lines; 278,417.03 total |
| AC-09 | Four reports use spark.sql against Gold and reconcile independently. | 4 / 16 / 793 / 2,499 groups; each totals 278,417.03 |
| AC-10 | Identical full-snapshot rerun does not duplicate or change business outputs. | Same keys, counts and decimal totals; audit metadata may change |
| AC-11 | Critical structural/key/financial violations block a successful run; warning exceptions remain visible without loss. | Synthetic adverse inputs cover both paths |
| AC-12 | Repositories contain no original sources, credentials or personal-data notebook output. | Inspect tracked files; synthetic test fixtures only |
| AC-13 | Local/CI tests and lint execute; cloud-native readers/writers and end-to-end run independently verified. | Recorded real command outputs/exit status and cloud run results |
| AC-14 | Reviewer can reproduce the pipeline using documented configuration, authorized input files and notebook sequence. | README/runbook complete; walkthrough demonstrated |

## Requirement → planned implementation → validation

| Requirement | Planned notebook | Outputs | Tests / acceptance |
|---|---|---|---|
| 1. Create raw tables for each dataset using PySpark | notebooks/01_bronze_ingestion.py | raw_customers, raw_products, raw_orders | test_ingestion; cloud reader/storage integration; AC-01–02 |
| 2. Create enriched customer and product tables using PySpark | notebooks/02_silver_dimensions.py | dim_customers, dim_products | test_dimensions; AC-03–04 |
| 3. Enrich orders with rounded profit, customer name/country, category/subcategory using PySpark | notebooks/03_silver_orders.py | fact_orders_enriched | test_enrichment; test_data_quality; snapshot regression; AC-05–07 |
| 4. Aggregate profit by year/category/subcategory/customer using PySpark | notebooks/04_gold_aggregation.py | agg_profit | test_aggregation; profit/line count reconciliation; AC-08 |
| 5. Output four aggregations using spark.sql | notebooks/05_sql_reporting.py | yearly, yearly-category, customer, customer-year reports | test_sql_reporting; AC-09 |
| Test-driven approach and meaningful edge cases | notebooks/06_run_tests.py (cloud runner), local PyTest | test evidence and coverage | segregated unit/integration/regression/e2e; AC-10–14 |
| Repeatable environment and operations | notebooks/00_setup.py; configuration; run audit; CI workflow | catalog/schemas/volume; test and run evidence | setup validation, rerun and failure injection; AC-10–14 |

Infrastructure setup uses administrative SQL or supported catalog operations as needed, not SQL business transformations for tasks 1–4.

Refer to [source data quality findings](data_quality_findings.md) for independent annual and category benchmarks. The expected snapshot metrics belong in regression fixtures (not hardcoded in production transformation functions). The actual result table, actual test count and coverage percentage will be recorded only after execution.

## Gold closeout — 24 December 2026

Gold AC-08 accepted (8,129 groups, 9,994 order lines, 278,417.03 exact profit). Gold repeat-content comparison for AC-10 accepted on the supplied snapshot; regression and broader end-to-end gates are separately tracked. See [Gold cloud acceptance](gold_cloud_acceptance.md). Task 5 AC-09 and final project closeout remain pending.

## SQL closeout — 25 December 2026

AC-09 accepted: all four Spark SQL reports independently reconcile, with 4 / 16 / 793 / 2,499 rows respectively and 278,417.03 profit in each report. The actual reporting notebook is notebooks/06_sql_reporting.py (supersedes the planned 05 path above). Reporting repeatability under AC-10 accepted on the unchanged snapshot; whole-pipeline repeatability and AC-12–14 final acceptance remain pending. See [SQL cloud acceptance](sql_cloud_acceptance.md).

## Orchestration closeout — 25 December 2026

AC-10 full-snapshot repeatability accepted for the supplied snapshot and pinned revision; end-to-end execution component of AC-13 accepted. The orchestration job ran eight tasks twice with 50 checks per run. Final repository/privacy and reviewer reproducibility gates remain pending. See [Orchestration cloud acceptance](orchestration_cloud_acceptance.md).
