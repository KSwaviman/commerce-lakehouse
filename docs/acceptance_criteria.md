# Requirements traceability and acceptance criteria

This is the current traceability matrix; earlier stage-specific evidence remains in the historical acceptance documents. Scope: approved static snapshot on the demonstrated Databricks Free Edition runtime.

## Assessment requirements

| # | Requirement | Actual implementation | Verification |
|---|---|---|---|
| 1 | Raw tables for all three sources in PySpark | notebooks/01_bronze_ingestion.py; ingestion, source_validation, bronze_pipeline | test_ingestion.py, test_source_validation.py, test_snapshot_preflight.py, test_bronze_pipeline.py; 19 Bronze cloud checks |
| 2 | Enriched customer and product tables in PySpark | notebooks/02_silver_transformation.py; dimensions | test_dimensions_customers.py, test_dimensions_products.py; Silver dimension snapshot regression and cloud checks |
| 3 | Enriched order master with rounded profit, customer name/country, category/subcategory | notebooks/02_silver_transformation.py; orders, silver_pipeline | test_order_transformation.py, test_order_enrichment.py, test_silver_pipeline.py; exact 9,994 rows and 278,417.03 |
| 4 | Profit aggregate by year, product category, subcategory and customer in PySpark | notebooks/04_gold_aggregation.py; aggregation, gold_pipeline | test_aggregation.py, test_gold_pipeline.py; 8,129 groups, 9 Gold checks |
| 5 | Four SQL outputs using spark.sql | notebooks/06_sql_reporting.py; sql_reporting, reporting_pipeline | test_sql_reporting.py, test_sql_reporting_guards.py, test_reporting_pipeline.py; 8 cloud checks, independent source regression |

All five functional requirements were exercised on cloud. The raw and business transformations use DataFrame APIs, with administrative DDL separated and reporting using Spark SQL. Tests are segregated by responsibility and include adverse inputs. See [test strategy](test_strategy.md) and [final acceptance](final_acceptance.md).

## Acceptance gates

| Gate | Acceptance criterion | Disposition |
|---|---|---|
| AC-01 | Approved three files; checksum, size and structural validation | Passed on hardened cloud run; negative unit tests block publication |
| AC-02 | Raw field fidelity, source lineage and exact 793 / 1,851 / 9,994 rows | Passed |
| AC-03 | Unique customer_id; retain missing names | Passed, 793 rows |
| AC-04 | Unique product_id; deterministic conflict-aware classification | Passed, 1,818 rows |
| AC-05 | Preserve unique 9,994 order lines, no join fan-out | Passed |
| AC-06 | Correct financial/date types and signed two-decimal profit | Passed, 278,417.03 |
| AC-07 | Missing dimension attributes/references never lose valid lines | Passed; 204 product-missing lines, 137 missing-name lines |
| AC-08 | Exact aggregate grain and conserved sum/count | Passed, 8,129 groups |
| AC-09 | Four Spark SQL reports independently reconcile | Passed, 4 / 16 / 793 / 2,499 groups |
| AC-10 | Same snapshot rerun does not change business values | Passed; all 8 business digests exactly matched across four successful orchestrated executions (two original and two hardened) |
| AC-11 | Fatal invalid input fails; warning exceptions survive with flags | Synthetic tests passed; no deliberate destructive cloud failure injection claimed |
| AC-12 | No raw data, credentials or private outputs tracked | Targeted archive and reachable-history checks returned no matches; not a comprehensive secret scan |
| AC-13 | Local/CI and cloud checks with correct evidence | Baseline CI 357/357 at 96%; hardened 369 unit tests passed locally on Linux (96% coverage), 54 targeted and 17 private regressions passed on Windows; two hardened cloud job successes; cfa27d3 CI 369 passed, 96% coverage, 136.30 seconds; final release-commit CI required |
| AC-14 | Reviewer can reproduce with approved files and documented steps | Documented, developer executed; independent reviewer reproduction not yet observed |

## Evidence policy

No assessment result is inferred from an expected count. A workflow SUCCESS is recorded separately from a captured fingerprint comparison. Historical execution logs apply to their exact revision, not a future job update. Release readiness is for this implementation scope, not a statement of enterprise SLA or cross-table ACID guarantees.
