# Implemented architecture

## Data and execution planes

The system processes a single authorized full snapshot. It separates landing storage, Bronze source fidelity, Silver business contracts, Gold aggregates and read-only SQL results. The default writable catalog is `commerce`; the same namespace configuration applies across tasks.

```mermaid
flowchart LR
    X["Customer.xlsx"] --> L["landing.source_files"]
    P["Products.csv"] --> L
    O["Orders.json"] --> L
    L --> A["Approved manifest<br/>Before publication"]
    A --> BC["bronze.raw_customers"]
    A --> BP["bronze.raw_products"]
    A --> BO["bronze.raw_orders"]
    BC --> C["silver.dim_customers"]
    BP --> D["silver.dim_products"]
    BO --> F["silver.fact_orders_enriched"]
    C --> F
    D --> F
    F --> G["gold.agg_profit"]
    G --> R["Four SQL reports"]
```

| Layer | Managed object | Grain / count for approved input |
|---|---|---|
| Landing | landing.source_files (volume) | 3 unchanged files |
| Bronze | bronze.raw_customers | all 793 source records |
| Bronze | bronze.raw_products | all 1,851 source records |
| Bronze | bronze.raw_orders | all 9,994 source records |
| Silver | silver.dim_customers | customer_id; 793 |
| Silver | silver.dim_products | product_id; 1,818 |
| Silver | silver.fact_orders_enriched | row_id; 9,994 |
| Gold | gold.agg_profit | year/category/subcategory/customer_id; 8,129 |
| Reporting | four read-only result DataFrames | 4 / 16 / 793 / 2,499 groups |

## Orchestration and quality gates

| Order | Notebook | Business role |
|---:|---|---|
| 1 | 00_setup.py | Provision catalog, schemas and landing volume |
| 2 | 01_bronze_ingestion.py | Approved manifest admission; source reads, lineage and Delta writes |
| 3 | 01_bronze_validation.py | 19 snapshot checks |
| 4 | 02_silver_transformation.py | Canonical customer/product dimensions, fact typing and safe enrichment |
| 5 | 03_silver_validation.py | 14 snapshot checks |
| 6 | 04_gold_aggregation.py | Exact signed profit and line-count aggregation |
| 7 | 05_gold_validation.py | 9 snapshot checks |
| 8 | 06_sql_reporting.py | Four SQL reports and 8 checks |

All tasks use serverless compute, remote Git checkout and ALL_SUCCESS dependencies. Maximum one active run per job, no queue, zero retries, 30-minute task timeouts and two-hour overall timeout. These are configured bounds, not measured SLAs. Git checkout is pinned to a full SHA. Updating the job does not require creating a duplicate or switching the workspace Git folder.

## Reusable modules and separation of concerns

| Module | Responsibility |
|---|---|
| config, schemas, bootstrap | Validated naming, explicit source mapping, administrative catalog setup |
| source_validation, ingestion | SHA-256, approved manifest, structural file checks, Spark readers |
| bronze_pipeline | Pre-write source and target checks, overwrite and audit |
| text_normalization, dimensions, orders | Deterministic typing, boundary cleanup, dimension consensus and cardinality-safe joins |
| silver_pipeline | Audited publication and exact read-back comparison |
| aggregation, gold_pipeline | Financial aggregation, lineage gating and reconciliation |
| sql_reporting, reporting_pipeline | Spark SQL results and independent DataFrame reconciliation |
| job_definition | Pure Python renderer of Git-pinned Jobs create request |

Notebooks bind the existing Spark session and widgets to reusable functions. No second Spark JVM is created in cloud. Unit tests use synthetic local Spark fixtures; native Excel and managed storage are exercised on Databricks.

## Operational lineage

```mermaid
flowchart TD
    B["Bronze run ID"] --> F["monitoring.ingestion_files"]
    B --> S["Silver run ID"]
    S --> SP["monitoring.silver_publications"]
    S --> G["Gold run ID"]
    G --> GP["monitoring.gold_publications"]
    B --> R["monitoring.pipeline_runs"]
    S --> R
    G --> R
    G --> Q["Read-only SQL validates latest lineage"]
```

Audits contain operational counts, filenames, digests, timestamps, run IDs and status, not business rows. A STARTED event without valid terminal success is not a completed run. Each stage checks upstream lineage; Gold/SQL verify values against derived controls. DataFrames and tables are deliberately reconciled rather than treating successful Spark writes as correctness.

## Publication semantics and boundaries

Every managed-table overwrite is atomic individually, not across multiple tables or stages. The job's concurrency control is only job-local; manual and independent writers must be excluded. On a failed or interrupted stage, do not consume mixed/stale publications. Repair the cause, then rerun the complete job against unchanged approved inputs. Source admission checks bytes before writes and again after preparation; this does not lock files.

The JSON array structural reader is capped at 64 MiB. Exact multiset reconciliation and bounded fingerprint checks are appropriate for this assessment-sized snapshot; no larger-scale or SLA result is asserted. See [production readiness](production_readiness.md) and the [operational runbook](operational_runbook.md).
