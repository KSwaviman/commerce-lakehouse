# Architecture

## Objectives and boundaries

Deliver a reliable, repeatable batch pipeline from three supplied static source files. Provide an executable, testable implementation that can be migrated from Databricks Free Edition to an enterprise environment without changing the core transformation logic.

This is a snapshot-processing design, not a streaming or CDC system. No source extraction service, external orchestration platform, incremental merge, or cloud network infrastructure is necessary for the provided dataset. Those are future extensions, not claimed capabilities.

## Logical architecture

```mermaid
flowchart TD
    SRC["Authorized source files"] --> LAND["Managed volume<br/>commerce.landing.source_files"]
    LAND --> BC["commerce.bronze.raw_customers"]
    LAND --> BP["commerce.bronze.raw_products"]
    LAND --> BO["commerce.bronze.raw_orders"]
    BC --> DC["commerce.silver.dim_customers"]
    BP --> DP["commerce.silver.dim_products"]
    BO --> FO["commerce.silver.fact_orders_enriched"]
    DC --> FO
    DP --> FO
    FO --> AG["commerce.gold.agg_profit"]
    AG --> SQL["Four spark.sql reports"]
    BC -. run metrics .-> MON["commerce.monitoring"]
    DP -. quality exceptions .-> MON
    FO -. join and profit reconciliation .-> MON
    AG -. aggregate reconciliation .-> MON
```

## Namespace and storage

Preferred catalog: `commerce`. If Free Edition does not allow a new catalog, select the available writable catalog (e.g., `workspace`) by environment configuration and retain the same schema/table structure where permitted. Do not silently fall back to another catalog or overwrite unrelated tables.

| Layer | Object | Purpose |
|---|---|---|
| Landing | `landing.source_files` (managed volume) | Original XLSX, CSV and JSON files, unchanged |
| Bronze | `bronze.raw_customers`, `bronze.raw_products`, `bronze.raw_orders` | Source-faithful normalized column names and ingestion metadata |
| Silver | `silver.dim_customers` | One row per customer |
| Silver | `silver.dim_products` | One row per product; conflict-aware classification |
| Silver | `silver.fact_orders_enriched` | One row per valid order line, with customer and product attributes |
| Gold | `gold.agg_profit` | Profit and order-line count by year, category, subcategory, customer ID |
| Monitoring | `monitoring.pipeline_runs`, `monitoring.data_quality_results` | Planned run-level audit and validation outcomes |

Managed Delta tables are used for Bronze, Silver, Gold and monitoring. The landing volume is file storage, not a Delta table. Do not use Git, the notebook filesystem or public storage for the original source files.

## Execution and dependencies

1. Infrastructure bootstrap: validate catalog, create dedicated schemas/volume and required objects; make this repeatable. Administrative SQL DDL is permitted for environment setup, separate from requirements 1–4.
2. Bronze ingestion: resolve the three input paths, validate file/column contracts, read each format in PySpark, attach metadata, and publish raw tables.
3. Silver dimensions: normalize keys and attributes, validate customer uniqueness, collapse product classification counts deterministically, and emit quality metrics.
4. Silver orders: convert dates and financial values, validate order-line keys and domains, perform left joins against unique dimensions, then reconcile line counts and profit.
5. Gold aggregation: group the enriched orders and reconcile exact financial totals and line counts.
6. SQL reporting: issue the four required queries through `spark.sql()` against the Gold table.
7. Finalize execution audit. Report success only after mandatory checks pass.

Phases 2–5 use the PySpark DataFrame API; SQL is reserved for administrative setup and task 5 reporting. The pipeline can initially be executed notebook-by-notebook and later orchestrated as a sequential Databricks Job.

## Modularity

Notebooks should remain thin entry points. They initialize configuration, use the existing Spark session, call reusable functions, write tables and capture metrics. Avoid embedding non-testable business logic directly in notebook cells.

Planned modules: `config`, `schemas`, `ingestion`, `dimensions`, `enrichment`, `aggregation`, `data_quality`, `reconciliation`, `observability` and `exceptions`. Create modules as their features are implemented instead of populating the project with unused abstractions.

Runtime configuration must externalize catalog, schemas, source paths, target write policy and run identifiers. No Windows-specific paths, secrets or workspace IDs in transformation functions. A local input path and cloud volume path are two environment-specific values, not two separate business-logic implementations.

## Data integrity and reliability

- Use a full-snapshot overwrite for the dedicated tables. Do not append a repeated static snapshot.
- Validate source structural contracts before publishing Bronze. Validate transformed datasets before publishing each downstream stage.
- Bronze and landing retain material needed to diagnose rejected transformations. Fatal semantic violations stop the run; warning-level exceptions are represented by flags and metrics without dropping good order lines.
- Record a run identifier, source file names and checksums, start/end timestamps, stage status, counts and profit reconciliation. Avoid printing names, email addresses, phone numbers or full raw customer rows to logs.
- Overwrite is transactional **per Delta table**, not across all tables. A failure may leave a mixture of versions across stages. Fail the run explicitly, do not publish a success marker, and rerun from the unchanged input snapshot. Consumers should treat dependent outputs as valid only after a successful complete run. Serialize job executions; multi-run atomic publication is a documented future enhancement.
- Repeated executions using the same files produce the same business rows and financial results; ingestion timestamps/run IDs may change. Monitoring is append-only by run, unlike snapshot business tables.
- No silent row dropping, arbitrary duplicate selection, inferred monetary units, automatic schema evolution, or unvalidated joins.

## Performance and scalability

Use Spark built-in functions, explicit projection, typed decimals, and equi-joins; do not use Python UDFs or collect business datasets into the driver. Aggregate counts and small bounded test samples may be collected. Let Spark's optimizer choose join strategies unless measurements justify a hint. The customer and product dimensions are small in this snapshot, but don't force broadcasts for unbounded future data.

The input is only about 3.3 MB. A single multi-line JSON array is acceptable for this snapshot, but may be a poor distributed split format at scale; an upstream newline-delimited or partitioned file interface is a future improvement. Do not partition these small Delta tables solely for appearance. Profile larger workloads before adding data layout optimizations.

## Validation environments

- Local Windows: Python 3.12.10, Java 17, Apache PySpark 4.2.0, synthetic unit tests.
- Cloud: verified Python 3.12.3 and Spark 4.2.0 in Databricks Free Edition; native Excel reader API is present (actual file ingestion still to be validated).
- CI: planned Linux runner using Python 3.12 and Java 17; execute local tests and lint.
- Open-source local Delta support is not assumed for Spark 4.2.0. Execute managed Delta and Excel adapter integration tests in Databricks. The local suite validates pure transformation functions; cloud execution validates environment-specific storage and reader behavior.

## Operational constraints

Free Edition has compute quotas and does not provide a production SLA. This is a production-style engineering demonstration, not a claim of a production deployment or a service availability guarantee. Actual runtime, permissions, deployment and all test results will be recorded after verified execution.
