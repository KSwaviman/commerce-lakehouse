# Changelog

## v1.0.0 — 2026-12-25

- Implemented strict PySpark ingestion of Excel, CSV and JSON, managed Delta Bronze tables and append-only audit lineage.
- Implemented deterministic customer/product dimensions, signed decimal profit, cardinality-safe order enrichment and warning-level missing references.
- Implemented year/category/subcategory/customer Gold aggregate and four independently reconciled Spark SQL reports.
- Added synthetic TDD suites, authorized-snapshot regression, cloud integration notebooks and GitHub Actions evidence artifacts.
- Added Git-pinned eight-task serverless job with explicit failure dependencies, timeout and concurrency settings.
- Hardened source admission before any Bronze business-table overwrite, with 12 new tests and a second manifest check before publication.
- Recorded two successful hardened job executions, all eight business fingerprints matching across four successful orchestration runs, and targeted privacy/history checks.
- Verified 369 unit cases locally on Linux and in CI at cfa27d3 (96% line coverage) and 17 authorized snapshot regression cases on Windows.
- Prepared architecture, traceability, reviewer and recovery documentation; enterprise limitations explicitly documented.

The pinned deployed code revision is c529ba7. The release tag is created only after final CI/review. Refer to docs/final_acceptance.md for exact evidence and release conditions.
