# Orchestration contract (test-first RED)

The five functional requirements have passed individual Databricks
acceptance. Orchestration extends the assessment with a single Lakeflow
Job that runs the same validated notebooks, with no change to their
business transformation algorithms.

## Required directed acyclic graph

| Task | Notebook | Depends on |
|---|---|---|
| setup | 00_setup.py | none |
| bronze_ingestion | 01_bronze_ingestion.py | setup |
| bronze_validation | 01_bronze_validation.py | bronze_ingestion |
| silver_transformation | 02_silver_transformation.py | bronze_validation |
| silver_validation | 03_silver_validation.py | silver_transformation |
| gold_aggregation | 04_gold_aggregation.py | silver_validation |
| gold_validation | 05_gold_validation.py | gold_aggregation |
| sql_reporting | 06_sql_reporting.py | gold_validation |

Every downstream task requires upstream success. The job has no
schedule; run it manually until accepted. Use one active run per job,
no queued runs, no automatic retry (including serverless auto-optimization)
and bounded per-task and overall timeouts. A multi-table write is not
transactional, and these job settings do not prevent other jobs or
interactive writers from mutating shared tables.

Use the remote Git repository with a full, pushed commit SHA so the
run can be identified and reproduced. Generate a credential-free Jobs
API request from version-controlled Python. Parameterize the catalog;
remote checkout notebook discovery uses the existing repository-relative
bootstrap, with cloud compatibility to be verified. Suppress
customer-level displays during job runs while still validating all
customer groups and profit values. No secrets, source data or user
workspace URLs are stored in the job generator.

The RED stub intentionally raises NotImplementedError. Author-side:
18 intentional failures (0.15 seconds). The original assertions must
remain unchanged in GREEN. Final end-to-end acceptance is pending.

## GREEN checkpoint

Author-side: the 18 unchanged tests passed in 0.07 seconds; 97% line
coverage of the job-definition module (only its standalone entrypoint
uncovered in that coverage invocation). Ruff passed. The full unit
collection now has 357 cases. See the orchestration runbook for cloud
deployment and acceptance; no job has been deployed by this local test.

## Orchestration closeout — 25 December 2026

The eight-task job deployed and succeeded twice at caee65c; all eight business fingerprints matched, with fresh consistent publication lineage. The 50 checks per run and exact evidence are recorded in [Orchestration cloud acceptance](orchestration_cloud_acceptance.md).
