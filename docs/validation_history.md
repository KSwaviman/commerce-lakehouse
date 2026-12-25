# Validation evidence

> Current status: Final hardening: RED 41c19cb (12 failed as intended), GREEN c529ba7 (54 targeted passed, 17 private regression passed, Ruff passed). Full Linux unit test run on the hardened source snapshot: 369 passed, 96% coverage (911 statements, 40 missed), 292.78 seconds; one environment-plugin deprecation warning. Two hardened job runs succeeded; all eight business fingerprints matched across four complete executions. CI at cfa27d3: 369 passed, 96% coverage, 136.30 seconds. See [final acceptance](final_acceptance.md) for exact evidence and remaining release conditions.

The Git history records source and test changes; CI runs record execution against
a commit. This file summarizes selected significant checkpoints. It is not a
replacement for the full pytest JUnit and coverage artifacts.

## Verified local milestones (24 December 2026)

| Milestone | Environment | Result | Evidence |
|---|---|---|---|
| RED ingestion contracts | Windows / local Spark | 13 passed; 22 intentionally failed with unimplemented ingestion | Local terminal results, original tests in Git history |
| GREEN ingestion | Windows / local Spark | 59 unit passed, 94% line coverage, Ruff passed | Local terminal output; commit `686bff8` |
| Private source regression | Windows / local Spark | 3 passed, CSV and JSON field preservation and exact profit total | Local terminal output; commit `686bff8` |
| Cloud runner unit checks | Linux / local Spark 4.2.0 | 80 unit passed, 92% line coverage, Ruff passed | Local author-side execution; Windows rerun and CI pending |
| Native Excel / Delta cloud integration | Databricks | Pending | Execute runbook and record actual run IDs |

The earlier RED terminal results were not captured as JUnit artifacts at the time.
They must not be represented as historical CI reports or retroactively reconstructed.

## Automated evidence

The CI workflow runs the synthetic unit suite and Ruff on push and pull request.
JUnit XML records case-level execution; coverage XML and HTML show code coverage.
Artifacts are linked to the Git commit and workflow attempt and retained for
90 days subject to repository policy. Failed tests still upload available
reports. Workflow execution must be inspected after pushing; configuring the
workflow does not mean it has run or passed.

Cloud integration is independently verified by the Bronze validation notebook.
Data processing audit is stored in Unity Catalog, separately from software-test
evidence. Record successful and unsuccessful run IDs as appropriate in the
review summary; never commit raw data-bearing logs.

Branch protection (requiring the CI status before merge) is configured in GitHub,
not by the workflow itself.

## Bronze cloud acceptance - 2026-12-24

- First run: 15d0e5d9-1a8b-4d9c-b842-fce46c2709f7
- Second run: 23f4b068-516d-4591-a605-4fd1563b3196
- Cloud integration checks: 19/19 passed on both executions.
- Customer records: 793
- Product records: 1851
- Order records: 9994
- Total source records: 12638
- Exact order profit control total: 278417.03
- Repeat execution: passed without duplicate records.
- Local unit tests: 80 passed.
- Local regression tests: 3 passed.
- Unit test line coverage: 92%.
- Ruff: passed.
- GitHub Actions runs #1 and #2: successful.
- Bronze acceptance: passed.

This acceptance record supersedes the earlier pending cloud validation status.

## Gold closeout — 24 December 2026

Gold aggregation and publication accepted: all nine cloud checks passed, 8,129 groups / 9,994 order lines / 278,417.03 exact total profit. Gold fingerprint matched on repeat execution as confirmed by the user. Final supplied run IDs and detailed test evidence are in [Gold cloud acceptance](gold_cloud_acceptance.md). Prior pending statuses are historical; Task 5 is still pending.

## SQL closeout — 25 December 2026

SQL RED checkpoint 027cebe: 21 intentional failures; Ruff passed. Windows GREEN checkpoint dbe06e9: 326 unit tests and 17 private regression tests passed, 95% overall and 96% SQL module line coverage; Ruff and CI passed as reported. Cloud adapter checkpoint b413efb: 13 author-side targeted tests passed, 100% adapter line coverage; 339 total unit cases collected and CI passed as reported. Databricks reporting passed eight checks on both runs; all four fingerprints and three upstream IDs matched. See [SQL cloud acceptance](sql_cloud_acceptance.md). AC-09 is accepted. End-to-end orchestration and final acceptance remain pending.

## Orchestration closeout — 25 December 2026

Orchestration RED 8ddc535 / GREEN caee65c: 18 targeted tests passed, 97% generator line coverage, 357 total unit cases collected, CI passed as reported. Two full cloud runs passed 50 checks each and all eight business fingerprints matched. See [Orchestration cloud acceptance](orchestration_cloud_acceptance.md).
