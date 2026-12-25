# Lakeflow Job deployment and end-to-end acceptance

> Current status: The final job uses 50 checks per observed execution: 19 Bronze, 14 Silver, 9 Gold, 8 SQL. The hardened release revision was deployed using the partial update procedure in [operational runbook](operational_runbook.md).

## Design

The repository's job-definition module renders a Jobs API create request
using Python's standard library only. The job reads a remote Git commit,
not a mutable notebook branch. Publishing the request does not run the
job. The eight notebook tasks use serverless compute (no classic cluster
settings), an ALL_SUCCESS dependency chain, one concurrent run, no queued
runs, and no automated retries. Timeouts: 30 minutes per task, two hours
for the job. The catalog is a job parameter; SQL customer-level display
is disabled by default in job output. Upstream writes and all manual
interventions must be serialized; the one-job concurrency setting does
not implement a shared distributed lock.

See Databricks official documentation:
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- https://docs.databricks.com/aws/en/jobs/git
- https://docs.databricks.com/aws/en/jobs/tasks/notebook
- https://docs.databricks.com/aws/en/jobs/run-serverless-jobs
- https://docs.databricks.com/aws/en/dev-tools/cli/install
- https://docs.databricks.com/aws/en/dev-tools/auth/oauth-u2m

Free Edition is quota-limited and serverless only. This workflow remains
sequential even if more task concurrency is available. There is no
production availability, recovery-time or performance SLA.

## Deploy (Windows PowerShell)

1. Commit and push GREEN on the feature branch; inspect CI success.
   Confirm the verified source files are already in the configured
   catalog landing volume. Stop any competing writes.
2. Install the modern Databricks CLI if unavailable:
   `winget install Databricks.DatabricksCLI --source winget --exact`.
   Restart the terminal; check `databricks version`.
3. Authenticate with OAuth to the existing workspace. Use its HTTPS
   hostname only (not an account console, URL path or query string):
   `databricks auth login --host $workspaceHost --profile commerce`.
   Confirm `databricks current-user me --profile commerce`. Never
   commit the CLI credential profile, tokens or local workspace settings.
4. From the repository root, render a fresh local request outside Git:

   ```powershell
   $sha = (git rev-parse HEAD).Trim()
   $jobFile = Join-Path $env:TEMP "commerce-lakehouse-$sha.json"
   python -m commerce_lakehouse.job_definition --git-commit $sha --catalog commerce --output $jobFile
   Get-Content $jobFile
   ```

   The renderer never overwrites an existing file. Inspect or select a
   new path if you already rendered the same commit.
5. Check that a job with this name does not already exist:

   ```powershell
   databricks jobs list --name commerce-lakehouse-commerce --profile commerce --output json
   ```

   If a matching job exists, inspect it rather than creating duplicates.
   If this is the initial deployment, create it once:

   ```powershell
   databricks jobs create --json "@$jobFile" --profile commerce --output json
   ```

   Record the returned job ID in private operational evidence. Open
   Jobs & Pipelines and inspect the eight tasks, dependency edges,
   serverless compute, Git commit, catalog, retry policy and concurrency.
   Never publish authentication material or customer-level logs.
6. From the Jobs UI, select Run now once (manual trigger). Inspect task
   status and any failure; do not run other notebooks concurrently.
   Remote Git checkout is a separate execution context, and the serverless
   working directory is not guaranteed. If the notebook cannot find its
   checked-out source root, stop and diagnose its bootstrap with the
   actual task error. Do not silently switch to an unpinned workspace
   branch to bypass this gate. If OAuth or the API is not available on
   the Free Edition account, the same Git-source job can be configured
   via the Jobs UI if supported; verify the settings before execution.

## Acceptance evidence

On success, record orchestrator job/run ID, commit, all eight task states
and observed stage lineage. Expected validation output: 19 Bronze,
14 Silver, 9 Gold and 8 SQL gates (50 per successful full run), and
published counts 793/1,851/9,994 source rows, 793 customer dimension rows,
1,818 product dimension rows, 9,994 enriched order lines, 8,129 Gold
groups, 278,417.03 exact signed profit. Report counts: 4,16,793,2499.

Required second run: after the first has fully terminated successfully
and quota allows, run again against the same committed code and source
files. Expect different Bronze/Silver/Gold publication IDs but internally
consistent lineage for each run; same business counts, profit and
Silver/Gold/SQL fingerprints. Record actual results, never fabricate run
IDs/status. A matching fingerprint on a read-only SQL rerun alone does
not prove write idempotency.

## Recovery and deployment changes

If a task fails, its downstream dependencies must not execute. Inspect
the failing task and audit logs; fix the cause and start a complete
fresh snapshot run after reviewing any partial publication. Do not
blindly retry or repair an isolated downstream task following a write
failure. No delete or truncate operation is required for normal recovery.
If quota is exhausted, resume after quota resets rather than altering
the controls. A real failure experiment against the accepted catalog is
not required; use synthetic unit failure cases or a separate disposable
catalog if later authorized.

A future merged revision is deployed by explicitly updating the existing
job's Git commit and comparing settings, not by creating an additional
job or changing the user's Git folder. Document the deployed commit
with end-to-end evidence before final project acceptance.

## Orchestration closeout — 25 December 2026

Actual final gate count is 50 per run (19 Bronze, 14 Silver, 9 Gold, 8 SQL), superseding the earlier estimate of 47. Both executions succeeded and all eight fingerprints matched. See [Orchestration cloud acceptance](orchestration_cloud_acceptance.md).
