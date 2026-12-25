# Operations and recovery runbook

## Before a run

- Use an authorized workspace and a dedicated writable catalog; do not reuse unrelated business tables. Ensure no other writer is active.
- Verify the three original files are uploaded unchanged to /Volumes/<catalog>/landing/source_files; never alter them while jobs execute.
- Confirm the job is pinned to a reviewed pushed Git SHA and its CI status is successful.
- Verify eight tasks, dependency chain, single concurrent run, no queue, no retries, timeouts and customer-detail reporting disabled.
- Do not add source credentials or workspace settings to source control.

Deployment for a fresh workspace: [reviewer guide](reviewer_guide.md) and [orchestration runbook](orchestration_runbook.md).

## Execute and observe

Start Run now in Jobs & Pipelines. Wait for TERMINATED/SUCCESS before any next run. Record the orchestration run ID, pinned commit, wall duration, stage UUIDs, status, validation counts and business fingerprints. The expected controls are 19 Bronze, 14 Silver, 9 Gold and 8 SQL checks; 9,994 fact rows, 8,129 Gold groups, exact profit 278,417.03.

Use Catalog Explorer to inspect schema and audit tables. Avoid exporting or printing raw customer rows. Diagnostic queries on audit tables may be run administratively in a separate notebook. SQL reporting itself is read-only.

## Incident playbook

| Symptom | Response |
|---|---|
| Missing or wrong source | Stop; obtain approved originals and confirm manifest. No business-table overwrite occurs for admission failure. |
| Bad schema or malformed values | Preserve raw sources; inspect sanitized error; obtain source correction or an approved contract revision. Do not weaken controls to get a green run. |
| Invalid dimension keys or conflicts | Investigate source owner rules; preserve facts/financial controls. Do not arbitrarily drop duplicates. |
| Failed or interrupted write | Stop downstream consumers; inspect job task status and pipeline_runs, ingestion_files, silver_publications, gold_publications. Some tables may have changed. Repair cause and rerun whole job. |
| Profit or row-count mismatch | Fail acceptance; compare source oracle, key uniqueness, join cardinality and decimal handling. |
| Workspace/serverless quota | Wait for capacity reset; do not bypass quality gates. |
| Unauthorized access or credential exposure | Restrict access, rotate exposed secrets via the owner and follow organization incident procedures; no secrets in Git. |

A STARTED run with no terminal success is incomplete. Audit rows_written counts verified publications, not necessarily physical writes on partial failure. Do not blindly repair a downstream task or truncate tables. A full rerun from unchanged inputs is the designed recovery path, not a tested disaster-recovery SLA.

## Update or roll back the existing job

Use the existing authenticated profile; select the job ID from your own workspace, not a hardcoded shared ID. Export the current config outside Git. Only change git_source to a verified commit while no run is active. Preserve settings and compare the task definitions after updating.

PowerShell:

```powershell
$jobId = Read-Host "Existing job ID"
$sha = (git rev-parse HEAD).Trim()
$before = databricks jobs get $jobId --profile commerce --output json | ConvertFrom-Json
$backup = Join-Path $env:TEMP "commerce-job-backup.json"
[IO.File]::WriteAllText($backup, ($before | ConvertTo-Json -Depth 100), [Text.UTF8Encoding]::new($false))
$payload = @{
    job_id = [long]$jobId
    new_settings = @{
        git_source = @{
            git_url = $before.settings.git_source.git_url
            git_provider = $before.settings.git_source.git_provider
            git_commit = $sha
        }
    }
}
$update = Join-Path $env:TEMP "commerce-job-update.json"
[IO.File]::WriteAllText($update, ($payload | ConvertTo-Json -Depth 10), [Text.UTF8Encoding]::new($false))
databricks api post /api/2.2/jobs/update --json "@$update" --profile commerce
$after = databricks jobs get $jobId --profile commerce --output json | ConvertFrom-Json
$after.settings.git_source
$after.settings.tasks.Count
$after.settings.max_concurrent_runs
($before.settings.tasks | ConvertTo-Json -Depth 100 -Compress) -eq ($after.settings.tasks | ConvertTo-Json -Depth 100 -Compress)
```

Before running, verify SHA, 8, 1, True respectively. Windows PowerShell's UTF-8 Set-Content can prepend a BOM; explicit UTF-8 without BOM avoids the observed CLI parse error. To roll back code, set the payload SHA to a previously accepted and reachable revision, subject to the source and schema contracts. This does not automatically roll back data; perform the complete approved snapshot run and reconcile before use. Do not deploy an older weaker revision to avoid a legitimate admission failure.

After material code changes, execute twice and compare all eight business fingerprints. Documentation-only commits do not require changing the already pinned and validated job revision.
