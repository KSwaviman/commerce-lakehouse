# Reviewer quick start

## 1. Obtain dependencies and inputs

Required locally: Git, Python 3.12, Java 17, a terminal (examples use Windows PowerShell). The runtime demonstration uses Databricks Free Edition with a writable Unity Catalog catalog, serverless compute, native Excel reader support, and access to GitHub. No AWS account is required for the demonstrated Free Edition setup.

Clone the repository:

```powershell
git clone https://github.com/KSwaviman/commerce-lakehouse.git
cd commerce-lakehouse
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
python -m pip check
python -m ruff check .
python -m pytest tests/unit -q --cov=commerce_lakehouse --cov-report=term-missing
```

If PowerShell blocks activation, invoke .venv/Scripts/python.exe directly or use the approved per-process execution policy. The synthetic tests need no source files and no Databricks account. For authorized snapshot regression only:

```powershell
python -m pip install -r requirements-regression.txt
$env:COMMERCE_SOURCE_ROOT = Read-Host "Absolute folder containing the original three files"
python -m pytest tests/regression -v
```

Expected snapshot regression: 17 passed. The original files are private/authorized assessment data, not bundled here; obtain them from the provider. The manifest identifies their exact bytes.

## 2. Prepare the Databricks workspace

1. Open a Free Edition workspace, connect the Git provider and add this repo as a Git folder. Switch to the intended pushed revision for setup.
2. Run every cell of notebooks/00_setup.py in the workspace. Set the catalog widget to commerce or another dedicated writable catalog. If discovery fails, use the actual workspace Git folder path in repo_root.
3. Upload Customer.xlsx, Products.csv and Orders.json unchanged into the managed volume landing.source_files through Catalog Explorer. Do not import directly as tables or place them in Git.
4. Use the same catalog for every task. Keep the source bytes immutable and exclude any other writers.

Do not install local PySpark onto serverless. The tested cloud notebook session supplies Spark and native Excel.

## 3. Execute as a Lakeflow Job (recommended)

Install the modern Databricks CLI using your supported platform method, then authenticate using your own workspace HTTPS hostname with OAuth:

```powershell
$workspaceHost = Read-Host "Workspace HTTPS hostname"
databricks auth login --host $workspaceHost --profile commerce
databricks current-user me --profile commerce
$sha = (git rev-parse HEAD).Trim() # Or use the verified hardened SHA below
$jobFile = Join-Path $env:TEMP "commerce-lakehouse-$sha.json"
python -m commerce_lakehouse.job_definition --git-commit $sha --catalog commerce --output $jobFile
databricks jobs list --name commerce-lakehouse-commerce --profile commerce --output json
```

Use the verified hardened commit c529ba7b1a69141d7d21bc4ab855ef46c1dd9b10 for exact deployed-code reproduction (it must be reachable in Git). The renderer refuses to overwrite existing JSON; choose a new temporary filename if needed. Only create a job if none already exists:

```powershell
databricks jobs create --json "@$jobFile" --profile commerce --output json
```

If using a non-default catalog, render with that catalog and use its volume consistently. For existing jobs use the update procedure in [operational_runbook.md](operational_runbook.md).

Open Jobs & Pipelines → commerce-lakehouse-commerce → Tasks. Verify the eight steps, Git commit and serialization controls, then Run now. Wait for completion and start again if quota permits. Compare the eight business fingerprints and audit lineage; do not compare volatile run IDs for equality.

## 4. Manual notebook alternative

Run all cells sequentially, with no competing scheduled jobs, using consistent catalog/repo_root widgets:

00_setup.py → 01_bronze_ingestion.py → 01_bronze_validation.py → 02_silver_transformation.py → 03_silver_validation.py → 04_gold_aggregation.py → 05_gold_validation.py → 06_sql_reporting.py.

For manual SQL reporting, only enable customer-detail displays on authorized workspace sessions. Do not export private output. The job explicitly sets show_customer_details=false.

## 5. What to evaluate

- 793 raw customers; 1,851 raw products; 9,994 raw order lines.
- 793 customer dimensions; 1,818 product dimensions; 9,994 order lines in the master.
- 8,129 Gold groups; 278,417.03 exact signed profit.
- Four Spark SQL reports with 4, 16, 793 and 2,499 groups; each totals the same profit.
- 50 validation checks on the captured full hardened run, including exact types, values, lineage and independent benchmarks.
- RED/GREEN history, local unit and private regressions, artifact-producing GitHub Actions; see [final acceptance](final_acceptance.md).
- Known restrictions: [production readiness](production_readiness.md).

A useful interview demo: show the raw vs unique product counts, demonstrate why the naive join inflates profit, run a targeted adverse input test, inspect the orchestrated job DAG, and show the four validated report summaries and evidence. Do not damage the accepted catalog to demonstrate a failure.
