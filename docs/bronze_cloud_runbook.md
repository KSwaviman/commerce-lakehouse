# Bronze cloud execution runbook

> Current status: Historical stage setup: native reader, storage, lineage and integration subsequently passed. Hardened Bronze admission now validates manifest sizes, hashes and row counts before any business write, plus post-write checks. See [final acceptance](final_acceptance.md).

## Scope

The pipeline uses the existing Spark session on Databricks Free Edition and
managed Unity Catalog storage. It does not start a local JVM or require installing
a second PySpark package in Databricks. No source transformations use SQL;
administrative catalog/schema/volume DDL is separate.

## Setup and execution

1. Commit and push the source to the development branch. In your Databricks
   Git folder, switch to that branch and pull. Keep the folder free of
   uncommitted changes before switching.
2. Open `notebooks/00_setup.py`. Select the preferred catalog `commerce`.
   Set `repo_root` to the absolute workspace Git folder path if auto-discovery
   fails (copy the folder's path from Workspace). Run all cells.
   If creating a new catalog is not permitted, explicitly select the existing
   writable `workspace` catalog instead. Use the same catalog in all notebooks.
3. In Catalog Explorer, open the selected catalog → landing → source_files.
   Use Upload files to a volume. Upload Customer.xlsx, Products.csv and Orders.json
   directly into the volume root, keeping their names and original bytes.
   Do not upload them into Git or create tables via the upload UI.
4. Open `notebooks/01_bronze_ingestion.py`, set the same catalog and repository
   root, and run all cells. The notebook reports a new run ID and counts only.
5. Open `notebooks/01_bronze_validation.py` with identical parameters and run all.
   This verification notebook checks source SHA-256, exact schema, cardinality,
   full field-value multiset fingerprint, run lineage, total profit and audit.
   The fingerprints are independent aggregate digests derived from the original
   source files, not individual records. JSON serialization preserves nulls and
   text, and sorted row hashes preserve duplicate multiplicity.
6. Rerun notebook 01 and then the validation notebook. Record both run IDs.
   The same rows and fingerprints must be observed, no duplicate business rows
   may accumulate, and the run IDs must differ. Monitor Databricks quota usage.

Expected snapshot counts: customers 793, products 1,851, orders 9,994.
Total 12,638. Order profit control total 278,417.03. The hardened assessment runner enforces approved counts before publication; the snapshot-specific verification notebook also enforces exact financial and field controls.

## Monitoring

`monitoring.pipeline_runs` is append-only with STARTED and terminal SUCCEEDED
or FAILED events per stage run. The rows_written field counts verified published
rows; if a write partially succeeds before a subsequent verification fails,
the run is FAILED and rows_written is not a physical-write counter.

`monitoring.ingestion_files` is append-only, with checksum, expected source
count, read-back target count, table identifier and recorded timestamp for
each verified table. Source rows are not included in audit records.

The runner validates all three source frames and existing table contracts
before writing any Bronze snapshot. It uses per-table Delta overwrite rather
than append or schema evolution. If a run fails, inspect the audit and fix the
cause, then rerun the complete stage with unchanged source inputs; do not
declare partial outputs valid. A missing terminal event indicates an interrupted
run (e.g. compute termination) and must not be interpreted as success.
Do not execute multiple Bronze jobs concurrently against the same catalog.
This is not multi-table transactional publication.

The exact field fingerprint is intentionally a bounded regression check for
the supplied small snapshot, not a generic production checksum aggregation for
unbounded data. The customer fingerprint expects the workbook's numeric cells
as numeric text, and preserves literal strings and nulls. If native Excel
inference changes a textual representation, investigate rather than weakening
the assertion. The native reader, Delta persistence and notebook execution
still require verification in Databricks.

## Security and scope

The selected schemas and raw table names must be reserved for this project.
No original files, customer rows, access tokens, account IDs, or credentials
belong in public GitHub. Do not display or commit raw customer notebook output.
Only the full-file checksums, aggregate dataset fingerprints, record counts,
operational metadata and non-sensitive synthetic test fixtures are published.
CI runs only synthetic unit tests. Private source regression and cloud
integration outputs are not uploaded automatically as public CI artifacts.
