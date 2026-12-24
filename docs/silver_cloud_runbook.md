# Silver cloud deployment and acceptance

## Preconditions and evidence

The user reported GREEN order commit `f3dd787` pushed, 70 focused unit tests
passed (100% order module line coverage), nine private regression tests
passed, and Ruff passed. The combined transformation unit suite had previously
passed author-side (195 tests). Check the actual GitHub Actions run for that
commit and the publication increment; do not infer it from a push.

The existing Databricks Git folder must be on `feature/silver-transformation`
and up to date. Catalog `commerce` and the Bronze tables, schema/volume and
monitoring tables created by the Bronze run must exist. Do not rerun Bronze
while running Silver. No source file reupload or local package installation is
required in Databricks.

## Execution

1. Run new `notebooks/02_silver_transformation.py` (Run All). Keep the default
   catalog, and set repo_root only if the existing path discovery fails; use
   the same repo path as the working Bronze notebook.
2. Run `notebooks/03_silver_validation.py` (Run All). Record all aggregate
   checks, the Silver and Bronze run IDs, and the three table fingerprints.
3. With Bronze unchanged, repeat steps 1 and 2. Both successful Silver run IDs
   must differ; Bronze run ID and all three business-content fingerprints must
   be identical. Verify the reported 11 acceptance checks pass both times.
4. Confirm GitHub Actions passes and capture actual cloud evidence in
   `docs/validation_history.md` before merging the feature branch.

A single Silver publication notebook intentionally orchestrates both dimension
and fact outputs together so that all business validations and target schema
checks occur before the first write. The second notebook independently checks
the committed tables against known source-profile controls, audit events and
repeat-run fingerprints. All business processing uses PySpark; no business SQL.

## Expected snapshot controls

| Table | Rows |
|---|---:|
| commerce.silver.dim_customers | 793 |
| commerce.silver.dim_products | 1,818 |
| commerce.silver.fact_orders_enriched | 9,994 |
| Total published business records | 12,605 |

The 21-column fact retains every order line, 204 unmatched product references,
137 missing-name order lines, all losses and zero-profit lines. Exact profit is
278,417.03. Product groups preserve all 1,851 source records through
source_record_count. Expected audit contains one STARTED and one SUCCEEDED
event per successful attempt and three publication detail records carrying the
upstream Bronze run ID.

## Operations and recovery

- All existing business targets must be dedicated managed tables with the
  intended schema. The writer explicitly requests Delta.
- A new STARTED event must be written before publication. Verify the latest
  successful Bronze run and all file-audit records and row lineage.
- Validate customer/product grain, order grain, source counts and profit
  conservation before any business write. Each table is overwritten as a
  full snapshot; exact read-back schema/count/multiset equality is checked.
- `monitoring.pipeline_runs` records stage='silver' and STARTED/SUCCEEDED/FAILED.
  `monitoring.silver_publications` records target-level verified counts and
  upstream lineage. A failure logs exception class, not source rows.
- Each Delta overwrite is atomic at table level; no claim of cross-table
  transactional atomicity. If an attempt fails after one or more writes,
  retain audit evidence and rerun the entire stage after fixing the cause,
  using the same stable Bronze snapshot. Downstream consumers must not use a
  failed or incomplete stage. Never execute two runs concurrently or edit an
  input during validation/publication.
- An audit failure after a successful write is still a failed attempt until a
  complete successful rerun. Do not silently consume partially written tables.
- Fingerprints are bounded acceptance-only aggregates for the supplied small
  snapshot, not an unbounded production hashing design.

The cloud notebook acceptance checks use independently established fixed
snapshot metrics. The Python private regression additionally checks every
fact value against the original sources; the local orchestrator unit tests
check audit/lineage, failure injection, target protection and multiset
reconciliation without requiring Databricks or Delta. Real serverless
managed-table execution must still be verified by the developer. No raw
customer data or row-level output should be copied into public Git.

## Author-side unit verification

All 20 new Silver publication unit tests passed on local Spark 4.2.0, with
92% line coverage of the publication module. Ruff passed. The mock-driven
write/audit tests and real in-memory transformation checks are not a claim of
Delta or Unity Catalog integration. The previously passing 195 transformation
tests are unchanged; CI should run the combined 215-unit-test suite.
