# Gold publication and cloud acceptance

## Scope and prerequisites

Assessment task 4 publishes the PySpark Gold output as
`commerce.gold.agg_profit`. Use the existing Unity Catalog, managed tables,
and latest successfully validated Bronze and Silver snapshots. Do not
re-upload source data or rerun upstream stages just to publish Gold.

Run serially (no overlapping writers to Bronze, Silver or Gold). The
snapshot and target namespaces are dedicated to this project. The Gold
table is a full managed Delta overwrite, not an incremental merge. A single
Delta overwrite is atomic, but business-table and audit-table writes are
not a shared transaction. Readers must check the latest successful audit.

## Databricks run order

1. Commit and push this increment to feature/gold-aggregation.
2. In the Databricks Git folder select that branch and Pull. Do not modify
   source notebooks directly in the workspace.
3. Open `04_gold_aggregation.py`; use catalog widget `commerce` and the
   existing repo_root widget convention (blank if auto-detected). Run All.
4. Open `05_gold_validation.py` and Run All with the same catalog.
5. Record the successful run IDs and fingerprint. Repeat steps 3–4 without
   changing the source or Silver tables. The run IDs must differ but the
   fingerprint, counts, profit and upstream run IDs must be identical.
6. Confirm GitHub CI and local targeted tests before merging.

Expected console controls (not fabricated execution results):

| Measure | Expected |
|---|---:|
| Gold rows | 8,129 |
| Sum of order_line_count | 9,994 |
| Sum of total_profit | 278,417.03 |
| Unknown classification order lines | 204 |
| Unknown classification profit | 1,999.23 |
| Cloud acceptance checks | 9 |

Audit tables: `commerce.monitoring.pipeline_runs` (STARTED and terminal
status), `commerce.monitoring.gold_publications` (one successful detail
record per Gold run, with exact upstream Silver/Bronze identifiers, source
and target counts, exact decimal profit and record time).

Gold verifies the latest successful upstream runs, all three Silver
publication-detail rows, Silver terminal counts, every Silver table's
current cardinality, and exact Gold schema and data after write. The
validation notebook independently verifies the snapshot's expected annual
and Unknown-class controls and recomputes the exact expected Gold result
from Silver. Fingerprints sort per-row SHA-256 hashes, including nulls;
this collect-list method is intentionally limited to the supplied small
snapshot, after the exact count check. It is not the production publication
algorithm.

## Failure and rerun

If any gate fails, inspect the run stage and exception type in the monitoring
table. A failed attempt must not be reported as successful. Fix the
underlying cause and rerun with a new run ID. No source rows should be logged
or committed. Each target write is atomic, but a subsequent validation or
audit failure may leave a newly published table without a successful
terminal audit. This is why downstream readers must verify the latest
audit and lineage. Serial execution and managed, dedicated targets are
required; audit counts alone cannot detect same-count external changes to
Silver, and Silver rows do not embed a run ID. A future multi-writer
production design should use version-pinned snapshots and coordinated
publication; this implementation does not claim those guarantees.

## Verified predecessor evidence

- Windows GREEN Gold transformation at commit c009a43: 244 unit cases
  passed (94% package, 97% aggregation line coverage); 12 private
  regression tests passed, Ruff and GitHub Actions successful as reported
  by the user.
- Silver final cloud run 4af6d56d-cdb6-4ebb-a46e-2bc39feb74d3, Bronze
  23f4b068-516d-4591-a605-4fd1563b3196: 11 checks passed.
- Gold cloud run IDs and repeat-run comparison remain pending until actual
  execution. No missing first-run Silver fingerprint is reconstructed.

## Author-side execution

The 32 new unit cases passed with 100% Gold publication module line
coverage (Linux, Spark 4.2.0, Python 3.12, 25.40 seconds); Ruff passed.
The expected cumulative unit count is 276. Existing 244 unit tests and
12 private regression cases are unchanged. The full suite for this new
increment is to be executed by CI. The local publication tests use real
Spark DataFrames for lineage/reconciliation and mocked table writes;
actual Unity Catalog and Delta behavior requires cloud acceptance.

## Gold closeout — 24 December 2026

The recovery and Gold publication acceptance were executed, with nine passing cloud gates and a matching repeat-run fingerprint reported. See [Gold cloud acceptance](gold_cloud_acceptance.md) for the observed lineage and controls. Earlier pending entries describe the pre-run state.
