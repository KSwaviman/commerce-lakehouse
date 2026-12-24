# Cloud integration incident: residual customer-name whitespace

## Incident and evidence

Gold cloud publication at commit `2b5100d` raised
`AggregationQualityError: invalid fact fields: customer_name` before a
successful business publication. The preceding 276-unit-case CI run had
passed as reported by the user. Local data regression also passed earlier.
The existing Gold validation correctly rejected the input.

Read-only diagnostics on the actual Databricks tables returned:

| Table | Rows | NULL names | Blank names | Non-normalized names |
|---|---:|---:|---:|---:|
| Bronze customers | 793 | 8 | 0 | 11 |
| Silver customers | 793 | 8 | 0 | 7 |
| Silver order fact | 9,994 | 137 | 0 | 76 |

The source workbook contains exactly seven names with multiple leading
ASCII spaces, consistent with the observed number of violations. The
actual cause of the runtime discrepancy has not been isolated to a specific
Spark engine or optimizer; do not claim a confirmed Databricks bug.

The user then tested the corrective expression directly on the Databricks
Silver customer table: regex changes = 7, native trim changes = 7, combined
changes = 7, remaining violations after combined trim = 0.

## Corrective changes

- Shared `text_normalization.py`: native trim before and after the existing
  Unicode-aware regex; retain interior characters and convert blank values to
  NULL. Preserve nullable missing names and never alter business keys beyond
  the existing boundary normalization contract.
- Silver dimensions and orders use the same utility instead of duplicating
  the regex. Gold validates against the same canonical representation, and
  independently detects whitespace at either boundary. Gold does not silently
  repair its input.
- Silver pre-publication checks count rows with noncanonical string fields,
  and post-publication checks verify the actual persisted tables as well.
  Nullable fields are permitted; existing required-null checks remain intact.
- Silver acceptance notebook now includes three additional canonical-text
  checks (one per persisted target).
- Synthetic tests cover long runs of leading/trailing whitespace, mixed
  Unicode whitespace, null and blank values, interior whitespace, idempotency,
  Gold rejection of residual whitespace, and Silver pre-/post-write rejection.
  The previous local Spark runtime already passed regex-only cases; these
  tests enforce the desired contract, but cannot independently reproduce the
  cloud-specific discrepancy. Cloud rerun is the decisive verification.

## Recovery runbook

Commit and push on feature/gold-aggregation, wait for CI, pull that branch
in the Databricks Git folder. Do not edit tables manually or rerun Bronze.

1. Run 02_silver_transformation.py: new Silver run based on existing Bronze.
2. Run 03_silver_validation.py: expect 14 passing checks, 793 customers,
   1,818 products and 9,994 fact rows, no residual text violations.
   Silver fingerprints may change after correcting the content.
3. Run 04_gold_aggregation.py and 05_gold_validation.py: expect 8,129
   groups, 9,994 order lines, 278,417.03 exact profit and nine checks.
4. Repeat the two Gold notebooks with upstream unchanged. New Gold run ID,
   same upstream IDs, counts, profit and fingerprint.
5. Record actual run outputs. Keep the failed run audit as historical
   evidence; do not delete it or report a successful cloud fix prematurely.

Serial processing and the dedicated managed target namespace are required
as described in the Gold cloud runbook.

## Author-side patch verification

- 214 affected local Spark unit tests passed in 133.79 seconds, including
  all 18 added cases; the new normalization module has 100% line coverage
  in this targeted run. Full repository collection is 294 unit cases;
  complete CI remains pending after push.
- All 12 private source regression tests passed in 42.88 seconds, including
  exact group values and financial controls. Ruff passed.
- The unrelated pytest plugin deprecation warning did not fail tests.
- Databricks repair execution remains pending; local tests do not prove
  that the cloud runtime discrepancy is resolved.

## Gold closeout — 24 December 2026

Status: resolved in the reported cloud recovery sequence. Corrected Silver run ba592351-531d-400e-a8d0-49844e03b05d references unchanged Bronze run 23f4b068-516d-4591-a605-4fd1563b3196. Gold passed all nine integration gates and the repeat fingerprint matched. See [Gold cloud acceptance](gold_cloud_acceptance.md). Retain the original failure audit and the uncertainty about the exact runtime cause.
