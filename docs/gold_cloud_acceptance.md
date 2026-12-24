# Gold cloud acceptance and normalization recovery

## Status

Task 4: **Accepted in Databricks** on 24 December 2026 (reported run output).
The normalization recovery sequence completed as reported, and the user
confirmed that a repeat execution produced an identical Gold fingerprint.
This record supersedes historical pending-cloud statements in the earlier
implementation and incident documents; it does not alter past evidence.

## Publication lineage and repeat-run evidence

| Field | Verified or reported value |
|---|---|
| Gold run (detailed nine-check output supplied) | `8e846967-549e-46c0-94e3-4ee0139a169d` |
| Additional successful Gold run | `c8097320-2a30-4fa1-bd6a-23575f44b1a5` |
| Silver run (corrected snapshot in supplied Gold output) | `ba592351-531d-400e-a8d0-49844e03b05d` |
| Bronze run (unchanged in supplied Gold output) | `23f4b068-516d-4591-a605-4fd1563b3196` |
| Gold target | `commerce.gold.agg_profit` |
| SHA-256 business-content fingerprint | `1a9b019770abcd505597d5e1be824ec76b47d38bd60bf14b81015b9a6f28c098` |
| Repeat fingerprint comparison | MATCH (confirmed by user) |

The detailed console output includes one run ID and fingerprint. The
additional run ID is taken from the user's repeat-run output if supplied
when this record is installed; a missing ID is explicitly reported, never
invented. Separate run IDs identify separate attempts; the business
fingerprint, rather than run metadata, is the repeat-content check. The
comparison is reported by the user, not independently retrieved from a
cloud workspace by the author.

## Business controls

| Control | Accepted result |
|---|---:|
| Gold groups | 8,129 |
| Reconciled source order lines | 9,994 |
| Exact signed total profit | 278,417.03 |
| Unknown-classification order lines | 204 |
| Unknown-classification profit | 1,999.23 |
| Integration gates | 9/9 passed |

Annual controls used by the validation notebook:

| Order year | Order lines | Profit |
|---|---:|---:|
| 2014 | 1,993 | 39,185.75 |
| 2015 | 2,102 | 63,073.09 |
| 2016 | 2,587 | 65,073.23 |
| 2017 | 3,312 | 111,084.96 |
| **Total** | **9,994** | **278,417.03** |

No currency is inferred. All financial controls compare exact decimals.

## Supplied Databricks integration output

All nine checks returned PASS:

1. Latest Gold, Silver and Bronze lineage and detail audit.
2. Terminal row count and exact target schema/business values.
3. Exact snapshot group count.
4. Exact source order-line count.
5. Exact signed profit control total.
6. Contracted Gold projection.
7. Exact measure types.
8. Independent annual control totals.
9. Unknown classification retained.

The final run output and repeat fingerprint confirmation are evidence of
successful Gold publication and repeat-content verification for this
snapshot. The Silver recovery validation was executed as part of the
reported completed sequence; its separate console output was not supplied
with the final Gold result.

## Incident resolution

The original Gold attempt at commit `2b5100d` rejected residual
customer-name whitespace. Read-only diagnostics established seven affected
Silver customers and 76 fact lines; the proposed trim/Unicode-regex
expression reduced the observed seven residual violations to zero.
The correction centralized boundary normalization and added pre- and
post-publication Silver gates. A new Silver snapshot was built from the
unchanged Bronze snapshot. Gold then passed all nine gates, including exact
profit and line-count reconciliation; a repeat fingerprint matched.

The cloud failure is retained as historical audit evidence. The successful
rerun does not establish a particular Spark optimizer defect; the precise
cause of the runtime difference was not isolated. See
[incident_customer_name_normalization.md](incident_customer_name_normalization.md)
for diagnosis, patch verification and recovery instructions.

## Test and CI evidence

| Checkpoint | Evidence |
|---|---|
| Gold RED | Windows: 29 intentional NotImplementedError failures, commit `0a74663` |
| Gold GREEN | Windows: 244 unit cases passed; package coverage 94%; aggregation coverage 97%; 12 private regression cases passed; Ruff and CI passed, commit `c009a43` |
| Gold publication | Windows: 32 targeted unit cases passed, 100% Gold publication line coverage; Ruff and CI passed, commit `2b5100d` |
| Normalization corrective patch | Author-side Linux: 214 affected unit cases passed, including 18 additions; the new normalization module had 100% line coverage; 12 private source regression cases and Ruff passed |
| Full unit collection after correction | 294 collected (author-side); this is not a claim of a 294-case execution result |
| Cloud acceptance | Databricks: nine Gold integration gates passed; repeat fingerprint match subsequently confirmed |

The earlier coverage results apply to the respective validated commits,
not to every later revision. Before merging, confirm the latest
documentation/normalization branch CI run is successful; no synthetic
historical CI report is created. No customer records or private input
files are included in this document.

## Closure decision and open scope

- AC-08: Gold grain and exact line/profit conservation accepted.
- AC-10: Gold repeat-content comparison accepted for this snapshot;
  repeat checks on other pipeline stages remain separately evidenced.
- The Gold input-quality safeguard demonstrably rejected an invalid state;
  the correction and its acceptance are recorded, supporting AC-11.
- Task 5's four Spark SQL reports and their independent reconciliation
  are a separate increment (AC-09); not yet accepted.
- Final orchestration, repository privacy review, complete CI evidence
  and reviewer reproducibility acceptance remain part of final project
  closeout (AC-12–14).

Managed Delta writes are atomic per table, not across the business and
audit tables. The implementation still requires serialized execution,
dedicated targets and downstream verification of successful lineage.
No production SLA or multi-writer guarantee is claimed.
