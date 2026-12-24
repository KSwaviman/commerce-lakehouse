# Gold profit aggregation: executable contract

## Assessment requirement 4

Implement the aggregation with the PySpark DataFrame API, consuming the
validated Silver fact, not the raw order files. Publish one row per unique
combination of order year, product category, product subcategory and customer
ID in `gold.agg_profit`. Profit is a signed already-rounded value from Silver;
never recompute from price or quantity, apply additional rounding, discard
losses, or filter out Unknown classifications.

The seven ordered output columns and exact data types are defined in section
7 of [data_contracts.md](data_contracts.md). Profit sum is DECIMAL(38,2);
order-line count is BIGINT. Both counts and total profit must reconcile to
the source fact. No currency is assumed.

## Data quality policy

- Required consumed columns must exist with their original names and exact
  types. Reject ambiguous case-equivalent column names.
- Fact row IDs must be unique positive BIGINT values, even across different
  aggregation groups. An empty fact is a failure.
- Year is an integer in the supported calendar range 1–9999. Required
  classification and customer keys must be non-null, nonblank, and already
  normalized (no boundary whitespace). Unknown classifications are valid
  Silver reporting labels and must be preserved.
- Customer display name is an attribute, not a grouping key. Distinct
  customer IDs with the same or missing names remain separate. A name may
  be null, but blank or non-normalized names indicate an invalid Silver
  input. A customer ID must have one consistent name across all groups,
  including consistency of nullness. A mix of null and known or different
  names for the same ID is a hard failure for review; no arbitrary name
  selection. This explicitly enforces the Silver functional dependency.
- Reject missing profit and wrong financial types. Use decimal sums wide
  enough to retain exact cents, fail on overflow, and do not use a floating
  point or binary rounding intermediate.
- Do not expose customer names or row-level values in operational exceptions.
- The pure transformation assumes stable input and performs no table
  writes. Audit, Delta publication and repeat-run acceptance are separate
  responsibilities of the later cloud increment.

## Snapshot regression targets

The supplied immutable snapshot is expected to yield 8,129 unique Gold
groups, with a summed order_line_count of 9,994 and exact signed total profit
of 278,417.03. These numbers are independent regression targets, not
hardcoded transformation rules. Four SQL reports (requirement 5) will be
developed after the aggregation: year, year/category, customer, customer/year.

## Prior cloud acceptance

The user reported that Silver transformation and validation were executed
twice. The final run `4af6d56d-cdb6-4ebb-a46e-2bc39feb74d3` against Bronze
run `23f4b068-516d-4591-a605-4fd1563b3196` returned 11 passing acceptance
checks. Comparison of the two executions' fingerprints is to be recorded
from actual outputs in validation_history.md; no missing first-run values
are reconstructed.

## RED phase

This increment contains executable synthetic tests and an intentionally
unimplemented function. A valid RED run fails only with NotImplementedError.
Do not merge a failing RED commit into main. GREEN must satisfy these tests
without weakening their assertions.

Author-side execution under local Spark 4.2.0 verified that all 29 new tests
failed solely with the deliberate NotImplementedError; Ruff passed. The
215 previous unit cases are unchanged, for a cumulative 244 cases.
