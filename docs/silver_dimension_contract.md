# Silver dimensions: executable design contract

## Scope

This increment specifies the customer and product dimensions before implementing
them (RED phase of TDD). The functions take Bronze PySpark DataFrames and return
Silver DataFrames. Tests use fictional input records only. No source files,
workspace credentials, table writes, or cloud infrastructure are required.
Publication, real-snapshot reconciliation, and order enrichment follow in later
increments.

## Customer dimension

- Grain: one row per normalized customer ID.
- Trim surrounding whitespace, including tabs and newlines, from projected text;
  preserve interior whitespace, case, and punctuation. Blank values become null.
- Reject a missing customer ID, duplicate normalized ID (even identical rows),
  empty required snapshot, or missing required dimension input column.
- Preserve the observed postal-code string; never reconstruct leading zeroes.
- Preserve missing customer names and countries as null, with independent
  Boolean flags. Do not invent business values or merge customers by name.
- Exclude email, phone, address and ingestion metadata from the analytical
  dimension. Bronze retains the complete authorized source.

## Product dimension

- Grain: one row per normalized product ID, with source multiplicity retained in
  `source_record_count`. Reject missing IDs, empty required snapshots, and
  missing required dimension input columns.
- Resolve each attribute independently using distinct non-null normalized
  values: zero values => null; one => that value; multiple => ambiguity.
- Conflicting category or subcategory is fatal; neither first/last selection
  nor arbitrary deduplication is acceptable.
- Conflicting name, state, or price remains null with its individual conflict
  flag. A missing value alongside one unambiguous known value is not a conflict.
- A missing resolved category or subcategory sets `classification_missing`.
- Prices use exact DECIMAL(28,9), not binary floating point. Whitespace-only
  source prices are treated as missing optional values. Nonblank prices must
  represent nonnegative fixed-point decimal text with at most nine fractional
  digits and fit the declared precision. Exponent notation, malformed values,
  negative numeric prices, overflow, and excess fractional precision are
  rejected rather than rounded or silently converted to null.
- Numerically equivalent decimal values (e.g., 5 and 5.000000000) are not a
  conflict. Results do not depend on source record order.
- Identifiers are opaque case-sensitive strings after trimming, not parsed data.

## Real-snapshot acceptance targets

These are source-profile expectations, not unit-test fixtures: 793 customers,
1,851 product source rows resolving to 1,818 product IDs, and 33 repeated
product IDs. The cloud publication and regression phases will independently
verify these counts and the documented data quality findings. In order
enrichment, unmatched product keys must not silently remove order lines and
duplicate product keys must not multiply profit.

## Failure semantics

Expected contract violations raise `DimensionQualityError`, with the offending
field (or empty-input condition) identified in the message without exposing
customer PII. Tests allow validation either at function invocation or
DataFrame materialization. Unknown runtime errors are not swallowed.

## Test progression

The RED implementation deliberately raises `NotImplementedError`. A successful
RED run means the new behavioral assertions fail for this reason, not due to
dependency, syntax, collection, or Spark initialization failures. Do not merge
the RED commit to main. The next GREEN implementation must satisfy these tests
without relaxing their assertions, and the full existing suite must stay green.
