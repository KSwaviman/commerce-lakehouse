# Silver dimensions: Green implementation and verification

## TDD evidence

- RED commit: `9bef5b7` on `feature/silver-transformation`.
- Windows local Spark: 80 existing unit tests passed and 45 new dimension tests
  failed with the deliberate NotImplementedError. Ruff passed.
- The original 45 RED tests are unchanged in the GREEN increment.
- CI evidence is associated with the actual commit and workflow run; inspect
  GitHub Actions rather than inferring a run result from the local logs.

## Production transformation choices

The customer dimension maintains one row for every valid normalized customer
key. It excludes email, phone, address and ingestion metadata; nullable
attributes remain nullable. Duplicate customer keys are rejected, including
identical duplicates.

The product dimension aggregates at normalized product-ID grain. To determine
whether an attribute has zero, one or multiple distinct known values, the
implementation compares its minimum and maximum. Spark ignores nulls in both
aggregates. Equal non-null extrema mean exactly one distinct known value;
unequal extrema mean ambiguity. Both extrema null mean the attribute is absent.
This avoids arbitrary first/last and avoids storing unbounded distinct-value
arrays for skewed keys. The source row count is retained.

Prices are validated lexically before accepting an exact DECIMAL(28,9)
conversion. Values that cannot be represented, exceed fractional precision,
or are negative fail the stage rather than being truncated or silently dropped.
Equivalent decimal representations are not conflicts.

All transformations use native PySpark DataFrame and Column operations. Quality
checks return small aggregate summaries to the driver; they never collect or
log source customer identities. A stable Bronze snapshot is required for the
validation and subsequent transformation actions. No concurrent Bronze overwrite
is allowed during this increment. Publication and operational audit are handled
in a later orchestration increment.

## Private source regression

Run from the repository root, with COMMERCE_SOURCE_ROOT pointing at the private
directory containing the authorized source files:

    python -m pytest tests/regression -q

These tests compare each resolved product attribute with an independent Python
CSV/Decimal oracle, verify uniqueness and source row multiplicity, and prove
that the product dimension is safe to join to the original orders.

| Control | Expected value |
|---|---:|
| Product source rows | 1,851 |
| Unique dimension products | 1,818 |
| Product keys with repeated source rows | 33 |
| Order lines after left join | 9,994 |
| Profit after left join | 278,417.03 |
| Unmatched product order lines | 204 |
| Distinct unmatched product IDs | 44 |
| Profit on unmatched product order lines | 1,999.23 |

The order join is only a regression control here, not the complete Silver fact
implementation. All source records stay private. The synthetic unit suite runs
in CI without requiring any private dataset.

## Remaining acceptance gates

1. Rerun all the unit and regression tests on the target developer machine.
2. Push GREEN to the feature branch and verify its actual CI run.
3. Add Silver fact enrichment, cloud publication, and stage-level reconciliation
   against the native Databricks Bronze tables. In particular, customer Excel
   ingestion is validated in Databricks, not with a substitute local reader.
4. Merge only after the Silver cloud acceptance and CI checks pass.

Do not claim that Silver tables have been published or that cloud validation
has passed based on this local transformation increment.

## Author-side local execution

Executed against the combined Bronze and Silver code using local Spark 4.2.0:
125 unit tests passed (72.04 s), all six private snapshot regression tests
passed (34.44 s), and Ruff passed. The original RED test files were compared
byte-for-byte and were unchanged. A pytest plugin emitted a deprecation
warning, not a failed test. The developer-machine GREEN and GitHub CI runs
remain to be recorded after execution.
