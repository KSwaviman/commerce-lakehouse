# Gold profit aggregation: GREEN validation

## Implementation

Requirement 4 consumes the validated Silver fact with the PySpark DataFrame
API. The result is one row per (order_year, product_category,
product_subcategory, customer_id). The six business/financial columns and
the additional order_line_count measure are defined in the Gold contract.

- Schema checks reject missing, ambiguous and incorrectly typed consumed
  columns before executing the aggregation.
- A single exact aggregate checks required fields, positive unique row IDs and
  nonempty input. A second distributed group check verifies the customer
  display-name functional dependency, including mixed null/known values.
- The aggregation keys are independent of the display name. After dependency
  validation, max(customer_name) is deterministic, including all-null groups.
- Profit is already rounded in Silver; widen to DECIMAL(38,2) before try_sum
  and reject null totals (overflow), regardless of ANSI mode. No new rounding
  or float conversion is applied.
- Every fact row contributes once, including negative and zero profit and
  unresolved classifications. The caller must supply a stable snapshot.
- Only aggregate quality indicators are returned to the driver in production.
  Validation does not collect or log source records. The function has no
  storage side effects; cloud publication, audit and reconciliation are
  implemented separately.

## TDD evidence

The user executed the RED suite on Windows and reported 29 intentional
NotImplementedError failures in 7.85 seconds, with Ruff passing. The RED
commit is `0a74663` on feature/gold-aggregation. The original 29 tests are
unchanged in GREEN.

The existing private Silver snapshot regression module has been extended with
three Gold tests that reuse the same source fixtures. The independent Python
oracle groups the original JSON, CSV and workbook-derived records using
Decimal, compares every Gold group and both measures, and checks the
following separate controls:

| Control | Expected |
|---|---:|
| Unique Gold groups | 8,129 |
| Summed order-line count | 9,994 |
| Signed profit total | 278,417.03 |
| Unknown classification order-line count | 204 |
| Unknown classification profit | 1,999.23 |

| Year | Lines | Profit |
|---|---:|---:|
| 2014 | 1,993 | 39,185.75 |
| 2015 | 2,102 | 63,073.09 |
| 2016 | 2,587 | 65,073.23 |
| 2017 | 3,312 | 111,084.96 |

The private regression is not part of public CI because the supplied
dataset is not committed. No row-level source values belong in the
repository or test failure messages. The private oracle does collect the
small supplied snapshot, unlike the production code.

## Remaining acceptance work

Run GREEN locally and in CI; do not merge until managed Delta publication,
audit and cloud integration validation pass, including a repeated execution.
Requirement 5's four Spark SQL reporting outputs are a separate increment.

## Author-side execution

Linux, Python 3.12, local Spark 4.2.0:

- 244 unit cases passed in 107.40 seconds; package line coverage 94%,
  aggregation module line coverage 97%.
- 12 private source regression cases passed in 39.61 seconds.
- Ruff passed; the 29 original Gold unit tests are byte-for-byte unchanged.
- The uncovered line is the defensive DECIMAL(38,2) overflow rejection;
  the high-magnitude exact-decimal test covers widening, not true overflow.
- A pre-existing pytest plugin deprecation warning did not fail either suite.
- Windows GREEN, GitHub Actions and Databricks Gold execution are pending.

## Gold closeout — 24 December 2026

Windows GREEN and CI passed at c009a43 (244 unit cases, 12 private regressions, Ruff); later managed Gold cloud acceptance passed all nine gates after normalization recovery. See [Gold cloud acceptance](gold_cloud_acceptance.md) for exact run evidence and the reported repeat-content comparison.
