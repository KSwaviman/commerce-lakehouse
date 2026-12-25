# Task 5: SQL reporting acceptance contract (RED)

The four outputs consume an already validated Gold snapshot. Production
queries use Spark SQL via spark.sql, one SELECT/GROUP BY query per report;
the independent validation may use the PySpark DataFrame API.

| Report key | Ordered output columns | Expected snapshot rows |
|---|---|---:|
| profit_by_year | order_year, total_profit | 4 |
| profit_by_year_category | order_year, product_category, total_profit | 16 |
| profit_by_customer | customer_id, customer_name, total_profit | 793 |
| profit_by_customer_year | customer_id, order_year, customer_name, total_profit | 2,499 |

Group by customer ID, not display name. Gold guarantees a consistent name
per ID; preserve nullable names without substituting invented values. Use
ascending grouping keys for deterministic output. Sum signed DECIMAL(38,2)
profit values without additional rounding. Retain Unknown classification and
zero/negative totals. Independently verify schema, exact groups and values,
and conservation of totals. Same-total misallocation must fail validation.

The source identifier must contain either one simple identifier (local test
view) or three validated components (managed catalog.schema.table).
Reject arbitrary SQL expressions and ambiguous two-part names before calling
spark.sql. Production uses the configured Gold table name.

Expected snapshot totals are 278,417.03 in all four reports. No assumed
currency, hardcoded source rows or customer names. The cloud notebook will
check the latest Gold/Silver/Bronze lineage prior to reporting. No extra
Delta tables are required by the assessment. Keep the customer-level
output inside the authorized workspace, not committed to the public repo.

RED stubs deliberately raise NotImplementedError; the test assertions must
remain unchanged when implementing GREEN.

Author-side RED execution: local Spark 4.2.0, 21 failed in 8.14 seconds;
all 21 failures were the deliberate NotImplementedError from the RED
stub. Ruff passed. Prior 294 unit cases are unchanged. GREEN is expected
to collect 315 unit cases. No cloud result is claimed by RED.

## GREEN implementation status

The original RED checkpoint above remains historical evidence. The four
queries and independent reconciliation are implemented. See
[SQL reporting validation](sql_reporting_validation.md) for executable
validation evidence, defensive tests, and the remaining cloud gate.

## SQL closeout — 25 December 2026

Task 5 implemented and accepted using notebooks/06_sql_reporting.py. All four output grains, signed totals, and exact group/value reconciliation passed in the managed workspace twice. See [SQL cloud acceptance](sql_cloud_acceptance.md). The original RED contract is retained as historical test-first evidence.
