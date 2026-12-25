# SQL reporting cloud acceptance

## Decision

**AC-09 / assignment requirement 5 accepted on 25 December 2026.** Both
reported Databricks executions of `notebooks/06_sql_reporting.py` on
commit `b413efb` succeeded, with all eight integration checks passing,
all four report fingerprints matching and unchanged upstream lineage.
The user confirmed display of all four business report outputs.

This is acceptance of the five functional requirements across the
individually validated Bronze, Silver, Gold and reporting stages, not
yet final acceptance of the orchestrated end-to-end job.

## Evidence and provenance

| Checkpoint | Evidence |
|---|---|
| SQL RED, `027cebe` | 21 deliberately failing NotImplementedError cases; Ruff passed |
| SQL GREEN, `dbe06e9` | Windows: 326 unit tests passed in 1883.38 s; 95% package and 96% SQL module coverage; 17 private regressions passed in 126.55 s; Ruff and CI passed as reported |
| SQL cloud adapter, `b413efb` | Author-side: 13 new targeted tests passed in 21.64 s; 100% module line coverage; 339 total unit cases collected; CI passed as reported by user |
| Databricks cloud run 1 | 8/8 checks passed; all four reports produced |
| Databricks cloud run 2 | 8/8 checks passed; all four reports produced |
| Repeat comparison | 4/4 report fingerprints matched, all three upstream run IDs unchanged |

The author-side full collection of 339 cases is not a claim of a
339-case Windows execution or of new cumulative coverage. The CI result
is the user's observed success; no CI artifact was independently
retrieved. Both cloud outputs were supplied in the conversation. No
raw input records, customer identifiers or customer names are recorded.

## Current publication lineage

Both reporting executions used these same upstream run IDs:

| Stage | Run ID |
|---|---|
| Bronze | `23f4b068-516d-4591-a605-4fd1563b3196` |
| Silver | `ba592351-531d-400e-a8d0-49844e03b05d` |
| Gold | `c8097320-2a30-4fa1-bd6a-23575f44b1a5` |

The Gold ID shown here is the current snapshot reported by the SQL
notebook, not a new Gold write caused by SQL. Earlier Gold acceptance
records refer to their own execution checkpoints and are preserved.

Verified Gold input: **8,129 groups**, **9,994 order lines**, and
**278,417.03 exact signed profit**.

## Observed report controls and repeat evidence

| Report | Rows on both executions | Exact profit on both executions | Repeat |
|---|---:|---:|---|
| profit_by_year | 4 | 278,417.03 | Match |
| profit_by_year_category | 16 | 278,417.03 | Match |
| profit_by_customer | 793 | 278,417.03 | Match |
| profit_by_customer_year | 2,499 | 278,417.03 | Match |

Identical SHA-256 report business-content fingerprints observed on both
executions:

| Report | Fingerprint on run 1 and run 2 |
|---|---|
| profit_by_year | `e07c3570cf2c1b355d23221720762152cb2afb0046db6c6a86853d6aa62c0981` |
| profit_by_year_category | `27db3412ca0ba09e81872be5bbfceb01ae12b7f71597af474f0199d22870362b` |
| profit_by_customer | `47e9c489e415daadfdcf6f7539ce7104f67dc1f7ce158b95ce9addc15de722a2` |
| profit_by_customer_year | `1b2ab84797e353dc5dd9f80296fe4b567f5de1d25322d464313c225cd34833eb` |

Reporting is read-only: no new business table or pipeline audit
publication is created. The matched fingerprints demonstrate repeatable
report content on the same unchanged snapshot, not transactional
isolation or idempotency of upstream writes.

## Non-identifying business output

| Order year | Furniture | Office Supplies | Technology | Unknown | Total profit |
|---|---:|---:|---:|---:|---:|
| 2014 | -5,331.04 | 22,500.32 | 21,493.35 | 523.12 | 39,185.75 |
| 2015 | 3,027.18 | 24,519.39 | 34,943.36 | 583.16 | 63,073.09 |
| 2016 | 6,889.50 | 34,555.53 | 23,223.76 | 404.44 | 65,073.23 |
| 2017 | 3,041.54 | 44,273.12 | 63,281.79 | 488.51 | 111,084.96 |
| **Total** | **7,627.18** | **125,848.36** | **142,942.26** | **1,999.23** | **278,417.03** |

These values are exact signed decimal profits. No currency is assumed.
Losses and Unknown classification are deliberately retained. The customer
and customer-year outputs were verified but are not reproduced in this
public documentation.

## Observed gates (both executions)

1. Latest Gold, Silver and Bronze lineage and exact Gold content.
2. Gold snapshot grain, line count and exact signed profit.
3. Four report schemas, exact groups and values independently reconciled.
4. Independent annual profit control totals.
5. Profit by year: expected count and exact profit.
6. Profit by year and category: expected count and exact profit.
7. Profit by customer: expected count and exact profit.
8. Profit by customer and year: expected count and exact profit.

## Remaining scope

- AC-09 accepted; reporting-specific repeatability under AC-10 accepted.
- Retain earlier Bronze, Silver, Gold and normalization incident records.
- Full pipeline orchestration and a new end-to-end execution with verified
  lineage and repeatability remain pending.
- Final repository/privacy audit, documentation and reviewer reproducibility
  acceptance (AC-12–14) remain pending.
- Exclusive upstream writers and serialized stage execution remain
  required. This project does not claim a multi-writer or production SLA.
