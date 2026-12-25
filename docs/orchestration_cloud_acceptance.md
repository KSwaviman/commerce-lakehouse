# End-to-end orchestration cloud acceptance

## Decision

**Accepted for the supplied full snapshot on 25 December 2026.** Both
orchestrated executions passed all eight notebook tasks and all 50
reported validation checks. All eight business-content fingerprints
matched exactly; the three publication run IDs changed between runs and
the lineage was internally consistent in each run.

The earlier 47-check estimate in the orchestration runbook is superseded:
the final Silver validator checks canonical string representation for
three tables in addition to its original 11 checks. The observed total
is 19 + 14 + 9 + 8 = 50 per execution, or 100 passing check executions
across two runs, not 100 distinct tests.

## Deployment and execution metadata

| Field | Value |
|---|---|
| Job | commerce-lakehouse-commerce |
| Job ID | 551653312458967 |
| Git source | GitHub repository, pinned commit |
| Executed Git commit | `caee65cb909d850e8ab079259e51c4ff090b2320` |
| First run ID | 96371235337062 |
| First duration | 230.458 seconds (3m 50s displayed) |
| Second run ID | 2588053836098 |
| Second duration | 227.727 seconds |
| Task states | 8/8 SUCCESS on both runs |
| Compute | Serverless, performance optimized |
| Trigger | Manual |
| Parallel runs | Maximum 1 for this job |
| Retry control | Explicit zero retries, timeout retry disabled, serverless auto-optimization disabled |

First-run metadata was supplied by the user through Jobs CLI output.
Second-run metadata is read from the local Jobs CLI response by the
closeout installer; it checks job identity, successful task states,
pinned source and distinct run identity. The notebook logs for both
runs were separately supplied by the user. No live cloud API access by
the author is claimed.

| Task | First execution seconds | Second execution seconds |
|---|---:|---:|
| setup | 18 | 18.000 |
| bronze_ingestion | 46 | 47.000 |
| bronze_validation | 12 | 14.000 |
| silver_transformation | 41 | 41.000 |
| silver_validation | 14 | 14.000 |
| gold_aggregation | 22 | 23.000 |
| gold_validation | 16 | 17.000 |
| sql_reporting | 35 | 34.000 |

Task execution durations exclude setup/cleanup and need not sum to total
wall-clock duration.

## Test evidence

- Orchestration RED commit `8ddc535`: 18 intentional failures in the author-side test-first execution.
- GREEN commit `caee65c`: 18 unchanged targeted tests passed; 97% job-definition module line coverage; Ruff passed.
- Total unit collection: 357 cases; user reported GitHub Actions success. Exact cumulative CI test count and coverage are not independently retrieved.
- Earlier SQL GREEN Windows checkpoint: 326 unit tests passed, 17 source regressions passed, 95% package coverage, 96% SQL module coverage.
- Cloud: 50 checks passed in each of two complete runs.

## Publication lineage

| Stage | Run 1 | Run 2 |
|---|---|---|
| Bronze | `6fa65337-b14e-4d27-8acf-1b4a7151dd7d` | `5013bb16-6565-43c3-a6a4-d2156aa6bd75` |
| Silver | `3bcdb54d-b705-4b91-bfd5-0de6869ff9ed` | `f5fdc0d0-938c-4b0c-94f4-718473fd5bfc` |
| Gold | `424cbaec-d5cc-4fc1-92a6-f572df2872cf` | `38fe77d8-e86d-48af-8e4c-056557169a12` |

Silver referenced the correct Bronze publication; Gold and SQL both
referenced the matching current Bronze and Silver publications. SQL
reporting is read-only, with no new business-table publication.

## Verified controls on both executions

| Control | Run 1 | Run 2 |
|---|---:|---:|
| Bronze customer rows | 793 | 793 |
| Bronze product rows | 1,851 | 1,851 |
| Bronze order rows | 9,994 | 9,994 |
| Silver customer dimension | 793 | 793 |
| Silver product dimension | 1,818 | 1,818 |
| Enriched order lines | 9,994 | 9,994 |
| Gold groups | 8,129 | 8,129 |
| Exact signed profit | 278,417.03 | 278,417.03 |
| Profit by year groups | 4 | 4 |
| Profit by year/category groups | 16 | 16 |
| Profit by customer groups | 793 | 793 |
| Profit by customer/year groups | 2,499 | 2,499 |
| Bronze checks | 19 | 19 |
| Silver checks | 14 | 14 |
| Gold checks | 9 | 9 |
| SQL checks | 8 | 8 |
| **Total checks** | **50** | **50** |

Every report independently reconciles to 278,417.03. No currency is assumed.

## Matched SHA-256 business-content fingerprints

| Table or report | Run 1 and Run 2 fingerprint |
|---|---|
| dim_customers | `f8c311063e107c5e907d2ff6c3e5a6955f5b954cd981126d006578db7c80917a` |
| dim_products | `92e7af501bfab45eeed5a897c2fc1fb856b792fbe6030c731e5b05fdff311251` |
| fact_orders_enriched | `727b7d31f95677530407c236260f96d9156cdb5d61b699efde8bfbecb919453b` |
| agg_profit | `1a9b019770abcd505597d5e1be824ec76b47d38bd60bf14b81015b9a6f28c098` |
| profit_by_year | `e07c3570cf2c1b355d23221720762152cb2afb0046db6c6a86853d6aa62c0981` |
| profit_by_year_category | `27db3412ca0ba09e81872be5bbfceb01ae12b7f71597af474f0199d22870362b` |
| profit_by_customer | `47e9c489e415daadfdcf6f7539ce7104f67dc1f7ce158b95ce9addc15de722a2` |
| profit_by_customer_year | `1b2ab84797e353dc5dd9f80296fe4b567f5de1d25322d464313c225cd34833eb` |

The Bronze gate additionally checked all source-field values, file
integrity, lineage and source counts/checksums in both runs. No source
records, customer names, workspace URL or authentication data appear in
this acceptance record.

## Acceptance scope and limits

AC-10 full-snapshot repeatability is accepted for this exact snapshot,
pinned revision and serialized execution. Audit metadata changes by
design. AC-13 end-to-end cloud execution evidence is accepted for this
checkpoint; final comprehensive CI artifact, repository/privacy audit
(AC-12) and reviewer reproducibility (AC-14) remain to be finalized.
This is not evidence of concurrent-writer safety, atomic multi-table
publication, real production SLA, arbitrary future source snapshots,
or a live failure-injection exercise against the accepted catalog.
The job remains pinned to the tested feature commit even after merging;
a later code revision requires an explicit job update and verification.
