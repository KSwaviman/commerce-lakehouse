# Final release acceptance evidence

Recorded 25 December 2026. Evidence is revision-specific; this document records supplied logs and local audit results, not an independently retrieved live cloud or GitHub session.

## Deployment and validation

| Evidence | Verified result |
|---|---|
| Hardened runtime SHA | c529ba7b1a69141d7d21bc4ab855ef46c1dd9b10 |
| RED commit | 41c19cb — 12 intentional failures |
| GREEN Windows targeted suite | 54 passed in 49.03 seconds; Ruff passed |
| GREEN Windows private regression | 17 passed in 115.52 seconds |
| Earlier complete Linux CI | commit 17403eb; 357 passed, 96% line coverage, 119 seconds; [CI evidence](https://github.com/KSwaviman/commerce-lakehouse/actions/runs/51735545715) |
| Hardened full local Linux suite (reconstructed from reviewed archive plus hardening patch) | 369 passed in 292.78 seconds; 96% line coverage (911 statements, 40 missed); Python 3.12.16; one unrelated AnyIO pytest-plugin deprecation warning |
| Hardened documentation checkpoint CI | cfa27d3: 369 passed in 136.30 seconds; 871/911 statements covered (95.61%, rounded to 96%); Python 3.12.16; HTML and XML coverage generated; workflow success reported |
| Existing job update | Git SHA verified; 8 tasks; maximum concurrency 1; pre/post task JSON equality True |

## Hardened orchestrated executions

| Job run ID | Wall-clock duration | Job state |
|---|---:|---|
| 764121442822853 | 216.991 seconds | SUCCESS |
| 39828423232477 | 235.732 seconds | SUCCESS |

Both states were supplied by Jobs CLI list-runs output after the job update. First-run notebook output separately shows 19 + 14 + 9 + 8 = 50 passing integration checks and exact source/report reconciliation. Second hardened run: Silver (14), Gold (9), SQL (8) notebook checks explicitly captured and passed; Bronze validation task succeeded per Jobs UI, but its 19 individual check lines were not separately transcribed. All eight second-run business fingerprints match the first hardened run and prior two original runs exactly.

First hardened run stage lineage:

| Stage | Publication UUID |
|---|---|
| Bronze | d5ebd15f-86f7-433c-80a6-fa1c14a88c3c |
| Silver | a06b5563-f1b0-4ef1-9f08-d9104e44e682 |
| Gold | cd86a7f3-8ffb-45af-82f8-6894f54dfdfc |

Second hardened run stage lineage (job 39828423232477):

| Stage | Publication UUID |
|---|---|
| Bronze | 7bd1ed9d-75f9-4ea5-b34f-d7e25ce5c56d |
| Silver | 7feac515-25ff-4a8b-9186-2e292356d956 |
| Gold | 0612f207-12e4-4cd3-8025-d30a71149e5b |

The publication UUIDs differ between executions, and the Silver, Gold and SQL lineage agrees within each execution. SQL reporting used the respective stage IDs and made no new table publication.

All eight business digests match exactly across both hardened runs and the [prior two-run orchestration acceptance](orchestration_cloud_acceptance.md):

| Dataset / report | SHA-256 digest |
|---|---|
| dim_customers | f8c311063e107c5e907d2ff6c3e5a6955f5b954cd981126d006578db7c80917a |
| dim_products | 92e7af501bfab45eeed5a897c2fc1fb856b792fbe6030c731e5b05fdff311251 |
| fact_orders_enriched | 727b7d31f95677530407c236260f96d9156cdb5d61b699efde8bfbecb919453b |
| agg_profit | 1a9b019770abcd505597d5e1be824ec76b47d38bd60bf14b81015b9a6f28c098 |
| profit_by_year | e07c3570cf2c1b355d23221720762152cb2afb0046db6c6a86853d6aa62c0981 |
| profit_by_year_category | 27db3412ca0ba09e81872be5bbfceb01ae12b7f71597af474f0199d22870362b |
| profit_by_customer | 47e9c489e415daadfdcf6f7539ce7104f67dc1f7ce158b95ce9addc15de722a2 |
| profit_by_customer_year | 1b2ab84797e353dc5dd9f80296fe4b567f5de1d25322d464313c225cd34833eb |

The first hardened run preserves 793 / 1,851 / 9,994 raw rows, 793 / 1,818 dimensions, 9,994 fact rows, 8,129 Gold groups and 278,417.03 profit; each of four reports reconciles. The prior original runs (96371235337062 and 2588053836098) and both hardened runs (764121442822853 and 39828423232477) succeeded and produced the same eight business digests. All four SQL report totals on the latest run were 278,417.03, with 4, 16, 793 and 2,499 groups respectively.

## Targeted repository privacy checks

The supplied 78-file archive at 17403eb had no original source files, common credential-pattern matches, private workspace URLs, or matches against checked email/phone/address values. Three source SHA-256 digests matched the committed manifest. The developer subsequently ran the two targeted local Git history scans on reachable refs: candidate file-name scan (original dataset/sensitive file patterns) and credential-pattern scan (Databricks/GitHub token and key headers). Both returned no matches.

This is bounded evidence, not a formal security audit. It does not inspect inaccessible/deleted refs, all possible secret formats, or cloud identities/permissions. Source data remains outside Git. Do not commit raw logs, credentials, notebook result exports or names.

## Release status

All five functional requirements exercised. Source admission tested with adverse synthetic scenarios and executed successfully in cloud. Functional acceptance and repeatability evidence are complete for the supplied snapshot and deployed runtime. CI at cfa27d3 passed. The versioned release remains subject to successful CI on the final release commit and merge; documentation and package-version changes do not constitute another cloud run. The independent reviewer has not yet reproduced the pipeline. No concurrent-write, multi-table atomicity, large-scale or DR SLA assertion.
