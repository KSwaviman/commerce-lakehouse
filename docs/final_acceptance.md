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
| Hardened full CI | Rerun reported, exact final CI pass count and coverage not yet supplied |
| Existing job update | Git SHA verified; 8 tasks; maximum concurrency 1; pre/post task JSON equality True |

## Hardened orchestrated executions

| Job run ID | Wall-clock duration | Job state |
|---|---:|---|
| 764121442822853 | 216.991 seconds | SUCCESS |
| 39828423232477 | 235.732 seconds | SUCCESS |

Both states were supplied by Jobs CLI list-runs output after the job update. First-run notebook output separately shows 19 + 14 + 9 + 8 = 50 passing integration checks and exact source/report reconciliation. Second-run notebook details were not supplied; SUCCESS is corroboration that the configured dependency-controlled job completed, not a separately transcribed 50-check/fingerprint log.

First hardened run stage lineage:

| Stage | Publication UUID |
|---|---|
| Bronze | d5ebd15f-86f7-433c-80a6-fa1c14a88c3c |
| Silver | a06b5563-f1b0-4ef1-9f08-d9104e44e682 |
| Gold | cd86a7f3-8ffb-45af-82f8-6894f54dfdfc |

SQL reporting used these same stage IDs and made no new table publication.

All eight first-hardened-run business digests match those in the [prior two-run orchestration acceptance](orchestration_cloud_acceptance.md):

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

The first hardened run preserves 793 / 1,851 / 9,994 raw rows, 793 / 1,818 dimensions, 9,994 fact rows, 8,129 Gold groups and 278,417.03 profit; each of four reports reconciles. Prior original orchestration runs supplied matching digests on two complete executions; hardened second digest verification remains to be recorded.

## Targeted repository privacy checks

The supplied 78-file archive at 17403eb had no original source files, common credential-pattern matches, private workspace URLs, or matches against checked email/phone/address values. Three source SHA-256 digests matched the committed manifest. The developer subsequently ran the two targeted local Git history scans on reachable refs: candidate file-name scan (original dataset/sensitive file patterns) and credential-pattern scan (Databricks/GitHub token and key headers). Both returned no matches.

This is bounded evidence, not a formal security audit. It does not inspect inaccessible/deleted refs, all possible secret formats, or cloud identities/permissions. Source data remains outside Git. Do not commit raw logs, credentials, notebook result exports or names.

## Release status

All five functional requirements exercised. Source admission tested with adverse synthetic scenarios and executed successfully in cloud. Final release approval is conditional on exact CI pass evidence for the release revision and (for an explicit hardened repeatability claim) second-run fingerprint capture. The independent reviewer has not yet reproduced the pipeline. No concurrent-write, multi-table atomicity, large-scale or DR SLA assertion.
