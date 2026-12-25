# Design decisions and assumptions

> Current status: The decisions below describe the implemented design, with approved-manifest admission added before Bronze overwrite in the hardened revision. See [architecture](architecture.md) and [production readiness](production_readiness.md).

The following decisions were adopted for implementation and are explicit so reviewers can evaluate them. Any material change should update its corresponding contract and tests.

| ID | Decision | Rationale / consequence |
|---|---|---|
| ADR-01 | Three Bronze tables, separate customer/product dimensions, one order-line fact and one aggregate Gold table. | Satisfies the five task stages. The verbal clarification supports separate enriched customer and product tables. |
| ADR-02 | Original files are the authoritative snapshot; use a managed landing volume and separate source control. | Reproducible ingestion, no sensitive source files in a public repository. |
| ADR-03 | Bronze uses source-faithful string representations and explicit header/field mapping; convert business types in Silver. | Raw fidelity and structural/semantic validation are separate; landing retains exact file bytes. |
| ADR-04 | Row ID identifies the fact grain, Customer ID identifies customers, Product ID identifies product classifications. | Repeated order IDs are legitimate. Customer IDs are opaque, not regex-constrained. |
| ADR-05 | Handle product duplicates through deterministic attribute consensus. | Category/subcategory agree, but other product values do not. Arbitrary selection or a fan-out join would misstate facts. Conflicting classifications stop the stage; ambiguous optional attributes remain NULL with flags. |
| ADR-06 | Preserve valid fact rows with missing dimension matches. | Profit is an order measure and must not vanish because a lookup is incomplete. Unknown product classification and explicit flags expose quality gaps. Missing customer name/country remain NULL. |
| ADR-07 | Customer IDs, not display names, define grouping. | Names may be null or shared across individuals. |
| ADR-08 | Use fixed-precision decimal and HALF_UP rounding on each line before aggregating. | Meets the specified two-decimal profit requirement, including negative values; exact reconciliation. |
| ADR-09 | Use Order Date year, not Ship Date or a substring of Order ID. | The source date is authoritative for profit reporting; shipping crosses year boundaries. |
| ADR-10 | Keep all order monetary measures as delivered; do not calculate price from product unit price or infer a currency. | Semantics may differ between tables, and currency was not given. |
| ADR-11 | Full-snapshot Delta overwrite with pre-write validation and run auditing; serial execution. | Fits static files. Reruns are logically idempotent, not cross-table atomic. On failure, rerun unchanged inputs; multi-table atomic publication and CDC are outside scope. |
| ADR-12 | Local PySpark unit checks; Databricks-native Excel and managed Delta integration checks. | Ensures portability of business rules without pretending standalone open-source Spark provides every Databricks feature. |
| ADR-13 | Unknown is reserved for unavailable product classification. | Clearly exposes incomplete lookup data rather than inventing a class; flag collisions with the reserved label. |
| ADR-14 | Keep customer email, phone and address only in restricted source/Bronze data. | Minimizes unnecessary personal information downstream; do not ship data or data-bearing outputs to GitHub. |
| ADR-15 | Required numeric/domain/date/key violations fail the processing stage, with raw input retained; missing optional lookup attributes are warnings. | No silent loss or substitution of financially relevant facts. |
| ADR-16 | Use an environment-selectable catalog, with commerce as the preferred namespace. | Supports differing workspace permissions without hardcoded environment IDs. |

## Clarifications to communicate at review

1. Product ID is not unique in the source. Classification-level enrichment is possible without arbitrary selection; name, state and unit-price disagreements cannot be resolved authoritatively using the supplied files.
2. Missing product references and missing customer names are retained and made observable. This prevents financial loss caused by inner joins or null/name-based grouping.
3. The Gold grain combines the four dimensions requested; SQL uses further rollups. The aggregate amount is profit, not revenue.
4. Currency/unit conventions and business-specific rules for correcting postal codes or choosing conflicting product attributes are not specified; no corrections or currency are invented.
5. Current source entries are shipped, positive-quantity order lines. The snapshot contract requires dates and positive quantities; unshipped orders, returns with negative quantities and incremental corrections would require a revised business contract.
6. Cloud use is subject to authorization of the supplied datasets and Free Edition constraints. No production deployment or SLA is implied by this design; CI and cloud execution are demonstrated.

There is no blocking ambiguity for the requested analyses given the above documented assumptions. If the data owner supplies an authoritative rule, revise the contracts and tests rather than silently replacing the chosen behavior.
