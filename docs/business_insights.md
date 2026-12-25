# Business insights and data-quality impact

The supplied snapshot covers orders dated 2014–2017. All monetary amounts are expressed in the source's unspecified profit units, not assumed currency. The four SQL outputs reconcile independently to a signed profit of 278,417.03 across 9,994 order lines.

![Annual profit by order year](assets/annual-profit.svg)

| Year | Order lines | Profit |
|---|---:|---:|
| 2014 | 1,993 | 39,185.75 |
| 2015 | 2,102 | 63,073.09 |
| 2016 | 2,587 | 65,073.23 |
| 2017 | 3,312 | 111,084.96 |
| **Total** | **9,994** | **278,417.03** |

2017 contributed about 39.9% of the observed total profit and was the highest-profit year. This is a descriptive observation, not a forecast or evidence of improved margins (revenue/expense analysis was not requested).

![Profit by product category](assets/category-profit.svg)

| Category | Signed profit |
|---|---:|
| Technology | 142,942.26 |
| Office Supplies | 125,848.36 |
| Furniture | 7,627.18 |
| Unknown | 1,999.23 |
| **Total** | **278,417.03** |

Technology contributed approximately 51.3%, Office Supplies 45.2%. Furniture was loss-making in 2014 (-5,331.04) despite positive overall profit. Unknown is retained because dropping unmatched product references would understate profit. Investigate the missing classification with the source owner instead of reassigning it.

| Year | Furniture | Office Supplies | Technology | Unknown |
|---|---:|---:|---:|---:|
| 2014 | -5,331.04 | 22,500.32 | 21,493.35 | 523.12 |
| 2015 | 3,027.18 | 24,519.39 | 34,943.36 | 583.16 |
| 2016 | 6,889.50 | 34,555.53 | 23,223.76 | 404.44 |
| 2017 | 3,041.54 | 44,273.12 | 63,281.79 | 488.51 |

## Quality findings with business consequences

- 1,851 product rows represent 1,818 product IDs; 33 IDs repeat. Their classification agrees, but descriptive values/price can conflict. Preserve raw multiplicity, resolve only unambiguous attributes, and flag conflicts instead of inventing a last-write rule.
- Unvalidated product join: 10,337 output lines vs 9,994 actual, profit 304,017.24 vs 278,417.03. The 25,600.21 distortion is avoided by validating many-to-one lookup cardinality.
- 204 order lines reference 44 product IDs not in the product file. Preserve profit of 1,999.23 in Unknown.
- 8 customer names are missing, affecting 137 lines. Group by customer ID, not a blank or shared name. Exclude email, phone and address from analytics layers.
- 1,870 negative and 82 zero-profit lines are legitimate observed values and are conserved.
- Postal-code leading zeros cannot be reconstructed from numeric Excel cells without an authoritative rule.

## Customer reporting

The SQL outputs include 793 customer groups and 2,499 customer/year groups. Each independently conserves 278,417.03. Individual names and customer-level results are intentionally not published in this public document. Authorized reviewers may opt into customer-level notebook displays in their own workspace.

Source: [independent data profile](data_quality_findings.md), validated against the SQL output and the [final acceptance record](final_acceptance.md). No external or additional source data was used.
