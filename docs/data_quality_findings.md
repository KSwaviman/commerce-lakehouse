# Source data quality findings

Profiling was performed independently on the three supplied files before implementation. These are measured snapshot properties and test oracles, not claims that the planned pipeline has been executed.

## Source manifest

| File | Bytes | Rows | Columns |
|---|---:|---:|---:|
| Customer.xlsx | 89,424 | 793 | 11 |
| Products.csv | 173,396 | 1,851 | 6 |
| Orders.json | 3,045,599 | 9,994 | 11 |

SHA-256 fingerprint of each unchanged source file (used to identify the exact snapshot):

| File | SHA-256 |
|---|---|
| Customer.xlsx | `5ed8043a259c82ac90c39604ec3bd95f6539fe01105b1b4934ff204835aad72e` |
| Products.csv | `b2e340e84d48b538cf8c7688f19c18074773ff8696a9bc9fa1504d4fdb0c0ab0` |
| Orders.json | `4a903c232aa5155ebd127aedd4199edb412c29bcc704027f2b8bdb241afdfc28` |

## Findings and treatment

| ID | Observation | Impact | Decision |
|---|---|---|---|
| DQ-01 | 33 product IDs occur twice: 66 rows; 1,818 distinct IDs in 1,851 records. There are no exact duplicate product rows. | 343 order lines reference duplicated IDs. Unvalidated joins cause fan-out and incorrect profits. | Enforce one row per product dimension key before joining. |
| DQ-02 | Among those 33 IDs, the number with conflicting raw attributes is: product name 32, state 29, unit price 33. Category and subcategory conflicts: 0. | No defensible canonical name, state or unit price for ambiguous values. | Preserve originals, use sole consistent normalized value or NULL plus conflict flag. Fail on conflicting classifications in future input. Conflict counts are measured before normalization. |
| DQ-03 | 204 order lines reference 44 product IDs absent from Products.csv. | Dropping them loses 1,999.23 in net profit. | Keep all order lines, flag unmatched keys, group unavailable classifications as Unknown. |
| DQ-04 | 8 missing customer names affect 137 order lines. | Joining/grouping on name can lose or conflate customers. | Preserve ID, NULL name and missing-name flag. |
| DQ-05 | 11 non-null customer names and 3 product names have leading/trailing whitespace. | Cosmetic inconsistency; could affect grouping or conflict detection. | Trim boundary whitespace; keep raw source fields unchanged in Bronze. |
| DQ-06 | 33 customer postal code values are four-digit numeric Excel cells; all 793 country values are United States. | Potential leading-zero loss in source; the original formatting cannot be established from these numeric values. | Store as text without inventing leading zeros; note source limitation. |
| DQ-07 | 3 customer IDs do not match the dominant two-uppercase-letters/five-digits regex, yet IDs join correctly. | Overly strict ID regex would incorrectly reject valid source keys. | Treat keys as opaque nonblank strings. |
| DQ-08 | 5,009 distinct order IDs across 9,994 order lines. Row ID is unique, from 1 to 9,994. Order header attributes are consistent within each repeated order ID. | Deduplicating by Order ID would lose legitimate order lines. | Use Row ID as the order-line key; repeated Order ID is expected. |
| DQ-09 | 1,870 lines have negative profit; 82 have zero profit. | Filtering non-positive profit distorts totals. | Preserve signed profit. |
| DQ-10 | Order dates range from 2014-01-03 to 2017-12-30; ship dates extend to 2018-01-05. No invalid dates or shipment-before-order detected. | Using ship year or ambiguous month/day parsing changes reported years. | Parse day/month/year explicitly and derive year from Order Date. |
| DQ-11 | Source JSON price, discount, profit have at most two fractional digits. Product unit prices have up to nine fractional digits. | Floating point and unnecessary cast/truncation can introduce precision loss. | Use decimal types and round only as specified. |
| DQ-12 | No missing customer IDs in order data, no unmatched customer foreign keys, no nonpositive quantities, no negative order prices and no discounts outside 0–1. | Baseline integrity checks; future snapshots may differ. | Validate as explicit data contracts. |
| DQ-13 | Customer file contains names, email, phone and address. | Public repository or logs could disclose personal data. | Keep source files outside Git; restrict Bronze/landing; minimize Silver/Gold fields. |

All three datasets have zero wholly identical rows in the observed snapshot. Customer ID is unique across customer source records. No quantity-based recomputation of profit is justified by the source contract.

## Financial impact of unsafe joins

| Operation | Order lines | Total profit |
|---|---:|---:|
| Original orders | 9,994 | 278,417.03 |
| Naive left join to raw products | 10,337 | 304,017.24 |
| Difference | +343 | +25,600.21 |

The naive product join overstates profit by approximately 9.19%. Correct join cardinality is a mandatory quality gate.

## Independent regression benchmarks

| Year | Order lines | Expected profit |
|---|---:|---:|
| 2014 | 1,993 | 39,185.75 |
| 2015 | 2,102 | 63,073.09 |
| 2016 | 2,587 | 65,073.23 |
| 2017 | 3,312 | 111,084.96 |
| Total | 9,994 | 278,417.03 |

| Product category | Expected profit |
|---|---:|
| Furniture | 7,627.18 |
| Office Supplies | 125,848.36 |
| Technology | 142,942.26 |
| Unknown | 1,999.23 |
| Total | 278,417.03 |

| Year | Furniture | Office Supplies | Technology | Unknown |
|---|---:|---:|---:|---:|
| 2014 | -5,331.04 | 22,500.32 | 21,493.35 | 523.12 |
| 2015 | 3,027.18 | 24,519.39 | 34,943.36 | 583.16 |
| 2016 | 6,889.50 | 34,555.53 | 23,223.76 | 404.44 |
| 2017 | 3,041.54 | 44,273.12 | 63,281.79 | 488.51 |

Gold aggregate rows: 8,129. Report group counts: year 4; year + category 16; customer 793; customer + year 2,499. Every report must reconcile to the same total profit.

These values were computed independently from raw source data using exact decimal arithmetic for profit and a unique mapping of product IDs to their consistent classifications. They are valid for the supplied checksummed snapshot and the documented Unknown policy, not for arbitrary future inputs.
