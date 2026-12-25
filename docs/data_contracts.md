# Source and target data contracts

> Current status: These are implemented contracts for the approved snapshot. Bronze lineage metadata is implemented; snapshot admission hashes and counts are enforced before business-table overwrites in the assessment runner.

## Contract conventions

Names use lowercase snake_case. Keys are opaque strings, trimmed at the edges where applicable; do not impose a format that is not guaranteed by the source owner. Source column names are explicitly mapped rather than guessed. Empty or whitespace-only business keys are invalid.

The input files are an immutable snapshot. The Bronze representations retain all source fields and their values as strings (using the reader's equivalent text representation for native numeric cells/tokens); unchanged input bytes remain in landing as the authoritative originals. This separates parsing and normalization from business conversion. Source column validation is strict; detect unexpected/missing fields and ambiguous mappings, do not silently drop them. Exact row counts in this document are regression targets for the supplied snapshot, not hardcoded universal production constraints.

Each Bronze row has four additional metadata columns: `_source_file STRING`, `_source_sha256 STRING`, `_run_id STRING` and `_ingested_at TIMESTAMP`. Populate them from resolved input/run context, not a filename API that may be unsupported on Spark Connect. Timestamps use UTC. Business-layer rows exclude volatile run metadata from business equality comparisons. Implementation may carry a run ID for operational lineage if useful.

## 1. Customer.xlsx → bronze.raw_customers

- File type: XLSX; worksheet `Worksheet`; header is first row.
- Observed: 793 data rows, 11 fields.
- Native Databricks Excel reader; verify sheet/header handling, column names and type conversion in cloud. A malformed or inaccessible workbook fails ingestion.

| Source field | Bronze field (STRING) | Silver rule |
|---|---|---|
| Customer ID | customer_id | Required, trim; unique |
| Customer Name | customer_name | Trim; absent becomes NULL; flag missing |
| email | email | Raw only; restricted |
| phone | phone | Raw only; restricted |
| address | address | Raw only; restricted |
| Segment | segment | Trim; nullable |
| Country | country | Trim; nullable and flagged if missing |
| City | city | Trim; nullable |
| State | state | Trim; nullable |
| Postal Code | postal_code | String; preserve observed value; do not infer missing leading zeros |
| Region | region | Trim; nullable |

## 2. Products.csv → bronze.raw_products

- File type: CSV, header row present. Preserve quoted fields, Unicode text and embedded delimiters. Use explicit column mapping and fail on structural parse errors.
- Observed: 1,851 data rows, 6 fields, 1,818 distinct product IDs.

| Source field | Bronze field (STRING) | Silver rule |
|---|---|---|
| Product ID | product_id | Required, trim; normalized dimension key |
| Category | product_category | Trim; must not conflict across same ID |
| Sub-Category | product_subcategory | Trim; must not conflict across same ID |
| Product Name | product_name | Trim; nullable on ambiguity |
| State | product_state | Trim; nullable on ambiguity |
| Price per product | price_per_product | DECIMAL(28,9), nonnegative; nullable on ambiguity |

## 3. Orders.json → bronze.raw_orders

- File type: JSON top-level array of objects. Use Spark multi-line JSON reading and explicitly validate fields and malformed records. Do not treat it as JSON Lines.
- Observed: 9,994 order lines, 11 fields. All source order fields non-null.

| Source field | Bronze field (STRING) | Silver type and rule |
|---|---|---|
| Row ID | row_id | BIGINT; required, positive, unique |
| Order ID | order_id | STRING; required; may repeat |
| Order Date | order_date | DATE; parse d/M/yyyy, no locale guessing |
| Ship Date | ship_date | DATE; parse d/M/yyyy, must not precede order date |
| Ship Mode | ship_mode | STRING; trim, required for this snapshot |
| Customer ID | customer_id | STRING; trim, required, opaque |
| Product ID | product_id | STRING; trim, required, opaque |
| Quantity | quantity | INT; required, positive integer |
| Price | price | DECIMAL(20,2); nonnegative, no source-price recomputation |
| Discount | discount | DECIMAL(18,9); range 0–1 inclusive |
| Profit | profit | DECIMAL(20,2); required, signed; HALF_UP rounding at line level |

For financial casts, validate decimal parsing and representable precision before rounding/write. Profit and price source values are supplied at two decimal places in the observed snapshot. Support additional profit fractional digits within the documented staging precision, then apply Spark `round(value, 2)` using decimal—not binary floating-point—arithmetic. Use a sufficiently wide staging decimal (e.g., DECIMAL(28,9)); reject invalid/overflow/out-of-contract inputs rather than silently substituting zero. If an incoming field exceeds supported scale, fail explicitly rather than silently truncating. Currency is not specified.

## 4. silver.dim_customers

Grain: one row per normalized `customer_id`. Expected rows: 793.

| Column | Type | Nullability / contract |
|---|---|---|
| customer_id | STRING | Non-null; unique |
| customer_name | STRING | Nullable; trim; no invented name |
| segment | STRING | Nullable |
| country | STRING | Nullable; no inferred country |
| city | STRING | Nullable |
| state | STRING | Nullable |
| postal_code | STRING | Nullable; preserve as received |
| region | STRING | Nullable |
| customer_name_missing | BOOLEAN | Non-null; true for absent/blank name |
| customer_country_missing | BOOLEAN | Non-null; true for absent/blank country |

Email, phone and address stay in the restricted Bronze/landing data, not in Silver or Gold. A duplicate customer key is a fatal data-quality violation: the supplied customer table is unique and there is no authoritative rule for resolving competing values.

## 5. silver.dim_products

Grain: one row per normalized `product_id`. Expected rows: 1,818.

| Column | Type | Nullability / contract |
|---|---|---|
| product_id | STRING | Non-null; unique |
| product_category | STRING | Nullable; unique available classification per ID |
| product_subcategory | STRING | Nullable; unique available classification per ID |
| product_name | STRING | Nullable; ambiguity becomes NULL |
| product_state | STRING | Nullable; ambiguity becomes NULL |
| price_per_product | DECIMAL(28,9) | Nullable; ambiguity becomes NULL |
| source_record_count | BIGINT | Non-null, positive |
| product_name_conflict | BOOLEAN | Non-null |
| product_state_conflict | BOOLEAN | Non-null |
| price_conflict | BOOLEAN | Non-null |
| classification_missing | BOOLEAN | Non-null; missing category or subcategory |

For each attribute, use the sole distinct non-null normalized value if exactly one exists; zero distinct values produces NULL. Multiple distinct non-null values of a non-classification attribute produce NULL and a conflict flag. Multiple values of category or subcategory for the same ID fail the dimension validation. Invalid non-null prices are fatal rather than ignored. Count source rows before collapsing. No unsorted first/last or arbitrary dropDuplicates on product ID.

## 6. silver.fact_orders_enriched

Grain: one row per `row_id`. Expected rows: 9,994.

| Column | Type | Contract |
|---|---|---|
| row_id | BIGINT | Unique, required |
| order_id | STRING | Required, nonunique |
| order_date | DATE | Required |
| ship_date | DATE | Required; not earlier than order date |
| ship_mode | STRING | Required |
| customer_id | STRING | Required; preserve original normalized key |
| product_id | STRING | Required; preserve original normalized key |
| quantity | INT | Positive |
| price | DECIMAL(20,2) | Nonnegative |
| discount | DECIMAL(18,9) | In [0,1] |
| profit | DECIMAL(20,2) | Signed; two decimals, HALF_UP |
| order_year | INT | Derived from order_date |
| customer_name | STRING | Nullable; joined from customer dimension |
| customer_country | STRING | Nullable; joined from customer dimension |
| product_category | STRING | Non-null; Unknown if unmatched/missing |
| product_subcategory | STRING | Non-null; Unknown if unmatched/missing |
| customer_matched | BOOLEAN | Non-null; match indicator |
| customer_name_missing | BOOLEAN | Non-null; name unavailable, including unmatched key |
| customer_country_missing | BOOLEAN | Non-null; country unavailable |
| product_matched | BOOLEAN | Non-null; match indicator |
| product_classification_missing | BOOLEAN | Non-null; unmatched or incomplete classification |

Validate unique dimensions before a left join on normalized keys. Unmatched but nonblank dimension keys are warnings; retain order and profit. Unknown is a reserved reporting label for unavailable classification, not an inferred product category; flag source collisions with that reserved value for review. Do not use missing product attributes or unit prices to recompute order price/profit.

Hard failures: duplicate or invalid order-line key, required field missing, malformed required date/number, invalid quantity/price/discount, or ship date preceding order date. Preserve raw input and fail the stage rather than silently discarding financially significant order lines.

## 7. gold.agg_profit

Grain: (`order_year`, `product_category`, `product_subcategory`, `customer_id`). Expected rows: 8,129.

| Column | Type | Contract |
|---|---|---|
| order_year | INT | Required |
| product_category | STRING | Required |
| product_subcategory | STRING | Required |
| customer_id | STRING | Required |
| customer_name | STRING | Nullable; functionally dependent on customer_id |
| total_profit | DECIMAL(38,2) | Sum of rounded line profit, signed |
| order_line_count | BIGINT | Count of fact rows; positive |

Grouping is by the stable customer ID, never solely by a display name. Customer name may be carried alongside the key using the validated one-to-one dependency; report display may label absent names without changing grouping. Reconcile Gold total_profit with Silver rounded profit and order_line_count with fact row count. Avoid double rounding the aggregate.

## 8. SQL outputs (using spark.sql)

| Report | Grouping | Expected snapshot groups |
|---|---|---:|
| Profit by year | order_year | 4 |
| Profit by year + product category | order_year, product_category | 16 |
| Profit by customer | customer_id (with customer_name) | 793 |
| Profit by customer + year | customer_id, order_year (with customer_name) | 2,499 |

All four outputs sum Gold total_profit; each report independently conserves 278,417.03. Use explicit ordering for reproducible report presentation. No fabricated currency symbol.
