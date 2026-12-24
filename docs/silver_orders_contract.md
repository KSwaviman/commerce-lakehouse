# Silver order fact: executable design contract

## Scope and grain

This increment is the RED phase for requirement 3. It specifies an order-line
normalization function, a dimension enrichment function and a compositional
entry point. No tables are written by these functions. The cloud runner will
publish the two dimensions and the fact in a subsequent increment.

- `normalize_order_lines(raw)` consumes all eleven canonical Bronze order
  fields as strings and returns those fields in their declared Silver types
  followed by `order_year`. Ingestion metadata is excluded.
- `enrich_order_lines(orders, customers, products)` consumes the validated,
  typed order lines returned by normalization. Dimension inputs must contain
  the projected string keys and relevant attributes. Additional dimension
  columns are not required or propagated.
- `build_order_fact(raw, customers, products)` is the public pipeline entry
  point and composes both steps.

The output schema and ordering are defined in section 6 of
[data_contracts.md](data_contracts.md). One row per positive, unique numeric
`row_id` is mandatory. Repeated `order_id` values are legitimate order lines,
not duplicates. Normalize boundary whitespace without changing case,
punctuation or interior spaces of opaque IDs.

## Required input and financial rules

| Field | Rule |
|---|---|
| row_id | Positive BIGINT; validate after integer conversion; leading zeroes do not create distinct numeric keys |
| order_id / customer_id / product_id / ship_mode | Required, nonblank strings; trim surrounding whitespace |
| order_date / ship_date | Valid Gregorian dates in d/M/yyyy form, with one or two digits for day/month and four digits for year; no guessed month-first or ISO input |
| quantity | Positive INT; reject fractions, overflow and invalid text |
| price | Nonnegative DECIMAL(20,2); at most two fractional digits; do not recompute or silently round |
| discount | DECIMAL(18,9), between zero and one inclusive; no percentage-text conversion |
| profit | Signed DECIMAL(20,2); decimal HALF_UP at line level |
| order_year | Calendar year of order_date, not ship_date |

Price, discount and profit use fixed-point decimal text with no scientific
notation, NaN, Infinity or thousands separators. Profit supports up to nine
fractional digits in DECIMAL(28,9) staging, then HALF_UP rounding to two
decimals. Reject overflow at staging or after rounding to DECIMAL(20,2).
Signed loss and zero profit are valid. Price does not depend on quantity or
product price. Ship date may equal order date but must not precede it.

Reject an empty required order snapshot, a missing/ambiguous consumed column,
a wrong Bronze input type, a required null or blank, or an invalid field.
Reject the complete transformation rather than silently filtering financially
significant rows. Quality violations raise `OrderQualityError` with the
offending field or empty-input condition, without exposing source values.

## Dimension joins and quality flags

Both dimensions are mandatory nonempty inputs. Validate consumed columns and
their string types. Normalize and check dimension keys for null/blank values
and duplicates before left joining. Even identical duplicates are invalid at
the Silver dimension grain. Preserve every original normalized order key and
all typed order facts. Use only customer name/country and product category/
subcategory for enrichment; do not infer attributes from other fields.

- A matched customer with a missing attribute is distinct from an unmatched
  customer key. Derive the flags from lookup success and attribute availability.
- Unmatched nonblank keys are warnings, not rejected/dropped order lines.
- Keep unmatched name/country null. A missing product category or subcategory
  becomes the reserved reporting label `Unknown`. Preserve the other
  classification when available. Classification missing includes either
  missing attribute or a failed lookup.
- Reject an exact normalized `Unknown` source classification in the dimension
  and flag the offending field for review. This conservative choice avoids
  conflating an actual classification with the reserved missing-data label.
  No such collision was observed in the supplied snapshot.
- Optional descriptive text with only whitespace is missing. Flags must never
  be null.

The validated Bronze/dimension snapshots must stay stable between quality
checks and publication; pipeline concurrency and multi-table recovery are
publication concerns, not responsibilities of these pure transformations.

## Private snapshot control targets (not hardcoded transformation logic)

| Control | Expected |
|---|---:|
| Order-line fact rows | 9,994 |
| Distinct row IDs | 9,994 |
| Distinct order IDs | 5,009 |
| Exact total rounded profit | 278,417.03 |
| Missing product matches | 204 lines / 44 distinct IDs |
| Profit of unmatched product lines | 1,999.23 |
| Missing customer matches | 0 |
| Missing customer-name lines | 137 |
| Negative-profit lines | 1,870 |
| Zero-profit lines | 82 |

The later private regression and Databricks checks must independently reconcile
these source-profile values. Current fixtures are entirely fictional and safe
to run on public CI.

## Prior checkpoint

The user reported the dimension GREEN commit `f1af59c` succeeded on GitHub
Actions, with 125/125 Windows unit tests passed, six private regression tests
passed, 93% overall line coverage, 98% dimension module line coverage and
Ruff passed. These are reported results, not a replacement for CI artifacts.
Do not merge the RED fact commit to main.

## Author-side RED verification

Executed the two new unit modules using local Spark 4.2.0. All 70 cases
(54 normalization and 16 enrichment) failed with the intended
NotImplementedError. Ruff passed on the new modules and source file.
No unrelated dependency, collection, or fixture was responsible for these
failures. The existing 125 test cases were not modified; CI will execute
the full 195-case unit suite after this RED commit is pushed.
