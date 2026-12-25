# Testing strategy

> Current status: Final implementation and measured results are described in [final acceptance](final_acceptance.md). The planned case table below is the original test design, not the final count.

## TDD workflow

Write failing, behavior-oriented tests against a small valid fixture; implement the minimum correct transformation; refactor while keeping the suite green. Validate edge cases and reconciliation before integrating the stage. Commit coherent increments; avoid passing tests by duplicating implementation logic in the expected result.

Use explicit schemas and deterministic expected rows, `assertDataFrameEqual` and `assertSchemaEqual` where compatible with the active Spark session, decimal literals and stable equality semantics. Test exact business values and expected failure modes; do not assert only non-empty outputs or the existence of columns.

Unit fixtures are synthetic and intentionally varied. They do not replace the supplied files for the actual pipeline. Snapshot regression cases use the original authorized files and independently derived expectations tied to the manifest. Keep customer values and original files out of public test artifacts.

## Execution tiers

| Tier | Environment | Scope |
|---|---|---|
| Unit | Local PySpark / CI | Reusable DataFrame transformations, validation and SQL report logic |
| Integration | Databricks | Native XLSX reader, file paths, managed Delta reads/writes, configured catalog, stage boundaries |
| Regression | Databricks with authorized source snapshot | Golden counts, classification conflicts, join preservation, annual/category profit and rollups |
| End-to-end | Databricks | Complete workflow, repeat run, failure behavior and audit evidence |

Share a suitably scoped local SparkSession fixture to avoid expensive startup per case; use isolated test data and temporary paths. On Databricks serverless use its existing Spark session rather than creating a local JVM. Keep cloud-only tests marked and isolated from standard CI; report skipped cloud cases explicitly, never as passes.

## Planned case inventory (initial target: 110)

These are coverage targets, not implemented tests or a claim of passing results. Parametrize truly distinct input behaviors; report collected and passed counts separately. The exact count may change as contracts are implemented.

| Group | Target | Planned checks |
|---|---:|---|
| Bronze ingestion | 22 | Expected source fields and row preservation (3 formats); Excel worksheet/header handling; JSON top-level array/multiline behavior; CSV quoted delimiters and Unicode; malformed and inaccessible input; missing/extra/reordered fields; blank files; structural errors; schema normalization; no duplicate canonical columns; null preservation; source numeric text preservation; source metadata; correct per-file selection and cross-file isolation. |
| Customer/product dimensions | 25 | Unique keys; null/blank keys; trim; opaque nonstandard keys; missing/blank names and country; postal code fidelity; sensitive-field exclusion; duplicate customer failure; one product record; exact repeats; consistent classifications with conflicting name/state/price; null-vs-present consensus; missing classification; conflicting category/subcategory; invalid price/scale/overflow; repeatable selection; product record-count and conflict flags. |
| Order enrichment | 25 | Valid line; repeated order ID; duplicate row ID; malformed/blank key; day-first variable-width dates; invalid dates; shipping chronology and cross-year shipping; valid quantity boundaries; noninteger/zero/negative quantity; negative price; valid and invalid discount bounds; decimal rounding including positive ties, negative ties, negative and zero profit; missing customer/product matches; missing names/country; join fan-out prevention and row preservation. |
| Aggregation / reconciliation | 18 | Correct grain; same display name different customer IDs; null name; year derived from order date; multiple categories/subcategories; Unknown category; negative/zero profit; decimal exactness; count conservation; empty input contract; duplicate aggregate grain handling; multiple rows per group; profit conservation; overflow/failure; deterministic output; independent annual and category regression. |
| SQL reporting | 10 | Four report groupings; stable customer ID grouping; null-name behavior; Unknown inclusion; negative amount inclusion; total reconciliation; deterministic ordering. |
| Integration / regression / E2E | 10 | Native Excel, CSV, JSON ingestion on authorized source snapshot; Delta storage/load and namespace validation; full run cardinalities; independently known profit/year-category values; warning metrics; idempotent repeat; fatal error blocks success; test runner/audit evidence. |
| Total | 110 | Initial budget; refine based on behavior and implementation. |

## Quality severity and expected test behavior

**Fatal:** missing source, schema drift, malformed records/required dates or numerics, invalid keys, duplicate required keys, conflicting product classifications, invalid financial domains, join fan-out, reconciliation failures. Assert that the correct error/status is surfaced and downstream success is not reported.

**Warning:** absent optional names/country, absent product/customer references, ambiguous optional product attributes and suspected source postal code formatting. Assert that valid facts and exact profit are preserved, flags/metrics are populated, and no authoritative values are fabricated.

## CI and review evidence

Configure GitHub Actions to install the pinned local development dependencies, lint the implementation, run the local test suite and produce test/coverage reports. Choose coverage thresholds after measuring the implemented transformation code; coverage percentage alone is not correctness. Keep credentials and authorized datasets out of CI and GitHub.

Proposed commands (once implementation exists):

```powershell
python -m ruff check .
python -m pytest tests/unit -m "not integration and not e2e"
python -m pytest tests/unit --cov=commerce_lakehouse --cov-report=term-missing
```

Cloud-only storage, regression and end-to-end tests will run from a Databricks test notebook, with the actual Spark session and designated test namespace. Capture executed test counts, skipped cases, failures, and the exact Git commit/version. Do not label planned tests as completed.

The final review should demonstrate: a failing edge case if duplicate IDs are mishandled, passing deterministic enrichment, precise total reconciliation, reproducible repeat execution, and the tests' actual results.
