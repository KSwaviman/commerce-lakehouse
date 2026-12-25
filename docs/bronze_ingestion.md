# Bronze ingestion implementation

> Current status: Historical implementation checkpoint. Bronze storage and cloud verification completed later; see [final acceptance](final_acceptance.md). The hardened runner enforces the approved manifest before writes.

## Scope

This increment implements source-to-DataFrame ingestion. It does not provision
Unity Catalog, create managed Delta tables or declare the Bronze stage complete.
Table persistence, Excel integration, run auditing and repeat-run validation
are covered by the next integration increment.

## Responsibilities

- `schemas.py`: exact source filenames, field names, canonical mappings and Excel worksheet.
- `source_validation.py`: SHA-256 hashing, strict structural validation, record-count controls.
- `ingestion.py`: PySpark readers, column mapping, string preservation, typed lineage.
- `exceptions.py`: controlled domain errors, rather than silent row dropping.

CSV and JSON preflight complement Spark's readers. The CSV preflight streams
records and compares field widths against the header. The JSON preflight checks
the root array, unique object keys, exact per-record fields, and scalar values
(string, number or explicit null). Nested values and booleans are outside this
source format contract. These checks use Python standard-library parsers only
for file structure; the actual tabular ingestion and normalization use PySpark.
The normalized Spark frame is checked for record-count agreement. Non-null
column counts force a scan of business columns rather than a zero-column count.

The native Databricks Excel reader selects the configured worksheet and first-row
header. Source schema validation and casting happen after the reader returns.
Excel header behavior, native cell typing, malformed workbooks and exact row
counts must be confirmed in the cloud integration suite.

## Operational assumptions and limits

- Input files are immutable until all Spark reads and Delta writes complete.
  The checksum identifies the file bytes when hashed; it is not a transaction
  lock or a defense against concurrent changes to landing files.
- Multi-line JSON arrays are indivisible snapshots. The current adapter bounds
  its driver-side structural check to 64 MiB per JSON file. This is a deliberate
  safety limit, not a general Spark capacity limit. For much larger snapshots,
  agree on an upstream partitioned format (e.g. JSON Lines or Parquet) and
  introduce distributed validation. No large JSON file is silently truncated.
- CSV is UTF-8, with conventional double-quoted fields and escaped quotes.
  Blank CSV cells follow Spark's null/empty-cell interpretation; source bytes
  remain authoritative. The provided Products.csv has no empty fields.
- Bronze does not standardize business values, deduplicate keys, infer postal-code
  zeros, filter negative profit, or recompute financial measures.
- All validation is serial for the supplied snapshot and uses immutable files.
  Spark DataFrames are lazy; a later write can still fail due to infrastructure.
  Successful publication and audit status must be handled by the pipeline runner.
- Do not log source values or commit regression inputs. The controlled Python
  domain errors avoid raw record details, but platform-level Spark diagnostic logs
  may still contain such details; restrict access to operational logs.

## Verification

Initial RED baseline: 13 configuration cases passing, 22 ingestion cases
intentionally failing on unimplemented interfaces. The original 35 tests are
unchanged in the GREEN increment; 24 more tests cover structural edge cases.

Local test commands (PowerShell, from repository root):

```powershell
python -m pytest tests/unit -q
python -m ruff check .
python -m pytest tests/unit --cov=commerce_lakehouse --cov-report=term-missing
```

Optional private snapshot regression:

```powershell
$env:COMMERCE_SOURCE_ROOT = (Resolve-Path "..\source_data").Path
python -m pytest tests/regression/test_bronze_snapshot.py -v
```

Expect 59 unit cases plus 3 optional local regression cases for the supplied
CSV and JSON. Regression expectations intentionally refer to this one snapshot:
1,851 product records, 9,994 order records and order profit 278,417.03.
The comparisons cover all source fields, including all duplicate product rows.
The regression inputs are never required in the public repository or CI.

Cloud-only integration checks remain pending.
