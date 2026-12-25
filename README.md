# Commerce Lakehouse

**A test-driven, auditable batch data engineering platform on Databricks.**

Transforms an approved e-commerce snapshot from three heterogeneous source formats into canonical dimensions, an order-line master table, reconciled profit aggregates and four Spark SQL reports. Implemented with PySpark and managed Delta tables on Databricks Free Edition; the orchestration runs a pinned Git revision on serverless compute.

| Verified outcome | Result |
|---|---:|
| Bronze source records | 12,638 |
| Enriched order lines (no join fan-out) | 9,994 |
| Unique product dimension rows | 1,818 |
| Gold aggregate groups | 8,129 |
| Exact signed profit conserved | 278,417.03 |
| Cloud validation checks per observed full run | 50 |
| End-to-end job executions | 4 successful (2 hardened) |
| Repeatability | 8/8 identical business fingerprints across all 4 executions |
| CI at documentation checkpoint | 369 passed; 96% line coverage |
| Hardened full local unit suite (Linux) | 369 passed; 96% line coverage |
| Hardened private snapshot regression | 17 passed |

All 369 unit cases passed independently on Linux and in CI at cfa27d3. Both hardened executions produced identical business fingerprints and consistent upstream lineage. See [acceptance evidence](docs/final_acceptance.md) for revision-specific evidence and release conditions. No currency is inferred from the inputs.

## Why this project matters

A naive join to the original product data would inflate profit by **25,600.21 (9.19%)** and create 343 additional order lines. The pipeline resolves classification deterministically before joining, retains missing references and preserves exact decimal totals. Source admission now verifies the approved file manifest **before** any business-table overwrite.

## Architecture

```mermaid
flowchart LR
    L["Authorized files<br/>XLSX · CSV · JSON"] --> V["Unity Catalog<br/>Landing volume"]
    V --> B["Bronze<br/>3 raw Delta tables"]
    B --> D["Silver dimensions<br/>Customers · Products"]
    B --> F["Silver master<br/>Enriched order lines"]
    D --> F
    F --> G["Gold<br/>Profit by year, classification, customer"]
    G --> R["Spark SQL<br/>4 reconciled reports"]
    B -. "file and run audit" .-> M["Monitoring<br/>4 audit tables"]
    F -. "publication audit" .-> M
    G -. "publication audit" .-> M
```

The Lakeflow Job executes eight dependency-controlled tasks in sequence:

```mermaid
flowchart TD
    A["00 Setup"] --> B["01 Bronze ingestion<br/>Approved-manifest admission"]
    B --> C["01 Bronze validation · 19 checks"]
    C --> D["02 Silver transformation"]
    D --> E["03 Silver validation · 14 checks"]
    E --> F["04 Gold aggregation"]
    F --> G["05 Gold validation · 9 checks"]
    G --> H["06 SQL reporting · 8 checks"]
```

All business transformations for requirements 1–4 use the DataFrame API. Requirement 5 uses explicit `spark.sql` queries. Administrative SQL creates catalog objects only. A failure prevents downstream tasks from running. Monitoring tables are append-only; the business tables are full-snapshot overwrites.

## Business results

![Annual profit, 2014 to 2017](docs/assets/annual-profit.svg)

All four reports independently conserve the signed profit control total:

| Report | Groups |
|---|---:|
| By year | 4 |
| By year and product category | 16 |
| By customer | 793 |
| By customer and year | 2,499 |

See [business insights](docs/business_insights.md) for category totals, negative profit, missing classifications and quantified data-quality impact.

## Quick start

1. Clone the repository, use Python 3.12 and Java 17, create a local virtual environment, install `.[dev]`.
2. Run the local synthetic unit suite and Ruff. Optionally run the 17 private regression cases against authorized original files.
3. In Databricks, import the Git folder, run setup in a dedicated writable catalog and upload the exact three approved files to its landing volume.
4. Render and deploy the Git-pinned Lakeflow Job (or execute the eight notebooks in order).
5. Verify run state, counts, reconciliation, lineage and repeat-run fingerprints.

[Full reviewer quick-start guide](docs/reviewer_guide.md) · [Operational runbook](docs/operational_runbook.md)

Windows PowerShell, from repository root:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
python -m pip check
python -m ruff check .
python -m pytest tests/unit -q --cov=commerce_lakehouse --cov-report=term-missing
```

The repository's development dependencies are for local/CI PySpark, not for installation over Databricks serverless Spark. CI uses Java 17 and Python 3.12 with synthetic fixtures and saves JUnit and coverage reports.

## Repository structure

```text
.github/workflows/       CI: lint, unit tests and evidence artifacts
docs/                   Contracts, source findings, design decisions, runbooks, evidence
notebooks/              Eight Databricks task entry points
src/commerce_lakehouse/ Reusable transformation, validation and orchestration modules
tests/unit/             Synthetic, isolated behaviour and failure checks
tests/regression/       Authorized snapshot checks with independent oracle
pyproject.toml          Local package and tool configuration
requirements-regression.txt  Optional private regression dependency
```

## Engineering and evidence

| Document | Purpose |
|---|---|
| [Architecture](docs/architecture.md) | Storage, modules, execution path, audit model |
| [Contracts](docs/data_contracts.md) | Grain, types, validation and null policies |
| [Data quality findings](docs/data_quality_findings.md) | Independent source profile and reconciliation benchmarks |
| [Design decisions](docs/design_decisions.md) | Explicit choices and ambiguity resolution |
| [Acceptance and traceability](docs/acceptance_criteria.md) | Requirements mapped to notebooks, tests and outcomes |
| [Test strategy](docs/test_strategy.md) / [History](docs/validation_history.md) | TDD and test checkpoints |
| [Final acceptance](docs/final_acceptance.md) | Actual cloud, local, CI and privacy evidence |
| [Release readiness review](docs/release_readiness_review.md) | Findings and risk dispositions |
| [Production readiness](docs/production_readiness.md) | Boundaries and enterprise roadmap |
| [Reviewer guide](docs/reviewer_guide.md) / [Runbook](docs/operational_runbook.md) | Reproduction, deployment and recovery |

## Scope and data privacy

Production-style implementation for a dedicated full-snapshot batch workload, not a live production service. Per-table Delta overwrite is atomic; multi-table publication and independent-writer isolation are **not** implemented. Source files must remain immutable during the run. The fixed snapshot checks and bounded JSON reader are not a scale benchmark. Free Edition has no production SLA.

The original datasets are **not distributed** in Git; obtain authorized copies from the data owner. Customer email, telephone and address remain restricted to the raw/landing layer; customer names still require authorized downstream access. Job reporting suppresses customer-detail displays by default. Never commit data, tokens, workspace credentials or data-bearing notebook outputs.

The hardened business code was deployed at `c529ba7b1a69141d7d21bc4ab855ef46c1dd9b10`. Documentation changes are not a new cloud execution. See the acceptance record for exact revision-specific evidence.
