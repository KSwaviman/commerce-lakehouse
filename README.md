# Commerce Lakehouse

A batch-oriented e-commerce data engineering platform designed for Databricks, PySpark and Delta Lake. It turns heterogeneous operational source files into validated, analytics-ready datasets using a medallion architecture.

> Project status: design and source profiling complete; pipeline implementation, automated tests, deployment and execution validation are in progress. The planned capabilities below are not yet implemented.

## Architecture

```mermaid
flowchart LR
    L["Landing volume<br/>Excel · CSV · JSON"] --> B["Bronze<br/>Raw tables"]
    B --> C["Silver<br/>Customer dimension"]
    B --> P["Silver<br/>Product dimension"]
    B --> O["Silver<br/>Enriched orders"]
    C --> O
    P --> O
    O --> G["Gold<br/>Profit aggregates"]
    G --> R["SQL reports"]
    O -. quality metrics .-> M["Run audit & quality monitoring"]
    B -. quality metrics .-> M
    G -. reconciliation .-> M
```

## Scope

- Ingest customer, product and order data using the original supplied files.
- Preserve source records and define explicit schema and data quality contracts.
- Build deterministic customer and product dimensions and enrich order lines without introducing join fan-out.
- Produce profit aggregates at year, product category, product subcategory and customer grain.
- Query the aggregate table using four Spark SQL reports.
- Validate transformations with PyTest, and run storage and end-to-end checks in Databricks.

## Technology

| Component | Target |
|---|---|
| Databricks | Free Edition, serverless Spark, Unity Catalog |
| Local development | Python 3.12, Java 17, PySpark 4.2.0 |
| Storage | Delta Lake managed tables; managed landing volume |
| Testing | PyTest, PyTest-Cov, PySpark testing utilities |
| Code quality | Ruff |
| Version control and CI | GitHub and planned GitHub Actions |

## Repository layout

```text
commerce-lakehouse/
├── .github/workflows/           # Planned CI workflow
├── config/                     # Planned environment configuration
├── docs/                       # Architecture, contracts and quality policies
├── notebooks/                  # Planned Databricks orchestration notebooks
├── src/commerce_lakehouse/     # Reusable Python and PySpark logic
├── tests/                      # Unit, integration, regression and e2e
├── pyproject.toml
└── README.md
```

## Development setup

Prerequisites: Python 3.12, JDK 17 with JAVA_HOME configured, and Git.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
python -m pip check
```

The deployed notebooks will use the Spark session supplied by Databricks. Local unit tests will use a separate local Spark session; cloud integration tests will validate the managed Delta and Unity Catalog features. Do not install the local PySpark development extra over the Databricks runtime.

## Input data and privacy

Obtain authorized copies of Customer.xlsx, Products.csv and Orders.json from the data owner. Keep them outside the public Git repository in a local landing directory, and upload the unchanged files to the project's managed Databricks volume when authorized. The source files are not included in this repository. No data-bearing notebook outputs, personal information or credentials should be committed.

Tests use small synthetic fixtures to exercise isolated behavior. Full-snapshot regression tests use only the authorized supplied source files, with externally configured paths.

## Design documentation

- [Architecture](docs/architecture.md)
- [Data contracts](docs/data_contracts.md)
- [Source data quality findings](docs/data_quality_findings.md)
- [Design decisions and assumptions](docs/design_decisions.md)
- [Acceptance criteria and requirements traceability](docs/acceptance_criteria.md)
- [Test strategy](docs/test_strategy.md)

## Key correctness invariant

For the supplied snapshot, exactly 9,994 order lines must survive enrichment, with a total rounded profit of 278,417.03. An unvalidated join to the original products file would overstate this profit by 25,600.21. The pipeline is designed to detect and prevent that failure.
