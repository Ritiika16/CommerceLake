# CommerceLake

### Cloud Data Lakehouse with Medallion Architecture

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366)
![SQL](https://img.shields.io/badge/SQL-336791)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Governance-green)
![Testing](https://img.shields.io/badge/Validation-Passed-brightgreen)

## Overview

CommerceLake is an end-to-end cloud data engineering
portfolio project implementing Medallion Architecture
using Databricks, Apache Spark, PySpark, Delta Lake,
Python, SQL and Unity Catalog.

The platform transforms synthetic e-commerce data into
structured, validated and analytics-ready datasets
through Bronze, Silver and Gold layers.

Beyond basic ETL, CommerceLake demonstrates incremental
processing, deterministic deduplication, data quality
frameworks, dimensional modeling, SCD Type 2,
checkpoint-based recovery, schema evolution,
late-arriving data handling, orchestration,
Delta optimization and automated validation.

The project emphasizes data reliability, reproducibility,
historical consistency and operational observability.

---

## Project Highlights

| Metric | Result |
|---|---:|
| Source business entities | 5 |
| Managed Delta tables | 30 |
| Bronze records | 25,484 |
| Silver records | 25,484 |
| Gold records | 28,894 |
| Records across medallion layers | 79,862 |
| Registered data quality rules | 198 |
| Quality evaluations | 1,136,037 |
| Dimension tables | 5 |
| Fact tables | 3 |
| Analytics datasets | 5 |
| Registered business KPIs | 21 |
| Declared lineage relationships | 43 |
| Automated project and integration checks | 194/194 passed |
| Incremental validation checks | 27/27 passed |
| Additional incremental replay transactions | 0 |

Record totals across layers represent physical
record populations, not unique business records.

---

## System Architecture

```mermaid
flowchart TD

    A["Synthetic E-commerce Data"]
    B["Unity Catalog Landing Volume"]

    A --> B

    B --> C["BRONZE<br/>Raw Delta Tables<br/>25,484 Records"]

    C --> D["SILVER<br/>Cleaned and Deduplicated Data<br/>25,484 Records"]

    D --> E["GOLD<br/>Dimensions, Facts and KPIs<br/>28,894 Records"]

    E --> F["Business Analytics"]

    D -.-> G["Quality and Quarantine Framework"]

    H["Databricks Jobs"] -.-> C
    H -.-> D
    H -.-> E

    I["Checkpointing and Recovery"] -.-> H

    J["Monitoring, Testing and Lineage"] -.-> C
    J -.-> D
    J -.-> E

    classDef bronze fill:#F5DEB3,stroke:#A16207,color:#422006
    classDef silver fill:#E2E8F0,stroke:#64748B,color:#0F172A
    classDef gold fill:#FEF3C7,stroke:#D97706,color:#451A03
    classDef source fill:#DBEAFE,stroke:#2563EB,color:#172554
    classDef ops fill:#DCFCE7,stroke:#16A34A,color:#052E16
    classDef reject fill:#FEE2E2,stroke:#DC2626,color:#450A0A

    class A,B source
    class C bronze
    class D silver
    class E,F gold
    class G reject
    class H,I,J ops
```

Detailed architecture, dimensional model and orchestration
diagrams are available in the
[Architecture Documentation](docs/architecture/system_architecture.md).

Dashed connections represent operational capabilities
or designed integrations that were independently validated
rather than fully activated in one production pipeline.

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data generation and pipeline development |
| Apache Spark | Distributed data processing |
| PySpark | Data transformations and validation |
| Delta Lake | ACID storage, MERGE and version history |
| Databricks Free Edition | Cloud lakehouse environment |
| Unity Catalog | Data organization and governance |
| Unity Catalog Volumes | Source file storage |
| SQL | Analytical queries and Delta operations |
| Databricks Jobs | Task orchestration and retries |
| Pytest | Automated project contract checks |
| Git and GitHub | Version control and documentation |
| Mermaid | Architecture and data model diagrams |

AWS S3 is considered as a conceptual cloud storage
extension. AWS infrastructure is not deployed in
the current implementation.

---

## Source Data

The project uses synthetic e-commerce data generated
with Python and Faker.

| Entity | Baseline Records |
|---|---:|
| Customers | 1,210 |
| Products | 250 |
| Orders | 6,000 |
| Order Items | 12,024 |
| Payments | 6,000 |
| Total | 25,484 |

The datasets represent customer profiles, product
catalogs, purchasing activity, order line items,
payment transactions and refund information.

---

## Medallion Architecture

### Bronze Layer â€” Raw Data

The Bronze layer preserves source records and ingestion
metadata for traceability and downstream processing.

Key capabilities:

- Source file ingestion
- Incremental batch processing
- Delta table persistence
- Ingestion metadata enrichment
- Batch and pipeline run identification
- Ingestion audit logging
- Duplicate file processing prevention

| Table | Records |
|---|---:|
| raw_customers | 1,210 |
| raw_products | 250 |
| raw_orders | 6,000 |
| raw_order_items | 12,024 |
| raw_payments | 6,000 |

### Silver Layer â€” Refined Data

The Silver layer provides standardized and validated
business entities.

Key capabilities:

- Explicit schema enforcement
- Data type conversions
- String normalization
- Null and domain validation
- Deterministic deduplication
- Business key validation
- Referential integrity checks
- Financial consistency checks
- Delta MERGE-based upserts
- Stale record and conflict detection
- Data quality gate and quarantine framework

| Table | Records |
|---|---:|
| customers | 1,210 |
| products | 250 |
| orders | 6,000 |
| order_items | 12,024 |
| payments | 6,000 |

### Gold Layer â€” Business Analytics

The Gold layer implements a dimensional fact
constellation model with shared dimensions,
multiple fact grains and business analytics datasets.

#### Dimension Tables

| Table | Records |
|---|---:|
| dim_customer | 1,210 |
| dim_product | 250 |
| dim_date | 1,110 |
| dim_channel | 3 |
| dim_payment_method | 4 |

Customer and product dimensions support Slowly
Changing Dimension Type 2 historical versioning.

#### Fact Tables

| Table | Grain | Records |
|---|---|---:|
| fact_sales | Order item | 12,024 |
| fact_orders | Order | 6,000 |
| fact_payments | Payment | 6,000 |

#### Analytics Datasets

| Table | Records |
|---|---:|
| agg_daily_sales | 940 |
| agg_monthly_sales | 37 |
| agg_customer_performance | 1,066 |
| agg_product_performance | 246 |
| agg_payment_performance | 4 |

---

## Data Quality Framework

CommerceLake includes a configurable data quality
framework covering record-level, dataset-level
and cross-entity validation.

### Validation Dimensions

- Completeness
- Validity
- Uniqueness
- Consistency
- Accuracy
- Referential integrity
- Timeliness

### Validation Results

| Metric | Result |
|---|---:|
| Registered rules | 198 |
| Diagnostic evaluations | 30,000 |
| Total rule and diagnostic evaluations | 1,136,037 |
| Passed evaluations | 1,100,669 |
| Skipped evaluations | 35,368 |
| Failed evaluations | 0 |
| Evaluation errors | 0 |

These results represent the baseline shadow
validation execution. Negative test scenarios
were evaluated separately.

The framework supports quality decisions,
rejection planning, quarantine records,
rule violation tracking and reprocessing history.

Permanent quarantine tables:

- quarantine_records
- quarantine_violations
- quarantine_reprocessing_history

Production quality enforcement remains disabled
pending contract alignment and activation requirements.

See the [Quality Framework Documentation](docs/quality/README.md).

---

## Incremental Processing and Delta MERGE

Incremental processing distinguishes between:

| Incoming Record Condition | Decision |
|---|---|
| New business key | INSERT |
| Newer record version | UPDATE |
| Identical version and payload | SKIP_UNCHANGED |
| Older record version | SKIP_STALE |
| Same version with different payload | BLOCK_CONFLICT |
| Invalid business record | REJECT |
| Exact duplicate | DEDUPLICATE |

A focused incremental customer integration test
validated these scenarios across Bronze, Silver
and Gold using isolated Delta tables.

| Layer | Before | After |
|---|---:|---:|
| Bronze customers | 1,210 | 1,218 |
| Silver customers | 1,210 | 1,211 |
| Gold customer dimension | 1,210 | 1,212 |

The test processed eight incoming records,
inserted one new customer, updated one existing
customer and preserved the previous Gold dimension
version.

All 27 consolidated validation checks passed.

Replaying the identical batch resulted in:

- Zero additional Bronze inserts
- Zero additional Silver MERGE executions
- Zero additional Gold MERGE executions
- Zero additional Delta transactions

All 30 permanent tables remained unchanged
throughout the isolated test.

[Incremental Validation Evidence](evidence/step23/incremental_pipeline_validation_report.json)

---

## Slowly Changing Dimensions â€” SCD Type 2

The customer and product dimension frameworks
preserve historical changes using:

- Deterministic surrogate keys
- Tracked attribute hashes
- Effective start and end timestamps
- Current version indicators
- Sequential version numbers

```mermaid
flowchart LR

    A["Current Dimension Record"]
    B{"Tracked Attributes Changed?"}

    A --> B

    B -->|No| C["Retain Existing Version"]

    B -->|Yes| D["Expire Previous Version"]

    D --> E["Insert New Current Version"]

    E --> F["Preserve Historical Fact References"]
```

SCD Type 2 behavior was validated through isolated
Delta MERGE operations, historical lookups,
version interval checks and replay tests.

Historical data before the initial dimension
bootstrap is not available.

---

## Schema Evolution and Late-Arriving Data

The schema evolution framework supports
explicitly approved nullable column additions.

Incompatible schema changes are blocked,
including unsupported type changes,
column removal and nullability changes.

Late-arriving data processing distinguishes
event time from record version time.

Older record versions are prevented from
overwriting newer records, while newer valid
versions remain eligible for processing even
when the underlying business event occurred earlier.

Schema evolution and late-data MERGE behavior
were validated using isolated Delta tables.

[Schema Evolution Evidence](evidence/step18/schema_evolution_late_data_report.json)

---

## Pipeline Orchestration and Recovery

An actual five-task Databricks Job was created
and executed to validate orchestration,
dependency management, controlled failure
recovery and checkpoint-based replay.

```mermaid
flowchart TD

    A["Bronze Ingestion"]
    B["Silver Transformation"]
    C["Gold Dimensions"]
    D["Gold Facts"]
    E["Gold Analytics"]

    A --> B
    B --> C
    B --> D
    C --> D
    D --> E
```

The orchestration test demonstrated:

- Five dependent pipeline stages
- Native Databricks task retries
- Controlled pre-write failure injection
- Successful failed-stage retry
- Checkpoint-based stage completion
- Replay skipping all completed stages
- Zero additional replay transactions

The orchestration job used isolated synthetic
workloads rather than the complete production
transformation pipeline.

[Orchestration Evidence](evidence/step20/job_orchestration_report.json)

---

## Delta Lake Optimization

An isolated benchmark containing 200,000
synthetic records was used to evaluate
Delta Lake file compaction.

### OPTIMIZE Benchmark

| Metric | Before | After |
|---|---:|---:|
| Active data files | 32 | 1 |
| Active storage bytes | 6,385,941 | 3,610,325 |
| Filtered query median | 457.44 ms | 376.74 ms |
| Grouped query median | 446.61 ms | 401.83 ms |

### Observed Results

- 96.88% reduction in active file count
- 43.46% reduction in active storage size
- 17.64% lower filtered-query median latency
- 10.03% lower grouped-query median latency
- Zero record loss or modification

Z-ORDER was also evaluated, but the command
did not produce a physical rewrite in the
tested single-file state.

These are environment-specific benchmark
observations, not guaranteed production
performance improvements.

[Optimization Evidence](evidence/step19/delta_optimization_report.json)

---

## Testing and Validation

The project combines local automated contract
checks with Databricks integration validation.

| Test Suite | Passed |
|---|---:|
| Local project contract checks | 69/69 |
| Databricks integration checks | 125/125 |
| Combined automated checks | 194/194 |
| Incremental integration checks | 27/27 |

Validation covers:

- Python syntax and project contracts
- Schema and primary key consistency
- Referential integrity
- Bronze-to-Silver reconciliation
- Silver-to-Gold reconciliation
- Financial measure consistency
- SCD Type 2 invariants
- Selected synthetic behavioral scenarios
- Delta table state preservation
- Sequential idempotent replay

Passing checks do not represent exhaustive
code coverage or production certification.

[Integration Test Evidence](evidence/step21/integration_test_report.json)

---

## Monitoring and Data Lineage

Operational observability is supported through
audit tables, checkpoint records, health metrics
and declared data lineage.

### Monitoring Tables

| Table | Purpose |
|---|---|
| pipeline_runs | Pipeline execution history |
| ingestion_log | Source ingestion audit |
| error_log | Error tracking |
| pipeline_checkpoints | Stage-level execution state |

The observability implementation includes:

- 43 declared lineage relationships
- 22 operational health metrics
- 4 health indicators
- Pipeline status distributions
- Upstream and downstream dependency analysis
- Session-level monitoring views

Lineage is explicitly modeled rather than
automatically extracted at column level.

[Observability Evidence](evidence/step22/observability_implementation_report.json)

---

## Business Analytics

The Gold layer contains 21 registered business
KPIs across sales, customer activity,
product performance and payments.

Selected baseline results from the synthetic data:

| Business Metric | Value |
|---|---:|
| Delivered-order net sales | $4,950,698.49 |
| Delivered-order profit | $1,709,838.96 |
| Delivered-order profit margin | 34.54% |
| Delivered-order average value | $1,174.82 |
| Order delivery rate | 70.23% |
| Order cancellation rate | 7.02% |
| Order return rate | 5.27% |
| Total payment collections | $6,395,496.18 |
| Total refunds | $371,387.12 |
| Net payment collections | $6,024,109.06 |

Sales metrics use delivered orders under the
project's defined business policy.

These figures represent synthetic data,
not actual company financial performance.

Profit measures exclude operating expenses
and should not be interpreted as accounting
net profit.

[Business KPI Evidence](evidence/step16/gold_kpi_implementation_report.json)

---

## Repository Organization

The repository separates transformation logic,
notebooks, configuration, tests, documentation
and execution evidence.

```text
CommerceLake/
|
|-- config/
|
|-- src/
|   `-- transformations/
|
|-- notebooks/
|   |-- silver/
|   |-- gold/
|   `-- monitoring/
|
|-- tests/
|   `-- unit/
|
|-- docs/
|   |-- architecture/
|   `-- quality/
|
|-- evidence/
|
|-- pytest.ini
`-- README.md
```

This is a simplified view of the principal
repository components.

---

## Getting Started

### Prerequisites

- Python
- Git
- Databricks workspace with Unity Catalog
- Access to serverless notebook compute
- Required Python dependencies

### Clone Repository

```bash
git clone https://github.com/Ritiika16/CommerceLake.git
cd CommerceLake
```

### Create Local Python Environment

```bash
python -m venv .venv
```

Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

Install the repository dependencies:

```bash
python -m pip install -r requirements.txt
```

Run local project contract checks:

```bash
python -m pytest -q
```

### Databricks Execution

The project notebooks require a configured
Databricks environment, Unity Catalog schemas,
source data and managed Delta tables.

The notebooks document the staged implementation
and validation sequence.

The repository is not currently packaged as a
single-command deployment. Some exported
transformation modules require runtime bindings
provided by their associated notebooks.

Review notebook prerequisites and execution
boundaries before running write operations.

---

## Implementation Roadmap

| Phase | Steps | Status |
|---|---|---|
| Foundation | 1-4 | Completed |
| Bronze Layer | 5-8 | Completed |
| Silver Layer | 9-12 | Completed |
| Gold Layer | 13-16 | Completed |
| Production Engineering | 17-20 | Completed |
| Portfolio Delivery | 21-24 | Completed |

---

## Design Principles

- Preserve raw data for traceability.
- Enforce explicit schemas and business contracts.
- Separate ingestion, transformation and analytics.
- Use deterministic keys and record identities.
- Prevent stale records from overwriting newer data.
- Preserve historical dimension versions.
- Validate financial measures across layers.
- Avoid unnecessary writes during replay.
- Maintain operational audit evidence.
- Isolate destructive and negative test scenarios.
- Document implementation limitations explicitly.

---

## Current Limitations

CommerceLake is a production-oriented portfolio
project, not a production-deployed enterprise system.

- All business datasets are synthetic.
- AWS infrastructure is not deployed.
- Production quality enforcement remains disabled.
- Permanent quarantine persistence is not activated.
- Incremental integration testing covers customers.
- Full incremental fact and KPI refresh is not established.
- Orchestration tests use isolated synthetic workloads.
- Concurrent execution safety is not established.
- Exactly-once processing is not guaranteed.
- Some transformation modules require notebook runtime bindings.
- Performance benchmarks are environment-specific.
- Monitoring does not include live alert delivery.

These boundaries distinguish implemented and
validated engineering capabilities from future
production deployment requirements.

---

## Future Enhancements

- Full incremental processing across all entities
- Production quality rule activation
- Automated quarantine persistence and recovery
- Incremental Gold fact and KPI refresh
- Cloud object storage integration
- Deployment automation and CI/CD
- Concurrent execution and crash-recovery testing
- Automated operational alerting
- Business intelligence dashboard integration

---

## Author

**Ritika Maheshwari**

Data Engineering | Backend Development

GitHub: [Ritiika16](https://github.com/Ritiika16)

---

CommerceLake demonstrates the design, implementation
and validation of a modern cloud lakehouse through
practical data engineering concepts, with an emphasis
on correctness, reliability and maintainability.

## Project Documentation

| Document | Description |
|---|---|
| [System Architecture](docs/architecture/system_architecture.md) | Architecture, dimensional model and orchestration diagrams |
| [Technical Engineering Report](docs/technical/engineering_report.md) | Engineering capabilities, metrics and validation evidence |
| [Data Quality Framework](docs/quality/README.md) | Quality rules, validation and quarantine framework |

---