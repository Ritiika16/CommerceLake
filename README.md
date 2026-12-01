# CommerceLake — Cloud Data Lakehouse Platform

A production-oriented data engineering portfolio project implementing Medallion Architecture using Databricks, PySpark and Delta Lake.

## Project Overview

CommerceLake processes synthetic e-commerce data through Bronze, Silver and Gold layers to deliver reliable, validated and analytics-ready datasets.

## Technology Stack

- Python
- PySpark
- Delta Lake
- Databricks Free Edition
- Unity Catalog
- Databricks Lakeflow Jobs
- SQL
- Faker
- Pytest
- Git and GitHub

## Planned Engineering Features

- Medallion Architecture
- Multi-format data ingestion (CSV, JSON, Parquet)
- Incremental batch processing
- Delta MERGE operations
- Schema enforcement and evolution
- Data quality and quarantine framework
- Idempotent pipeline execution
- Slowly Changing Dimensions (SCD Type 2)
- Dimensional data modeling
- Pipeline monitoring and audit logging
- Automated testing and performance benchmarking

## Architecture

Source Systems → Landing Zone → Bronze → Silver → Gold → Analytics

## Project Status

Under development — following a structured 24-step implementation roadmap.


## Ingestion Audit Logging and Operational Monitoring

CommerceLake implements a production-oriented ingestion audit
framework using Apache Spark, Delta Lake and Databricks Unity Catalog.

### Key Capabilities

- Pipeline-level and file-level execution tracking
- Structured exception logging with sensitive information redaction
- Deterministic SHA256 audit identifiers
- File-level idempotency and duplicate ingestion prevention
- Delta MERGE-based audit persistence
- Delta transaction history and commit verification
- Historical execution audit backfilling
- Schema compatibility validation and failure isolation
- Operational reconciliation and machine-readable reporting

### Monitoring Infrastructure

| Delta Table | Purpose |
|---|---|
| monitoring.pipeline_runs | Pipeline lifecycle and execution metrics |
| monitoring.ingestion_log | File-level ingestion tracking |
| monitoring.error_log | Structured exception logging |

The monitoring infrastructure consists of three managed Delta
tables, 62 columns and 42 CHECK constraints.

### Validated Operational Metrics

| Metric | Result |
|---|---:|
| Bronze records | 25,484 |
| Source entities | 5 |
| Active source files | 11 |
| Pipeline executions | 7 |
| Successful executions | 4 |
| No-new-files executions | 2 |
| Controlled failed executions | 1 |
| File audit records | 68 |
| Successful file ingestions | 11 |
| Duplicate ingestion skip events | 56 |
| Structured error records | 1 |
| Total monitoring records | 76 |
| Record-count audit coverage | 100% |
| Pending source files | 0 |
| Unresolved uncertain writes | 0 |
| Failed reconciliation checks | 0 |

Metrics include historical backfills and controlled test executions.

### Validated Execution Scenarios

| Scenario | Result |
|---|---|
| Historical audit backfill | PASS |
| Incremental audit backfill | PASS |
| Audit persistence idempotency | PASS |
| No-new-files execution | PASS |
| Controlled incremental ingestion | PASS |
| Schema failure detection | PASS |
| Structured error persistence | PASS |
| Bronze record reconciliation | PASS |

### Reusable Python Utilities

- `src/utils/audit_logger.py`
- `src/ingestion/ingestion_utils.py`

The extracted modules preserve 116 original utility functions
and provide two explicit runtime configuration functions.

The modules are syntax-validated, with independent runtime
testing pending. The validated Databricks pipeline currently
uses reusable utility notebooks through `%run`.

### Monitoring Documentation

- [Ingestion Audit Framework](docs/monitoring/ingestion_audit_logging.md)
- [Operational Monitoring Report](docs/monitoring/operational_monitoring_report.json)
- [Monitoring Table DDL](sql/ddl/monitoring_tables.sql)

### Execution Safety and Limitations

The current implementation assumes a single-writer ingestion model.
Bronze writes and audit writes are separate Delta transactions.

Historical notebooks contain persistent write operations and
must not be executed indiscriminately using Run All.

Record-count reconciliation does not replace business-level
data quality validation.

## Implementation Progress

- [x] Step 1 - Business requirements and source datasets
- [x] Step 2 - Lakehouse architecture design
- [x] Step 3 - Repository and environment setup
- [x] Step 4 - Delta Lake and storage configuration
- [x] Step 5 - Source data generation and ingestion
- [x] Step 6 - Bronze Delta tables and ingestion metadata
- [x] Step 7 - Incremental ingestion and file-level idempotency
- [x] Step 8 - Ingestion audit logging and monitoring
- [x] Step 9 - Schema definition and enforcement
- [x] Step 10 - Data cleaning and normalization
- [ ] Step 11 - Deduplication and Delta MERGE
- [ ] Step 12 - Data quality checks and quarantine
- [ ] Step 13 - Star schema design
- [ ] Step 14 - Fact and dimension tables
- [ ] Step 15 - Slowly Changing Dimensions Type 2
- [ ] Step 16 - Business KPIs and analytical aggregations
- [ ] Step 17 - Checkpointing and idempotent reruns
- [ ] Step 18 - Schema evolution and late-arriving data
- [ ] Step 19 - Performance optimization and benchmarking
- [ ] Step 20 - Pipeline orchestration and recovery
- [ ] Step 21 - Unit and integration testing
- [ ] Step 22 - Data lineage, logging and monitoring
- [ ] Step 23 - End-to-end incremental testing
- [ ] Step 24 - Final documentation and portfolio metrics

---

## Step 9 - Silver Schema Definition and Enforcement

CommerceLake implements a contract-driven schema enforcement
framework between the Bronze and Silver layers.

### Schema Enforcement Architecture

```mermaid
flowchart LR
    A[Bronze Delta Tables] --> B[Schema Validation]
    R[Schema Registry] --> B
    R --> C[Safe Type Conversion]
    B --> C
    C --> D[Required Field Validation]
    D --> E{Record Valid?}
    E -->|Yes| F[Typed Valid Records]
    E -->|No| G[Rejected Records]
    F --> H[Record Reconciliation]
    G --> H
    H --> I[Execution Report]
```

### Implemented Capabilities

- Centralized and versioned schema registry.
- Explicit Bronze and Silver schema contracts.
- Strict source schema validation.
- Safe Boolean, integer, decimal and timestamp conversions.
- Decimal overflow and precision-loss detection.
- Context-aware missing-value normalization.
- Required and optional field validation.
- Structured record-level error reporting.
- Valid and rejected record separation.
- Exact record reconciliation.
- Original Bronze metadata and record hash preservation.
- Reusable standalone PySpark transformation modules.
- SHA256-based schema and artifact integrity verification.

### Schema Contract Statistics

| Metric | Result |
|---|---:|
| Registered business entities | 5 |
| Schema contract version | 1.0.0 |
| Business columns | 64 |
| Metadata columns | 25 |
| Total Silver schema columns | 89 |
| Required columns | 78 |
| Optional columns | 11 |
| Typed conversion columns | 31 |
| Logical primary keys | 5 |
| Logical foreign key relationships | 4 |

### Full Bronze Dataset Validation

| Entity | Input Records | Accepted | Rejected |
|---|---:|---:|---:|
| Customers | 1,210 | 1,210 | 0 |
| Products | 250 | 250 | 0 |
| Orders | 6,000 | 6,000 | 0 |
| Order Items | 12,024 | 12,024 | 0 |
| Payments | 6,000 | 6,000 | 0 |
| Total | 25,484 | 25,484 | 0 |

The schema enforcement engine evaluated 203,394 conversion
values and normalized 5,684 contextually valid missing
refund dates without invalid conversions.

All 25,484 Bronze records were preserved during schema
validation. Financial aggregate reconciliation confirmed
that monetary values remained unchanged.

### Testing and Validation

| Validation Category | Result |
|---|---:|
| Full Bronze enforcement checks | 144/144 |
| Regression scenarios | 88/88 |
| Regression execution checks | 996/996 |
| Standalone conversion checks | 200/200 |
| Standalone enforcement checks | 189/189 |
| External runtime checks | 389/389 |
| Internal runtime reconciliation | 49/49 |
| Final runtime reconciliation | 13/13 |
| Schema registry validation | 83/83 |
| Notebook-to-module AST parity | 47/47 |
| Artifact integrity checks | 194/194 |
| Dependency and Git checks | 96/96 |
| Final readiness checks | 46/46 |

Regression testing included 89 synthetic records,
40 valid records, 49 rejected records and 64 structured
validation errors.

Validation categories may contain overlapping checks
and should not be summed as independent unique tests.

### Reusable Transformation Modules

| Module | Responsibility |
|---|---|
| [schema_registry.py](src/transformations/schema_registry.py) | Versioned schema contracts and registry validation |
| [type_conversions.py](src/transformations/type_conversions.py) | Safe and reusable Spark type conversion expressions |
| [schema_enforcement.py](src/transformations/schema_enforcement.py) | Unified schema enforcement and record reconciliation |

### Development Environment

Local development:

- Python 3.12.10
- Java 17
- PySpark 4.0.1
- Windows 11

Databricks validation:

- Databricks Free Edition
- Python 3.12.3
- Spark 4.2.0
- PySpark 4.3.0.dev0
- Delta Lake and Unity Catalog

Install local development dependencies:

```bash
python -m pip install -r requirements-local.txt
```

Install the tested local package version snapshot:

```bash
python -m pip install -r requirements-lock.txt
```

Do not install local PySpark dependencies over
Databricks-managed Spark.

### Documentation and Validation Evidence

- [Schema Enforcement Documentation](docs/schema_enforcement/schema_enforcement.md)
- [Centralized Schema Registry](docs/schema_enforcement/schema_registry.json)
- [Schema Regression Report](docs/schema_enforcement/schema_regression_report.json)
- [Standalone Runtime Validation Report](docs/schema_enforcement/runtime_validation_report.json)
- [Artifact Manifest](docs/schema_enforcement/artifact_manifest.json)
- [Schema Enforcement Notebook](notebooks/silver/07_silver_schema_enforcement.ipynb)
- [Runtime Validation Notebook](notebooks/silver/08_schema_runtime_validation.ipynb)

### Implementation Scope and Limitations

Step 9 validates schemas and produces typed valid records,
rejected records and execution reports.

Physical Silver and quarantine table persistence,
business-level data quality, deduplication and incremental
MERGE processing are implemented in subsequent steps.

Standalone runtime validation was completed across local
and Databricks environments due to Windows Spark worker
and JVM memory limitations.

The dependency lock file records tested package versions,
but fresh-environment reproduction has not been independently
verified.

The current validation demonstrates correctness on the
tested datasets, not production-scale performance.


## Silver Data Cleaning and Normalization

CommerceLake implements a reusable, configuration-driven Silver cleaning layer using PySpark, versioned cleaning rules and schema-enforced DataFrames.

### Key Features

- Versioned cleaning registry covering five entities and 89 column definitions.
- Eight supported cleaning operations across 23 active cleaning columns.
- Context-aware phone and postal code normalization.
- Email, whitespace, currency and categorical standardization.
- Native Spark transformations without Python row-by-row UDFs.
- Preservation of primary keys, foreign keys, financial values and ingestion metadata.
- Idempotent cleaning transformations.
- Unified pipeline orchestration with entity-level metrics and fail-fast processing.
- Independent runtime validation of extracted Python modules.
- Exact decimal financial reconciliation and Bronze snapshot integrity verification.

### Cleaning Architecture

```text
Bronze Delta Tables
        |
        v
Schema Enforcement
        |
        v
Typed DataFrames
        |
        v
Versioned Cleaning Registry
        |
        v
Reusable PySpark Cleaning Utilities
        |
        v
Unified Cleaning Pipeline
        |
        v
Cleaned Silver DataFrames
```

### Cleaning Results

| Entity | Source Records | Cleaned Records | Changed Records |
|---|---:|---:|---:|
| Customers | 1,210 | 1,210 | 1,009 |
| Products | 250 | 250 | 0 |
| Orders | 6,000 | 6,000 | 0 |
| Order Items | 12,024 | 12,024 | 0 |
| Payments | 6,000 | 6,000 | 0 |
| **Total** | **25,484** | **25,484** | **1,009** |

### Data Integrity and Validation

| Metric | Result |
|---|---:|
| Record preservation | 100% |
| Normalized records | 1,009 |
| Unchanged records | 24,475 |
| Protected column definitions | 66 |
| Protected value changes | 0 |
| New null values | 0 |
| Numeric totals preserved | 16/16 |
| Financial reconciliation difference | $0.00 |
| Bronze tables preserved | 5/5 |
| Original notebook validation checks | 628/628 |
| Independent module validation checks | 481/481 |
| Regression scenarios | 13/13 |
| Physical database writes | 0 |

The validation inventories include overlapping coverage and are not counts of distinct test scenarios.

### Financial Integrity

The cleaning pipeline preserved $7,097,515.66 in aggregate order item net amounts and corresponding payment order amounts with zero aggregate reconciliation discrepancy.

All financial figures represent synthetic development data.

### Reusable Python Modules

| Module | Responsibility |
|---|---|
| `cleaning_registry.py` | Versioned cleaning contracts and rule management |
| `cleaning_utils.py` | Reusable PySpark normalization expressions |
| `cleaning_pipeline.py` | Unified execution, metrics and reconciliation |

The cleaning framework contains 25 reusable functions across three Python modules.

### Documentation and Validation Evidence

- [Technical Documentation](docs/data_cleaning/data_cleaning.md)
- [Cleaning Registry](docs/data_cleaning/cleaning_registry.json)
- [Cleaning Validation Report](docs/data_cleaning/cleaning_validation_report.json)
- [Regression Test Report](docs/data_cleaning/cleaning_regression_report.json)
- [Independent Runtime Validation Report](docs/data_cleaning/cleaning_runtime_validation_report.json)
- [Artifact Manifest](docs/data_cleaning/artifact_manifest.json)
- [Silver Cleaning Notebook](notebooks/silver/09_silver_data_cleaning.ipynb)
- [Independent Runtime Validation Notebook](notebooks/silver/10_cleaning_runtime_validation.ipynb)

### Implementation Scope

The cleaning layer currently produces validated Silver DataFrames without physically writing Silver tables. Deterministic deduplication and incremental Delta MERGE operations are implemented in the subsequent project stage. Business-rule validation and quarantine handling follow in Step 12.
