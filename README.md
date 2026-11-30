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
- [ ] Step 9 - Schema definition and enforcement
- [ ] Step 10 - Data cleaning and normalization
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
