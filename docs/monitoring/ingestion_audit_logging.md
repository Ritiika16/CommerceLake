
# CommerceLake — Ingestion Audit Logging

## 1. Overview

CommerceLake implements a metadata-driven ingestion audit framework
for monitoring Bronze-layer data ingestion using Apache Spark,
Delta Lake, and Databricks Unity Catalog.

The framework provides:

- Pipeline-level execution tracking
- File-level ingestion tracking
- Structured exception logging
- Incremental ingestion monitoring
- File-level idempotency
- Duplicate ingestion prevention
- Delta transaction verification
- Historical audit backfilling
- Operational reconciliation and reporting

## 2. Monitoring Architecture

    Landing Volume
          |
          v
    File Discovery and Classification
          |
          v
    Incremental Ingestion Orchestrator
          |
          +----> Pipeline Run Audit
          |
          +----> File-Level Audit
          |
          +----> Structured Error Logging
          |
          v
    Schema Compatibility Validation
          |
          v
    Metadata Enrichment
          |
          v
    Bronze Delta Tables
          |
          v
    Transaction Verification
          |
          v
    Audit Reconciliation and Reporting

## 3. Monitoring Tables

All monitoring tables are managed Delta tables under:

    commercelake.monitoring

| Table | Columns | Purpose |
|---|---:|---|
| pipeline_runs | 24 | Pipeline execution lifecycle and metrics |
| ingestion_log | 23 | File-level ingestion lifecycle |
| error_log | 15 | Structured exception tracking |

Total monitoring tables: 3

Total monitoring columns: 62

Total CHECK constraints: 42

Logical primary and foreign key relationships are validated
through application-level checks and reconciliation.

## 4. Pipeline Lifecycle

Supported pipeline statuses:

- RUNNING
- SUCCESS
- FAILED
- NO_NEW_FILES

Supported execution types:

- INITIAL
- INCREMENTAL
- RERUN
- GUARD_TEST
- FAILURE_TEST

Every pipeline execution receives a unique UUID.

Pipeline metrics include discovered, planned, processed,
successful, skipped, failed and unprocessed files, source
record counts, inserted record counts and execution duration.

## 5. File-Level Lifecycle

Supported file statuses:

- PENDING
- RUNNING
- SUCCESS
- FAILED
- SKIPPED

File audit identifiers are generated deterministically using
SHA256 from the pipeline run identifier, normalized source
file path and attempt number.

The framework distinguishes between:

- Planning-stage skips
- Runtime-stage skips
- Successful ingestion
- Pre-write failures
- Uncertain write outcomes

## 6. Idempotency Strategy

File-level idempotency is implemented using:

- Normalized source file paths
- Bronze ingestion metadata
- Previously ingested file discovery
- Planning-stage duplicate prevention
- Runtime ingestion guards
- Deterministic audit identifiers
- Delta MERGE-based audit persistence

Repeated processing of registered source files does not
append duplicate Bronze records under the tested
single-writer execution model.

Source files are treated as immutable after ingestion.

## 7. Transaction Verification

Bronze append operations use unique Delta commit metadata
containing the pipeline run and ingestion audit identifiers.

Successful writes are verified through:

- Delta transaction history
- Commit metadata matching
- Delta table version identification
- Source and inserted record count comparison
- File-level record verification

Unconfirmed writes are represented explicitly rather than
reported as successful or assumed to have inserted zero rows.

## 8. Error Handling

Structured error logging captures:

- Pipeline run identifier
- File audit identifier
- Source file and target table
- Failure stage
- Exception type
- Sanitized exception message
- Severity
- Retryability classification
- Error timestamp

Sensitive information is redacted using best-effort
sanitization rules.

The framework stops processing subsequent planned files
after a critical file execution failure.

## 9. Historical Audit Backfill

Historical execution evidence was reconstructed for:

- Initial Bronze ingestion
- Incremental Bronze ingestion
- No-new-files rerun
- Runtime duplicate-guard test

Historical audit records are marked as backfilled.

Unavailable historical metrics remain NULL rather than
being replaced with fabricated values.

The historical incremental completion timestamp was
estimated using the recorded start time and duration.

The historical guard-test completion timestamp represents
an estimated lower bound based on the recorded processing
duration and initialization timestamp.

Exact historical file execution timestamps were unavailable.

## 10. Live Validation Scenarios

### Scenario 1: No New Files

- Discovered files: 10
- Planning skips: 10
- Inserted records: 0
- Pipeline status: NO_NEW_FILES
- Validation: PASS

### Scenario 2: Controlled Incremental Ingestion

- Discovered files: 11
- New files: 1
- Planning skips: 10
- Inserted records: 10
- Pipeline status: SUCCESS
- Validation: PASS

### Scenario 3: Controlled Schema Failure

- Discovered files: 12
- Planned files: 1
- Planning skips: 11
- Failed files: 1
- Inserted records: 0
- Structured errors: 1
- Failure stage: SCHEMA_VALIDATION
- Pipeline status: FAILED
- Expected failure validation: PASS

The invalid test file was archived outside the active
entity discovery directories.

## 11. Operational Results

| Metric | Result |
|---|---:|
| Total pipeline executions | 7 |
| Successful executions | 4 |
| No-new-files executions | 2 |
| Failed executions | 1 |
| Historical backfilled executions | 4 |
| Live audited executions | 3 |
| Total file audit records | 68 |
| Successful file records | 11 |
| Skipped file records | 56 |
| Failed file records | 1 |
| Planning-stage skips | 46 |
| Runtime-stage skips | 10 |
| Structured error records | 1 |
| Total monitoring records | 76 |
| Active source files | 11 |
| Pending source files | 0 |
| Unresolved uncertain writes | 0 |
| Record-count audit coverage | 100% |

These statistics include controlled test executions.

## 12. Bronze Record Reconciliation

| Entity | Bronze Records | Audited Records |
|---|---:|---:|
| Customers | 1,210 | 1,210 |
| Products | 250 | 250 |
| Orders | 6,000 | 6,000 |
| Order Items | 12,024 | 12,024 |
| Payments | 6,000 | 6,000 |
| Total | 25,484 | 25,484 |

Reconciliation verifies record counts at the entity,
pipeline run, batch and source-file levels.

Five pipeline executions achieved complete reconciliation.

Two historical executions achieved partial reconciliation
because some original execution metrics were unavailable.

No failed reconciliation checks were identified.

## 13. Reusable Components

| Component | Responsibility |
|---|---|
| audit_utils.ipynb | Databricks audit utilities |
| ingestion_utils.ipynb | Databricks ingestion utilities |
| audit_logger.py | Extracted Python audit utilities |
| ingestion_utils.py | Extracted Python ingestion utilities |
| monitoring_tables.sql | Monitoring table definitions |
| 05_ingestion_audit_logging.ipynb | Audit framework implementation and validation |
| 06_bronze_audited_ingestion.ipynb | Integrated ingestion orchestration and live testing |

The extracted Python modules preserve 116 original
functions and introduce two runtime configuration functions.

Duplicate function definitions were removed without
changing the original function logic.

The extracted modules are syntax-validated. Independent
runtime testing remains pending.

The validated Databricks execution path continues to use
the utility notebooks through %run.

## 14. Operational Report

The machine-readable operational report is available at:

    docs/monitoring/operational_monitoring_report.json

File size: 5097 bytes

SHA256:

    ed4c1d789e46fa8678a95388a39acc5da33b00f2891cd882f0548b530c0ae244

The local report was verified against the original
Databricks export.

## 15. Current Limitations

- The ingestion framework assumes a single writer.
- Bronze and monitoring writes are separate Delta transactions.
- Cross-table atomicity is not guaranteed.
- Stale RUNNING execution recovery requires further implementation.
- Uncertain-write failure handling was simulation-tested.
- Independent Python module runtime testing remains pending.
- Performance measurements represent small development workloads.
- Record-count reconciliation does not establish business-level
  data quality or semantic correctness.
- Historical audit records contain explicitly documented
  unavailable or estimated execution metrics.
- Exception sanitization is best-effort and does not guarantee
  removal of every possible sensitive value.

## 16. Execution Safety

The implementation and validation notebooks contain
historical execution evidence and persistent write operations.

Do not use Run All on historical ingestion or audit notebooks.

Reusable utility notebooks should be loaded independently.

Future pipeline execution should use a controlled entry point
with explicit execution authorization.

## 17. Conclusion

CommerceLake provides a production-oriented Bronze ingestion
audit framework with execution traceability, file-level
idempotency, structured failure handling, Delta transaction
verification and operational reconciliation.

The framework establishes the monitoring foundation for
subsequent Silver transformations, data quality validation
and Gold analytical modeling.
