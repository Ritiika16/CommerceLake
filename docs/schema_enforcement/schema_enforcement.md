# CommerceLake - Silver Schema Definition and Enforcement

## 1. Overview

Schema enforcement is the first transformation stage between
the Bronze and Silver layers of CommerceLake.

It converts raw source records into explicitly typed,
validated and analytics-compatible records while preserving
source metadata and traceability.

Schema contract version: 1.0.0

## 2. Architecture

```mermaid
flowchart TD
    A[Bronze Delta Tables] --> B[Input Schema Validation]
    R[Centralized Schema Registry] --> B
    R --> C[Safe Type Conversion]
    B --> C
    C --> D[Required Field Validation]
    D --> E[Structured Error Generation]
    E --> F{Record Valid?}
    F -->|Yes| G[Typed Valid Records]
    F -->|No| H[Rejected Records]
    G --> I[Target Schema Validation]
    H --> J[Rejection Diagnostics]
    I --> K[Record Reconciliation]
    J --> K
    K --> L[Execution Report]
```

Step 9 produces validated DataFrames and execution reports.
Physical Silver and quarantine persistence is handled in
subsequent pipeline stages.

## 3. Registered Business Entities

| Entity | Business Columns | Metadata Columns | Total Columns |
|---|---:|---:|---:|
| Customers | 13 | 5 | 18 |
| Products | 12 | 5 | 17 |
| Orders | 11 | 5 | 16 |
| Order Items | 15 | 5 | 20 |
| Payments | 13 | 5 | 18 |
| Total | 64 | 25 | 89 |

### Schema Contract Statistics

- Registered entities: 5
- Business columns: 64
- Metadata columns: 25
- Total schema columns: 89
- Required columns: 78
- Optional columns: 11
- Typed conversion columns: 31
- Logical primary keys: 5
- Logical foreign key relationships: 4
- Bronze and Silver schema fingerprints: 10

Primary and foreign keys are logical schema contracts.
Uniqueness and referential integrity enforcement are
handled in subsequent transformation and quality stages.

## 4. Schema Enforcement Policy

The schema enforcement engine follows these principles:

- Explicit schemas instead of automatic schema inference.
- Reject missing and unexpected source columns.
- Reject duplicate and case-insensitive column collisions.
- Validate source data types against registered Bronze schemas.
- Permit source column reordering.
- Enforce target Silver column ordering.
- Disable automatic schema evolution.
- Reject invalid type conversions.
- Reject null values in required fields.
- Allow null values in optional fields.
- Reject decimal overflow and precision loss.
- Preserve original Bronze records.
- Preserve all ingestion metadata.
- Use UTC for timestamp interpretation.
- Prevent silent record loss.

Physical Spark nullability is reported separately from
logical required-field validation.

## 5. Standard Data Types

| Data Category | Spark Data Type |
|---|---|
| Identifiers | StringType |
| Text | StringType |
| Postal codes | StringType |
| Phone numbers | StringType |
| Boolean flags | BooleanType |
| Quantities | IntegerType |
| Monetary values | DecimalType(18,2) |
| Percentages | DecimalType(5,2) |
| Timestamps | TimestampType |

Monetary values use fixed-precision decimal types rather
than floating-point types to preserve financial accuracy.

## 6. Centralized Schema Registry

Implementation:

`src/transformations/schema_registry.py`

Registry artifact:

`docs/schema_enforcement/schema_registry.json`

The registry provides:

- Versioned entity-level schema contracts.
- Bronze, business and Silver schema definitions.
- Required and optional column inventories.
- Type conversion specifications.
- Logical primary and foreign key definitions.
- Source, target and quarantine table references.
- SHA256 schema fingerprints.
- Defensive copying of schema contracts.
- Registry document and relationship validation.

The registry artifact is loaded and validated during
standalone module initialization.

## 7. Safe Type Conversion

Implementation:

`src/transformations/type_conversions.py`

Supported conversion categories:

### Boolean Conversion

Accepts supported true, false, 1 and 0 representations.
Rejects blank and unsupported Boolean values.

### Integer Conversion

Validates signed integer formats and detects overflow.
Rejects fractional and unsupported numeric representations.

### Decimal Conversion

Enforces target precision and scale.
Rejects overflow, invalid numeric formats and precision loss.

Additional trailing zeroes may be accepted when they do
not change the represented numeric value.

### Timestamp Conversion

Supports the explicitly configured timestamp formats,
including ISO timestamps with timezone information and
supported space-separated UTC timestamps.

Unsupported or malformed timestamp values are rejected.

### Context-Aware Missing Value Handling

The exact source refund_date value "NaN" is normalized
to null only when the registered payment conditions permit
a missing refund date.

The conversion checks the payment status and strictly
validated zero refund amount.

This prevents invalid refund records from being silently
accepted through broad missing-value normalization.

## 8. Schema Enforcement Engine

Implementation:

`src/transformations/schema_enforcement.py`

Main entry point:

```python
enforce_silver_schema(source_df, entity)
```

The engine performs:

1. Input schema validation.
2. Typed conversion projection.
3. Required-field validation.
4. Structured error generation.
5. Valid and rejected record separation.
6. Record reconciliation.
7. Target schema validation.
8. Execution status and metrics generation.

The implementation uses native Spark expressions rather
than Python user-defined functions.

### Execution Statuses

- SUCCESS
- SUCCESS_WITH_REJECTIONS
- ALL_RECORDS_REJECTED
- EMPTY_INPUT

Structural schema failures are reported through a dedicated
input schema validation exception.

## 9. Error Classification

### Structural Errors

- MISSING_COLUMNS
- UNEXPECTED_COLUMNS
- DUPLICATE_COLUMNS
- CASE_INSENSITIVE_COLLISION
- MISSING_METADATA_COLUMNS
- SOURCE_TYPE_MISMATCH

### Record-Level Error Categories

- CONVERSION
- REQUIRED_FIELD

Structured record errors identify the affected column,
error category, error code, error message and whether the
column belongs to ingestion metadata.

Redundant required-field errors are suppressed when a
conversion failure already explains the invalid value.

## 10. Bronze Metadata Preservation

The following metadata fields are preserved:

- _ingestion_timestamp
- _source_file
- _batch_id
- _pipeline_run_id
- _record_hash

The original Bronze record hash remains unchanged.

It represents the original source record rather than
a newly calculated Silver record hash.

## 11. Full Bronze Dataset Validation

| Entity | Input Records | Accepted | Rejected |
|---|---:|---:|---:|
| Customers | 1210 | 1210 | 0 |
| Products | 250 | 250 | 0 |
| Orders | 6000 | 6000 | 0 |
| Order Items | 12024 | 12024 | 0 |
| Payments | 6000 | 6000 | 0 |
| Total | 25484 | 25484 | 0 |

Additional validation results:

- Conversion values evaluated: 203394
- Valid non-null converted values: 197710
- Context-aware missing refund dates normalized: 5684
- Invalid conversions in the full Bronze dataset: 0
- Required values evaluated: 434210
- Financial aggregate reconciliation checks: 13
- Full Bronze enforcement validation checks: 144/144
- Physical database writes: 0

The validation confirmed schema compatibility and record
preservation. It does not establish that all records satisfy
future business-level data quality rules.

## 12. Financial Reconciliation

| Metric | Amount (USD) |
|---|---:|
| Gross order item amount | 7477800.98 |
| Discount amount | 380285.32 |
| Net order item amount | 7097515.66 |
| Total cost | 4662571.04 |
| Profit amount | 2434944.62 |
| Payment order amount | 7097515.66 |
| Paid amount | 6395496.18 |
| Refund amount | 371387.12 |
| Net payment amount | 6024109.06 |

Financial aggregates were preserved during schema
conversion and validation.

## 13. Regression Testing

| Metric | Result |
|---|---:|
| Standard regression scenarios | 78 |
| Structural regression scenarios | 10 |
| Total regression scenarios | 88/88 passed |
| Regression execution checks | 996/996 passed |
| Synthetic input records | 89 |
| Valid records | 40 |
| Rejected records | 49 |
| Structured errors | 64 |
| Conversion errors | 38 |
| Required-field errors | 26 |
| Unknown record statuses | 0 |

The regression suite covers valid inputs, invalid formats,
overflow, precision loss, required nulls, structural schema
failures, mixed records and empty input scenarios.

Evidence:

`docs/schema_enforcement/schema_regression_report.json`

## 14. Standalone Runtime Validation

| Validation Category | Result |
|---|---:|
| Conversion utility checks | 200/200 |
| Enforcement checks | 189/189 |
| External runtime checks | 389/389 |
| Internal reconciliation checks | 49/49 |
| Final runtime reconciliation | 13/13 |

All five standalone entity schema enforcement paths were
validated across the local and Databricks environments.

Evidence:

`docs/schema_enforcement/runtime_validation_report.json`

## 15. Artifact and Configuration Validation

| Validation Category | Result |
|---|---:|
| Standalone registry validation | 83/83 |
| Notebook-to-module AST parity | 47/47 |
| Cross-module dependency checks | 48/48 |
| Artifact integrity checks | 194/194 |
| Dependency and Git configuration checks | 96/96 |
| Final readiness checks | 46/46 |

These categories contain some overlapping checks and should
not be interpreted as independent unique test totals.

SHA256 checksums protect the integrity of exported evidence.

Git attributes disable automatic text normalization for
the protected JSON artifacts.

The original artifact manifest covers the two artifacts
exported at the time of its creation. The runtime report
was generated later and validated separately.

## 16. Development Environments

### Local Development

- Operating system: Windows 11
- Python: 3.12.10
- Java: OpenJDK 17
- PySpark: 4.0.1
- Py4J: 0.10.9.9

### Databricks Validation

- Databricks Free Edition
- Python: 3.12.3
- PySpark: 4.3.0.dev0
- Spark: 4.2.0
- Unity Catalog
- Delta Lake

Local and cloud runtime versions differ.

### Dependency Installation

For local development:

```powershell
python -m pip install -r requirements-local.txt
```

For reproducing the tested local package versions:

```powershell
python -m pip install -r requirements-lock.txt
```

The lock file contains 15 pinned package versions.
It does not include package hashes or system dependencies.

Do not install the local PySpark requirements over
Databricks-managed Spark.

## 17. Implementation Artifacts

### Notebooks

- notebooks/silver/07_silver_schema_enforcement.ipynb
- notebooks/silver/08_schema_runtime_validation.ipynb

### Reusable Modules

- src/transformations/schema_registry.py
- src/transformations/type_conversions.py
- src/transformations/schema_enforcement.py

### Evidence

- docs/schema_enforcement/schema_registry.json
- docs/schema_enforcement/schema_regression_report.json
- docs/schema_enforcement/runtime_validation_report.json
- docs/schema_enforcement/artifact_manifest.json

### Dependency Configuration

- requirements.txt
- requirements-local.txt
- requirements-lock.txt

## 18. Known Limitations

- Local Windows Spark Python worker failures were observed.
- Local JVM heap exhaustion occurred during integration testing.
- The remaining entity runtime tests were completed on Databricks.
- Local and Databricks Spark runtime versions are different.
- Local runtime evidence was consolidated from previous successful
  execution outputs rather than rerunning every test.
- A test harness expected-count discrepancy was identified and
  corrected during runtime validation.
- Fresh-environment dependency installation has not been
  independently tested.
- The tested datasets do not establish production-scale performance.
- Automatic schema evolution is intentionally disabled in Step 9.
- Logical primary and foreign key declarations do not independently
  enforce uniqueness or referential integrity.
- Physical Silver and quarantine tables are not written in Step 9.

## 19. Next Pipeline Stages

- Step 10: Data cleaning and normalization.
- Step 11: Deduplication and Delta MERGE.
- Step 12: Data quality checks and quarantine handling.

These stages extend schema-compatible records into
business-valid, persistent Silver datasets.
