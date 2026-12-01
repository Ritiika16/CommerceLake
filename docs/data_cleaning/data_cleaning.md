# CommerceLake — Silver Data Cleaning and Normalization

## 1. Overview

The CommerceLake Silver cleaning layer standardizes schema-enforced Bronze records into consistent, typed, analytics-ready DataFrames using reusable PySpark transformations and versioned cleaning rules.

The cleaning layer is designed to preserve business information, financial precision, record counts, source lineage and schema integrity while normalizing supported text and categorical values.

| Configuration | Value |
|---|---|
| Project | CommerceLake |
| Environment | Development |
| Processing engine | Apache Spark / PySpark |
| Platform | Databricks Free Edition |
| Storage format | Delta Lake |
| Cleaning rule version | 1.0.0 |
| Schema contract version | 1.0.0 |
| Processing timezone | UTC |

## 2. Architecture

```text
Bronze Delta Tables
        |
        v
Schema Validation and Type Enforcement
        |
        v
Typed Source DataFrames
        |
        v
Versioned Cleaning Registry
        |
        v
Reusable Cleaning Utilities
        |
        v
Unified Cleaning Pipeline
        |
        v
Cleaned Silver DataFrames
        |
        v
Validation and Reconciliation
        |
        v
Deduplication and Delta MERGE (Step 11)
```

The cleaning stage performs transformations without physically writing Silver or quarantine tables.

## 3. Source Dataset

The pipeline was validated against fixed Bronze Delta snapshots to ensure reproducible results.

| Entity | Bronze Version | Records | Columns |
|---|---:|---:|---:|
| Customers | 7 | 1,210 | 18 |
| Products | 4 | 250 | 17 |
| Orders | 4 | 6,000 | 16 |
| Order Items | 4 | 12,024 | 20 |
| Payments | 4 | 6,000 | 18 |
| Total | — | 25,484 | 89 |

All 25,484 records successfully passed schema enforcement before cleaning.

## 4. Cleaning Strategy

The cleaning policy separates supported normalization operations from business validation, deduplication and record rejection.

### Supported Operations

| Operation | Purpose |
|---|---|
| PRESERVE | Retain the original value |
| NORMALIZE_TEXT | Normalize supported whitespace |
| NORMALIZE_OPTIONAL_TEXT | Normalize text and recognized missing-value markers |
| NORMALIZE_EMAIL | Normalize email domain casing |
| NORMALIZE_US_PHONE | Standardize supported US phone numbers and extensions |
| NORMALIZE_POSTAL_CODE | Standardize supported US postal codes |
| NORMALIZE_CURRENCY | Normalize supported three-letter currency codes |
| NORMALIZE_CATEGORY | Map recognized categorical values to canonical representations |

### Cleaning Registry

The versioned registry defines cleaning operations, data types, nullability and protection policies for every registered column.

| Registry Metric | Count |
|---|---:|
| Registered entities | 5 |
| Registered columns | 89 |
| Active cleaning columns | 23 |
| Preserved columns | 66 |
| Supported operations | 8 |
| Canonical category definitions | 9 |

## 5. Entity-Level Cleaning Rules

### Customers

- Normalize first and last names.
- Normalize email domain casing while preserving the local part.
- Standardize supported US phone numbers.
- Preserve phone extension digits.
- Normalize optional city and state values.
- Standardize supported US postal codes.
- Normalize country and customer segment categories.

### Products

- Normalize product names.
- Standardize recognized product categories and brands.
- Normalize currency codes.
- Preserve SKU, prices, stock quantities and timestamps.

### Orders

- Standardize order status and sales channel.
- Normalize currency codes.
- Normalize optional shipping city and state values.
- Standardize recognized shipping country values.
- Preserve identifiers and order timestamps.

### Order Items

- Normalize currency codes.
- Preserve quantities, prices, discounts, costs and profit amounts.

### Payments

- Standardize payment methods and payment statuses.
- Normalize currency codes.
- Preserve payment amounts, refund amounts and timestamps.

## 6. Data Protection Policies

The cleaning pipeline preserves:

- Primary and foreign keys.
- Original record counts.
- Financial and numeric values.
- Boolean values and timestamps.
- Schema column ordering and data types.
- Required field integrity.
- Original ingestion metadata and record hashes.

The following Bronze metadata columns are retained:

```text
_ingestion_timestamp
_source_file
_batch_id
_pipeline_run_id
_record_hash
```

The original record hash remains a source-lineage identifier and is not recalculated from cleaned values.

Unsupported categorical values and unsupported phone formats are preserved for subsequent data quality evaluation.

The cleaning stage does not perform record deletion, financial imputation, deduplication or physical table writes.

## 7. Reusable Module Architecture

```text
src/transformations/
├── schema_registry.py
├── type_conversions.py
├── schema_enforcement.py
├── cleaning_registry.py
├── cleaning_utils.py
└── cleaning_pipeline.py
```

| Cleaning Module | Functions | Responsibility |
|---|---:|---|
| cleaning_registry.py | 4 | Load and expose versioned cleaning rules |
| cleaning_utils.py | 15 | Execute reusable normalization transformations |
| cleaning_pipeline.py | 6 | Execute entity cleaning, metrics and pipeline orchestration |
| Total | 25 | Reusable cleaning functionality |

The cleaning utilities also contain three reusable phone normalization constants.

The modules use native Spark column expressions for normalization rather than Python row-by-row UDFs.

## 8. Pipeline Execution

The unified cleaning pipeline accepts a dictionary of schema-enforced Spark DataFrames.

```python
from src.transformations.cleaning_pipeline import (
    run_unified_cleaning_pipeline
)

result = run_unified_cleaning_pipeline(
    typed_source_dfs
)

summary = result["pipeline_summary"]
cleaned_dfs = result["cleaned_dfs"]
entity_reports = result["entity_reports"]
errors = result["errors"]
```

The pipeline returns:

- Consolidated execution summary.
- Cleaned DataFrames for successful entities.
- Entity-level cleaning metrics.
- Execution errors.

The pipeline supports fail-fast processing and retains successfully processed entity outputs when a subsequent entity fails.

## 9. Cleaning Metrics

| Entity | Source Records | Cleaned Records | Changed Records | Unchanged Records |
|---|---:|---:|---:|---:|
| Customers | 1,210 | 1,210 | 1,009 | 201 |
| Products | 250 | 250 | 0 | 250 |
| Orders | 6,000 | 6,000 | 0 | 6,000 |
| Order Items | 12,024 | 12,024 | 0 | 12,024 |
| Payments | 6,000 | 6,000 | 0 | 6,000 |
| Total | 25,484 | 25,484 | 1,009 | 24,475 |

### Consolidated Results

| Metric | Result |
|---|---:|
| Record preservation | 100% |
| Changed records | 1,009 |
| Changed record percentage | 3.96% |
| Unchanged records | 24,475 |
| Protected value changes | 0 |
| New null values | 0 |
| Schema-rejected source records | 0 |
| Failed entities | 0 |
| Physical database writes | 0 |

All observed changes in the development dataset resulted from customer phone normalization.

Other supported cleaning operations were validated using synthetic dirty-data and edge-case fixtures.

## 10. Financial Reconciliation

Exact decimal comparisons were used to verify numeric preservation.

| Metric | Preserved Value |
|---|---:|
| Gross order item amount | $7,477,800.98 |
| Discount amount | $380,285.32 |
| Net order item amount | $7,097,515.66 |
| Total cost | $4,662,571.04 |
| Order item profit amount | $2,434,944.62 |
| Payment order amount | $7,097,515.66 |
| Paid amount | $6,395,496.18 |
| Refund amount | $371,387.12 |
| Net payment amount | $6,024,109.06 |

All 16 numeric totals were preserved exactly.

The aggregate difference between order item net amounts and payment order amounts was $0.00.

All 5,684 optional refund-date null values were preserved.

These figures describe the synthetic development dataset and should not be interpreted as recognized business revenue.

## 11. Testing and Validation

### Original Notebook Validation

| Validation Category | Passed Checks |
|---|---:|
| Cleaning utility validation | 365/365 |
| Individual entity validation | 61/61 |
| Unified pipeline validation | 72/72 |
| Regression and edge-case validation | 93/93 |
| Final dataset reconciliation | 37/37 |
| Total | 628/628 |

The regression suite covered 13 scenarios, including dirty records, unsupported values, empty DataFrames, invalid pipeline inputs and controlled processing failures.

### Independent Module Validation

The extracted Python modules were packaged and independently executed in a separate Databricks notebook.

| Validation Category | Passed Checks |
|---|---:|
| Local module imports | 58/58 |
| Runtime package integrity | 17/17 |
| Runtime initialization | 21/21 |
| Utility runtime execution | 88/88 |
| Context-aware normalization and dispatcher | 117/117 |
| Source preparation | 46/46 |
| Unified pipeline internal validation | 40/40 |
| Final runtime reconciliation | 94/94 |
| Total | 481/481 |

The independent runtime reproduced the original cleaning results without executing the original cleaning notebook.

The two validation inventories contain overlapping coverage and are not counts of distinct test scenarios.

### Additional Artifact Validation

| Validation Category | Passed Checks |
|---|---:|
| Original artifact export integrity | 25/25 |
| Runtime report export integrity | 10/10 |
| Final local readiness | 27/27 |

## 12. Runtime Execution Results

| Metric | Result |
|---|---|
| Spark runtime | 4.2.0 |
| Execution ID | 22d868d1-6f37-493e-b0c7-06fbc2ba8a44 |
| Validation ID | 60d4111d-e4fc-443b-9fc4-3ed3bd6064fa |
| Source preparation duration | 28.3503 seconds |
| Cleaning pipeline duration | 60.1902 seconds |
| Final reconciliation duration | 24.8807 seconds |
| Successful entities | 5/5 |
| Execution status | SUCCESS |

Execution durations are observed development-environment measurements, not production performance guarantees.

## 13. Bronze Data Integrity

All five Bronze tables were verified after independent runtime execution.

The following properties remained unchanged:

- Delta table versions.
- Record counts.
- Exact record content.

No physical database writes were performed during cleaning.

## 14. Project Artifacts

```text
docs/data_cleaning/
├── artifact_manifest.json
├── cleaning_registry.json
├── cleaning_regression_report.json
├── cleaning_validation_report.json
├── cleaning_runtime_validation_report.json
└── data_cleaning.md

notebooks/silver/
├── 09_silver_data_cleaning.ipynb
└── 10_cleaning_runtime_validation.ipynb
```

The original artifact manifest describes the three original JSON payloads. The independent runtime report was exported separately.

The runtime validation report has the following verified properties:

```text
Size: 27987 bytes
SHA-256:
8e1e1c40d9fa193383aef5a30a393940fc7c0ffbce6cabd8a9cd0875ae37bc2b
```

Git attributes disable text normalization for the exported JSON artifacts to preserve their original bytes and checksums.

## 15. Limitations and Future Improvements

- Validation was performed against 25,484 synthetic development records, not the full target dataset.
- Cleaning metrics currently assume unique, non-null primary keys.
- Unsupported values are preserved for later business-rule validation.
- Empty DataFrame coverage focuses on the registered cleaning dispatcher.
- Aggregate financial reconciliation does not establish per-order financial consistency.
- Fixed-version reproducibility depends on Delta snapshot retention.
- Independent Spark execution was validated in Databricks rather than relying on local Windows Spark execution.
- Physical Silver persistence, duplicate resolution and incremental upserts are deferred to Step 11.
- Business-rule quality checks and quarantine handling are deferred to Step 12.

## 16. Conclusion

The CommerceLake cleaning layer provides a reusable, versioned and independently validated transformation framework across five retail entities.

The implementation preserved all 25,484 source records, normalized 1,009 customer records, maintained exact financial precision and retained complete Bronze ingestion lineage.

The cleaned DataFrames provide the foundation for deterministic deduplication, incremental Delta MERGE operations and subsequent data quality enforcement.