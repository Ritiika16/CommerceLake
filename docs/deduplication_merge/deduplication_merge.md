# Silver Layer - Deduplication and Delta MERGE

## Project Overview

CommerceLake is an end-to-end data lakehouse implemented
using Databricks, PySpark, Delta Lake, Unity Catalog
and Medallion Architecture.

Step 11 implements deterministic deduplication,
incremental Delta MERGE, transaction reconciliation
and reusable Silver transformation utilities.

## Architecture

    Bronze Delta Tables
            |
    Schema Enforcement
            |
    Cleaning and Normalization
            |
    Business Key and Version Validation
            |
    Deterministic Deduplication
            |
    MERGE Action Classification
            |
    Conditional Delta MERGE
            |
    Silver Delta Tables
            |
    Transaction Reconciliation
            |
    Operational Validation Reports

Rejected and conflicting records are identified during
deduplication. Persistent quarantine integration is
addressed in Step 12.

## Supported Entities

| Entity | Silver Records |
|---|---:|
| Customers | 1210 |
| Products | 250 |
| Orders | 6000 |
| Order Items | 12024 |
| Payments | 6000 |
| Total | 25484 |

## Deduplication Strategy

- Business key validation.
- Business version validation.
- Business content fingerprinting.
- Exact duplicate identification.
- Deterministic record ranking.
- Latest business version selection.
- Superseded record identification.
- Same-version business content conflict detection.
- Input and output reconciliation.
- Entity-specific deduplication contracts.

Conflicting records are identified rather than
silently resolved through arbitrary record selection.

## Delta MERGE Strategy

| Action | Description |
|---|---|
| INSERT | Business key does not exist in target |
| UPDATE | Incoming business version is newer |
| SKIP_STALE | Incoming business version is older |
| SKIP_UNCHANGED | Same version and business content |
| VERSION_CONFLICT | Same version but different content |

Physical MERGE execution is restricted to eligible
insert and update records.

Business-record deletions are not performed during
the tested MERGE workflow.

## Transaction Safety

- Target table identity validation.
- Target Delta version validation.
- Pinned Delta snapshots.
- MERGE execution guards.
- Expected post-MERGE dataset construction.
- Transaction history reconciliation.
- Insert, update and delete metric reconciliation.
- Protected-record validation.
- Maintenance transaction verification.
- Uncertain-write detection.

Physical table identities are supplied at runtime
rather than hardcoded into reusable module sources.

## Incremental Validation

An isolated synthetic customer batch was used to
validate incremental processing behavior.

| Metric | Result |
|---|---:|
| Input records | 9 |
| Retained records | 5 |
| Exact duplicates | 1 |
| Superseded records | 1 |
| Source version conflicts | 2 |
| Inserted records | 1 |
| Updated records | 1 |
| Stale records skipped | 1 |
| Unchanged records skipped | 1 |
| Target version conflicts | 1 |
| Deleted records | 0 |

Physical incremental MERGE testing was performed
using the original notebook implementation.

## Idempotency Validation

A full production replay classified all 25484
records as unchanged.

The tested no-change replay resulted in:

- Zero physical MERGE executions.
- Zero additional Delta transactions.
- Zero uncertain writes.
- Preservation of all five production Silver tables.

## Observed Execution Metrics

| Execution Mode | Duration Seconds |
|---|---:|
| Initial Silver loading | 475.9848 |
| Dry-run planning and validation | 15.9124 |
| No-change replay execution | 11.8807 |

The observed duration reduction between initial
loading and no-change replay execution was 97.50 percent.

These observations represent different workloads,
not a controlled performance benchmark.
Replay execution duration excludes planning.

## Reusable Python Modules

| Module | Responsibility |
|---|---|
| deduplication_utils.py | Deterministic deduplication |
| merge_utils.py | MERGE planning and reconciliation |
| merge_pipeline.py | Multi-entity orchestration |
| merge_registry.py | Static configuration |
| merge_exceptions.py | Shared exceptions |
| silver_table_utils.py | Table metadata and schema utilities |

The exported implementation contains:

- 6 reusable Python modules.
- 85 reusable functions.
- 30 static configuration objects.
- 6 shared exception classes.
- 6715 generated source lines.

Initial provisioning and notebook-specific validation
functions remain in the original notebook.

## Module Runtime Configuration

The exported modules require the existing CommerceLake
schema registry and compatible PySpark and Delta Lake
runtime dependencies.

Example initialization:

    from copy import deepcopy
    from src.transformations import silver_table_utils
    from src.transformations import merge_utils

    silver_table_utils.configure_runtime(
        spark_value=spark
    )

    merge_utils.configure_runtime(
        merge_target_registry_value=deepcopy(
            runtime_merge_target_registry
        ),
        spark_value=spark
    )

The runtime target registry must be constructed
and validated for the intended environment.

## Validation Evidence

| Validation Stage | Passed | Total |
|---|---:|---:|
| Source inventory | 7 | 7 |
| Dependency analysis | 8 | 8 |
| Source resolution | 10 | 10 |
| Export boundary | 11 | 11 |
| Module generation | 12 | 12 |
| Module runtime validation | 382 | 382 |
| Behavioral regression | 140 | 140 |
| Archive integrity | 30 | 30 |
| Physical export final checks | 12 | 12 |

Validation counts represent executed checks,
not unique automated unit tests.

## Exported Module Validation Scope

The reusable modules were validated for:

- Python syntax and module imports.
- Function availability and signatures.
- Global dependency resolution.
- Static configuration equivalence.
- Exception behavior.
- Entity contract equivalence.
- Production table metadata and schemas.
- MERGE planning and dry-run behavioral equivalence.
- Source and archive integrity.

All five entities passed exported-module dry-run
regression testing.

Independent physical MERGE execution using the
exported modules was not performed.

Complete deduplication algorithm regression using
the exported modules was not independently repeated.
Deduplication input validation was tested.

Broader automated integration testing remains
within the original project roadmap.

## Production Storage Preservation

The production Silver layer contains 25484 records
across five Delta tables.

All five tables remained at Delta version 1 during
exported-module regression and module archive export.

No production Delta writes were requested during
module behavioral regression.

## Validation Artifacts

- incremental_merge_report.json
- idempotency_validation_report.json
- performance_validation_report.json
- consolidated_silver_report.json
- module_export_validation_report.json
- artifact_manifest.json

These artifacts preserve validation results,
operational metrics and export integrity evidence.

## Next Roadmap Step

Step 12 - Add data quality checks and quarantine records.
