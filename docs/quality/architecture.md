# Silver Data Quality Architecture

## Pipeline integration

    Bronze Delta Tables
           |
           v
    Schema Enforcement
           |
           v
    Cleaning and Normalization
           |
           v
    Deterministic Deduplication
           |
           v
    Quality Evaluation Engine
           |
           +-- Record Validation
           +-- Dataset Validation
           +-- Referential Validation
           +-- Financial Validation
           |
           v
       Quality Gate
        /        \
       v          v
    Accepted    Rejected
       |          |
       v          v
    Silver      Quarantine
    MERGE       Preparation
    Planning    and Planning
       |          |
       +----+-----+
            |
            v
    Monitoring Evidence

The diagram represents the intended integrated pipeline.
Current integration operates in shadow or test mode
without production write authorization.

## Module architecture

The package uses a shared implementation core with
domain facades to avoid circular imports.

| Module | Responsibility |
|---|---|
| registry.py | Static contracts and configuration |
| exceptions.py | Typed framework exceptions |
| runtime.py | Runtime dependency injection |
| _core.py | Shared implementation functions |
| common.py | Shared validation utilities |
| contracts.py | Quality contract access |
| record_validation.py | Record-level validation |
| dataset_validation.py | Dataset-level validation |
| referential_validation.py | Foreign key validation |
| financial_validation.py | Financial calculations |
| execution_engine.py | Unified quality execution |
| quarantine.py | Quarantine contracts |
| quarantine_persistence.py | Preparation and planning |
| quality_gate.py | Quality decisions and routing |
| monitoring.py | Monitoring evidence |
| regression.py | Regression utilities |
| __init__.py | Public package interfaces |

## Dependency direction

Domain facades depend on the shared implementation core.
The core depends on registry, exceptions and injected
runtime values. Exceptions depend on the registry.

## Quarantine planning

Quarantine records and rule violations are prepared
separately. Stable identifiers and immutable content
comparisons support idempotent write planning.

The exported-module replay test used simulated committed
DataFrames and planned zero additional inserts.
