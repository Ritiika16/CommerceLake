# CommerceLake Silver Data Quality Framework

## Overview

A PySpark-based data quality framework for the Silver layer
of the CommerceLake medallion lakehouse.

The framework supports record validation, dataset validation,
referential integrity, financial reconciliation, quality gate
routing and quarantine preparation.

## Implemented capabilities

- Registry-driven quality contracts.
- Null, blank, domain and numeric range validation.
- Timestamp and schema consistency validation.
- Primary key and dataset uniqueness validation.
- Cross-entity foreign key validation.
- Exact decimal financial calculations.
- Unified quality evaluation and decision routing.
- Quarantine record and violation preparation.
- Idempotent quarantine write planning.
- Shadow integration with Silver Delta MERGE.
- Monitoring report generation.
- Controlled regression and reconciliation testing.

## Validated scale

| Metric | Result |
|---|---:|
| Silver entities | 5 |
| Silver records | 25,484 |
| Registered quality rules | 198 |
| Canonical quality evaluations | 1,136,037 |
| PASS evaluations | 1,100,669 |
| SKIP evaluations | 35,368 |
| FAIL evaluations | 0 |
| ERROR evaluations | 0 |
| Exported Python modules | 17 |
| Exported implementation functions | 334 |
| Custom exception classes | 47 |
| Runtime bindings | 79 |
| Exported-module regression assertions | 1,195 |
| Failed regression assertions | 0 |
| Persistent tables preserved | 11 |

The canonical evaluation metrics include registered rules
and diagnostic evaluations.

## Operating mode

The framework is validated for controlled shadow and test
execution. Production enforcement remains disabled.

The package requires explicit runtime configuration and
integration with the existing CommerceLake transformation
modules.

See architecture.md, runtime_configuration.md,
quality_rule_catalog.md and limitations.md.
