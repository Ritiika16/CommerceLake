"""
CommerceLake unified Silver cleaning pipeline.

Provides entity-level execution, cleaning metrics,
record reconciliation, protected-value validation
and fail-fast pipeline orchestration.

This module performs DataFrame transformations
without physical database writes.
"""

from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
from time import perf_counter
from uuid import uuid4

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.transformations import schema_registry

from src.transformations.cleaning_registry import (
    PROJECT_NAME,
    ENVIRONMENT,
    CLEANING_RULE_VERSION,
    SCHEMA_CONTRACT_VERSION,
    CLEANING_POLICY,
    SUPPORTED_CLEANING_OPERATIONS,
    OPTIONAL_TEXT_MISSING_MARKERS,
    CANONICAL_CATEGORY_VALUES,
    CATEGORY_ALIASES,
    ENTITY_CLEANING_RULES,
    METADATA_COLUMNS,
    CLEANING_REGISTRY,
    ENTITIES,
    get_cleaning_contract,
    get_column_cleaning_rule,
    get_active_cleaning_columns,
    get_preserved_cleaning_columns
)

from src.transformations.cleaning_utils import (
    resolve_cleaning_column,
    normalize_whitespace,
    is_optional_missing_text,
    normalize_required_text,
    normalize_optional_text,
    normalize_email,
    normalize_postal_code,
    normalize_us_phone,
    normalize_currency,
    build_category_mapping,
    normalize_category,
    validate_cleaning_input_schema,
    dispatch_cleaning_operation,
    build_cleaning_projection,
    apply_registered_cleaning
)

ENTITY_PRIMARY_KEYS = {}

for entity in ENTITIES:

    primary_keys = schema_registry.get_primary_keys(
        entity
    )

    if len(primary_keys) != 1:

        raise ValueError(
            f"Expected a single primary key: {entity}"
        )

    ENTITY_PRIMARY_KEYS[entity] = primary_keys[0]


def count_condition(condition):

    return F.coalesce(
        F.sum(
            F.when(condition, 1).otherwise(0)
        ),
        F.lit(0)
    ).cast("long")


def cleaning_dataframes_equal(left_df, right_df):
    """
    Compare DataFrame contents using multiset equality.

    Preserves duplicate record semantics and does not
    depend on physical row ordering.
    """

    if left_df.columns != right_df.columns:
        return False

    if [
        field.dataType
        for field in left_df.schema.fields
    ] != [
        field.dataType
        for field in right_df.schema.fields
    ]:
        return False

    left_difference = (
        left_df.exceptAll(right_df)
        .limit(1)
        .count()
    )

    right_difference = (
        right_df.exceptAll(left_df)
        .limit(1)
        .count()
    )

    return (
        left_difference == 0
        and right_difference == 0
    )


def count_required_nulls(df, entity):

    contract = schema_registry.get_schema_contract(
        entity
    )

    required_columns = contract["required_columns"]

    expressions = [

        F.coalesce(
            F.sum(
                F.when(
                    F.col(column_name).isNull(),
                    1
                ).otherwise(0)
            ),
            F.lit(0)
        ).alias(column_name)

        for column_name in required_columns
    ]

    return df.agg(*expressions).first().asDict()


def calculate_entity_cleaning_metrics(
    source_df,
    cleaned_df,
    entity
):
    """
    Calculate record-level and column-level
    cleaning metrics using null-safe comparisons.

    Requires non-null, unique primary keys.
    """

    contract = get_cleaning_contract(entity)

    primary_keys = contract["primary_keys"]

    active_columns = get_active_cleaning_columns(
        entity
    )

    preserved_columns = (
        get_preserved_cleaning_columns(entity)
    )

    source_count = source_df.count()

    cleaned_count = cleaned_df.count()

    # Validate primary key uniqueness before joining.

    for name, df in [
        ("source", source_df),
        ("cleaned", cleaned_df)
    ]:

        null_key_condition = F.lit(False)

        for key in primary_keys:

            null_key_condition = (
                null_key_condition
                | F.col(key).isNull()
            )

        assert (
            df.filter(null_key_condition)
            .limit(1)
            .count() == 0
        ), f"Null primary key in {name}: {entity}"

        assert (
            df.groupBy(*primary_keys)
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count() == 0
        ), f"Duplicate primary key in {name}: {entity}"

    # Join source and cleaned records by primary key.

    comparison_df = (
        source_df.alias("src")

        .join(
            cleaned_df.alias("dst"),
            on=primary_keys,
            how="inner"
        )
    )

    metric_expressions = [
        F.count(F.lit(1)).alias("matched_records")
    ]

    any_active_change = F.lit(False)

    # Calculate changes for each active column.

    for column_name in active_columns:

        source_value = F.col(
            f"src.{column_name}"
        )

        cleaned_value = F.col(
            f"dst.{column_name}"
        )

        changed = ~source_value.eqNullSafe(
            cleaned_value
        )

        any_active_change = (
            any_active_change | changed
        )

        metric_expressions.extend([

            count_condition(changed).alias(
                f"{column_name}__changed"
            ),

            count_condition(
                source_value.isNull()
            ).alias(
                f"{column_name}__null_before"
            ),

            count_condition(
                cleaned_value.isNull()
            ).alias(
                f"{column_name}__null_after"
            ),

            count_condition(
                source_value.isNotNull()
                & cleaned_value.isNull()
            ).alias(
                f"{column_name}__new_null"
            )
        ])

    # Validate all preserved columns.

    for column_name in preserved_columns:

        changed = ~F.col(
            f"src.{column_name}"
        ).eqNullSafe(
            F.col(f"dst.{column_name}")
        )

        metric_expressions.append(

            count_condition(changed).alias(
                f"{column_name}__protected_changed"
            )
        )

    metric_expressions.append(

        count_condition(
            any_active_change
        ).alias("changed_records")
    )

    metrics = (
        comparison_df
        .agg(*metric_expressions)
        .first()
        .asDict()
    )

    column_metrics = []

    for column_name in active_columns:

        column_metrics.append({

            "column": column_name,

            "operation": contract[
                "column_rules"
            ][column_name]["operation"],

            "changed_values": metrics[
                f"{column_name}__changed"
            ],

            "null_before": metrics[
                f"{column_name}__null_before"
            ],

            "null_after": metrics[
                f"{column_name}__null_after"
            ],

            "new_null_values": metrics[
                f"{column_name}__new_null"
            ]
        })

    protected_changes = {

        column_name: metrics[
            f"{column_name}__protected_changed"
        ]

        for column_name in preserved_columns
    }

    return {

        "entity": entity,

        "source_records": source_count,

        "cleaned_records": cleaned_count,

        "matched_records": metrics[
            "matched_records"
        ],

        "changed_records": metrics[
            "changed_records"
        ],

        "unchanged_records": (
            metrics["matched_records"]
            - metrics["changed_records"]
        ),

        "total_changed_values": sum(
            row["changed_values"]
            for row in column_metrics
        ),

        "total_new_null_values": sum(
            row["new_null_values"]
            for row in column_metrics
        ),

        "total_protected_changes": sum(
            protected_changes.values()
        ),

        "column_metrics": column_metrics,

        "protected_column_changes":
            protected_changes
    }


def execute_entity_cleaning(source_df, entity):
    """
    Execute registered cleaning operations and
    validate the resulting DataFrame.

    No physical database writes are performed.
    """

    started = perf_counter()

    contract = get_cleaning_contract(entity)

    cleaned_df = apply_registered_cleaning(
        source_df,
        entity
    )

    metrics = calculate_entity_cleaning_metrics(
        source_df,
        cleaned_df,
        entity
    )

    required_nulls = count_required_nulls(
        cleaned_df,
        entity
    )

    recleaned_df = apply_registered_cleaning(
        cleaned_df,
        entity
    )

    required_new_nulls = sum(

        row["new_null_values"]

        for row in metrics["column_metrics"]

        if not contract["column_rules"][
            row["column"]
        ]["nullable"]
    )

    checks = {

        "record_count_preserved": (
            metrics["source_records"]
            == metrics["cleaned_records"]
        ),

        "all_primary_keys_matched": (
            metrics["matched_records"]
            == metrics["source_records"]
        ),

        "protected_values_preserved": (
            metrics["total_protected_changes"] == 0
        ),

        "required_values_nonnull": (
            all(
                value == 0
                for value in required_nulls.values()
            )
        ),

        "required_nulls_not_introduced": (
            required_new_nulls == 0
        ),

        "output_schema_valid": (
            validate_cleaning_input_schema(
                cleaned_df,
                entity
            )["schema_valid"]
        ),

        "changed_unchanged_reconciled": (
            metrics["changed_records"]
            + metrics["unchanged_records"]
            == metrics["source_records"]
        ),

        "cleaning_idempotent": (
            cleaning_dataframes_equal(
                cleaned_df,
                recleaned_df
            )
        )
    }

    if not all(checks.values()):

        failed_checks = [
            name
            for name, passed in checks.items()
            if not passed
        ]

        raise ValueError(
            f"Cleaning validation failed for "
            f"{entity}: {failed_checks}"
        )

    metrics.update({

        "validation_checks": checks,

        "total_checks": len(checks),

        "passed_checks": sum(checks.values()),

        "failed_checks": (
            len(checks) - sum(checks.values())
        ),

        "rule_version": contract["rule_version"],

        "duration_seconds": round(
            perf_counter() - started,
            4
        ),

        "status": "SUCCESS"
    })

    return {

        "entity": entity,

        "cleaned_df": cleaned_df,

        "report": metrics
    }


def run_unified_cleaning_pipeline(source_dfs):
    """
    Execute cleaning for all registered entities.

    Features:
    - Unique execution identifier
    - Centralized rule dispatch
    - Sequential entity execution
    - Fail-fast error handling
    - Entity-level metrics
    - Pipeline-level reconciliation
    - No physical table writes
    """

    if not isinstance(source_dfs, dict):

        raise TypeError(
            "source_dfs must be a dictionary"
        )

    expected_entities = set(ENTITIES)

    supplied_entities = set(source_dfs)

    missing_entities = (
        expected_entities - supplied_entities
    )

    unexpected_entities = (
        supplied_entities - expected_entities
    )

    if missing_entities or unexpected_entities:

        raise ValueError(
            f"Invalid pipeline input. "
            f"Missing: {sorted(missing_entities)}; "
            f"Unexpected: {sorted(unexpected_entities)}"
        )

    execution_id = str(uuid4())

    started_at = datetime.now(timezone.utc)

    started = perf_counter()

    cleaned_dfs = {}

    entity_reports = {}

    errors = []

    print("=" * 75)
    print("COMMERCELAKE - UNIFIED CLEANING PIPELINE")
    print("=" * 75)

    print("Execution ID:", execution_id)

    print("Started At:", started_at.isoformat())

    print("Cleaning Rule Version:", CLEANING_RULE_VERSION)

    print("Planned Entities:", len(ENTITIES))

    # Execute entities in registered order.

    for entity in ENTITIES:

        print("\n" + "-" * 60)

        print("PROCESSING:", entity.upper())

        print("-" * 60)

        try:

            result = execute_entity_cleaning(
                source_dfs[entity],
                entity
            )

            cleaned_dfs[entity] = (
                result["cleaned_df"]
            )

            entity_reports[entity] = (
                result["report"]
            )

            report = result["report"]

            print(
                "Source Records:",
                report["source_records"]
            )

            print(
                "Cleaned Records:",
                report["cleaned_records"]
            )

            print(
                "Changed Records:",
                report["changed_records"]
            )

            print(
                "Protected Changes:",
                report["total_protected_changes"]
            )

            print(
                "Validation Checks:",
                f"{report['passed_checks']}/"
                f"{report['total_checks']}"
            )

            print(
                "Duration Seconds:",
                report["duration_seconds"]
            )

            print("Status: SUCCESS")

        except Exception as error:

            errors.append({

                "entity": entity,

                "error_type": type(error).__name__,

                "error_message": str(error)[:1000]
            })

            print(
                f"[FAIL] {entity}: "
                f"{type(error).__name__}"
            )

            # Stop processing after the first failure.
            break

    completed_at = datetime.now(timezone.utc)

    successful_entities = len(entity_reports)

    failed_entities = len(errors)

    unprocessed_entities = (
        len(ENTITIES)
        - successful_entities
        - failed_entities
    )

    summary = {

        "execution_id": execution_id,

        "pipeline_name": (
            "commercelake_silver_cleaning"
        ),

        "cleaning_rule_version": (
            CLEANING_RULE_VERSION
        ),

        "schema_contract_version": (
            SCHEMA_CONTRACT_VERSION
        ),

        "started_at": started_at.isoformat(),

        "completed_at": completed_at.isoformat(),

        "planned_entities": len(ENTITIES),

        "successful_entities": successful_entities,

        "failed_entities": failed_entities,

        "unprocessed_entities": unprocessed_entities,

        "total_source_records": sum(
            report["source_records"]
            for report in entity_reports.values()
        ),

        "total_cleaned_records": sum(
            report["cleaned_records"]
            for report in entity_reports.values()
        ),

        "total_matched_records": sum(
            report["matched_records"]
            for report in entity_reports.values()
        ),

        "total_changed_records": sum(
            report["changed_records"]
            for report in entity_reports.values()
        ),

        "total_unchanged_records": sum(
            report["unchanged_records"]
            for report in entity_reports.values()
        ),

        "total_changed_values": sum(
            report["total_changed_values"]
            for report in entity_reports.values()
        ),

        "total_new_null_values": sum(
            report["total_new_null_values"]
            for report in entity_reports.values()
        ),

        "total_protected_changes": sum(
            report["total_protected_changes"]
            for report in entity_reports.values()
        ),

        "total_validation_checks": sum(
            report["total_checks"]
            for report in entity_reports.values()
        ),

        "passed_validation_checks": sum(
            report["passed_checks"]
            for report in entity_reports.values()
        ),

        "duration_seconds": round(
            perf_counter() - started,
            4
        ),

        "physical_data_writes": 0,

        "pipeline_status": (
            "SUCCESS"
            if successful_entities == len(ENTITIES)
            and failed_entities == 0
            else "FAILED"
        )
    }

    return {

        "pipeline_summary": summary,

        "cleaned_dfs": cleaned_dfs,

        "entity_reports": entity_reports,

        "errors": errors
    }
