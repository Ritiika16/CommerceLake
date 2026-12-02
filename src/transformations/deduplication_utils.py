"""CommerceLake deduplication_utils."""


from . import schema_registry
from .merge_exceptions import DeduplicationInputError
from .merge_exceptions import DeduplicationReconciliationError
from .merge_registry import BLOCKED_KEY_COLUMN
from .merge_registry import BRONZE_TABLES
from .merge_registry import BUSINESS_HASH_COLUMN
from .merge_registry import CLEANING_RULE_VERSION
from .merge_registry import DEDUPLICATION_OUTCOMES
from .merge_registry import DEDUPLICATION_OUTCOME_COLUMN
from .merge_registry import DEDUPLICATION_RANK_COLUMN
from .merge_registry import DEDUPLICATION_REASON_COLUMN
from .merge_registry import DEDUPLICATION_REGISTRY
from .merge_registry import DEDUPLICATION_RULE_VERSION
from .merge_registry import DISTINCT_CONTENT_COUNT_COLUMN
from .merge_registry import ENTITIES
from .merge_registry import LATEST_VERSION_COLUMN
from .merge_registry import LATEST_VERSION_FLAG_COLUMN
from .merge_registry import SCHEMA_CONTRACT_VERSION
from .merge_registry import SILVER_TABLES
from .merge_registry import VERSION_CONFLICT_COLUMN
from .merge_registry import VERSION_RANK_COLUMN
from .merge_registry import VERSION_RECORD_COUNT_COLUMN
from copy import deepcopy
from datetime import datetime
from datetime import timezone
from functools import reduce
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from uuid import uuid4
import time


def add_business_fingerprint(df, entity):

    validated_df = enforce_deduplication_input(
        df,
        entity
    )

    return validated_df.withColumn(

        BUSINESS_HASH_COLUMN,

        build_business_fingerprint(entity)

    )


def add_deterministic_record_rank(df, entity):

    validated_df = enforce_deduplication_input(
        df,
        entity
    )

    return validated_df.withColumn(

        DEDUPLICATION_RANK_COLUMN,

        F.row_number().over(
            build_business_key_window(entity)
        )

    )


def annotate_business_version_conflicts(df, entity):

    separation = separate_invalid_deduplication_records(
        df,
        entity
    )

    valid_df = separation["valid_df"]

    primary_key = get_deduplication_primary_key(entity)

    version_column = (
        get_deduplication_version_column(entity)
    )

    conflict_result = detect_business_version_conflicts(
        valid_df,
        entity
    )

    annotated_df = (

        valid_df

        .join(

            conflict_result["version_analysis_df"],

            on=[
                primary_key,
                version_column
            ],

            how="left"

        )

        .join(

            conflict_result["blocked_keys_df"],

            on=primary_key,

            how="left"

        )

        .withColumn(

            BLOCKED_KEY_COLUMN,

            F.coalesce(

                F.col(BLOCKED_KEY_COLUMN),

                F.lit(False)

            )

        )

        .select(

            *get_deduplication_target_columns(entity),

            VERSION_RECORD_COUNT_COLUMN,

            DISTINCT_CONTENT_COUNT_COLUMN,

            VERSION_CONFLICT_COLUMN,

            LATEST_VERSION_COLUMN,

            LATEST_VERSION_FLAG_COLUMN,

            BLOCKED_KEY_COLUMN

        )

    )

    return {

        **conflict_result,

        "annotated_df": annotated_df,

        "invalid_df": separation["invalid_df"]

    }


def annotate_invalid_deduplication_records(df, entity):

    validated_df = enforce_deduplication_input(
        df,
        entity
    )

    invalid_key = (
        build_invalid_business_key_condition(entity)
    )

    invalid_version = (
        build_invalid_version_condition(entity)
    )

    return (

        validated_df

        .withColumn(

            DEDUPLICATION_OUTCOME_COLUMN,

            F.when(
                invalid_key,
                F.lit("INVALID_KEY")
            )

            .when(
                invalid_version,
                F.lit("INVALID_VERSION")
            )

            .otherwise(
                F.lit(None).cast("string")
            )

        )

        .withColumn(

            DEDUPLICATION_REASON_COLUMN,

            F.when(
                invalid_key & invalid_version,
                F.lit(
                    "INVALID_BUSINESS_KEY;"
                    "MISSING_VERSION_TIMESTAMP"
                )
            )

            .when(
                invalid_key,
                F.lit("INVALID_BUSINESS_KEY")
            )

            .when(
                invalid_version,
                F.lit("MISSING_VERSION_TIMESTAMP")
            )

            .otherwise(
                F.lit(None).cast("string")
            )

        )

    )


def build_business_content_equality(
    entity,
    left_alias="source",
    right_alias="target"
):

    business_columns = (
        get_deduplication_business_columns(entity)
    )

    comparisons = [

        F.col(
            f"{left_alias}.{column}"
        ).eqNullSafe(

            F.col(f"{right_alias}.{column}")

        )

        for column in business_columns

    ]

    return reduce(
        lambda left, right: left & right,
        comparisons,
        F.lit(True)
    )


def build_business_content_json(entity):

    return F.to_json(

        build_business_content_struct(entity),

        options={
            "ignoreNullFields": "false",
            "timeZone": "UTC",
            "timestampFormat":
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
        }

    )


def build_business_content_struct(entity):

    business_columns = (
        get_deduplication_business_columns(entity)
    )

    return F.struct(
        *[
            F.col(column).alias(column)
            for column in business_columns
        ]
    )


def build_business_fingerprint(entity):

    return F.sha2(
        build_business_content_json(entity),
        256
    )


def build_business_key_window(entity):

    primary_key = (
        get_deduplication_primary_key(entity)
    )

    return (

        Window

        .partitionBy(primary_key)

        .orderBy(
            *build_record_ordering_expressions(entity)
        )

    )


def build_business_version_statistics(df, entity):

    validated_df = enforce_deduplication_input(
        df,
        entity
    )

    primary_key = get_deduplication_primary_key(entity)

    version_column = (
        get_deduplication_version_column(entity)
    )

    valid_df = validated_df.filter(

        ~build_invalid_business_key_condition(entity)

        & ~build_invalid_version_condition(entity)

    )

    return (

        valid_df

        .groupBy(
            primary_key,
            version_column
        )

        .agg(

            F.count("*").alias(
                VERSION_RECORD_COUNT_COLUMN
            ),

            F.countDistinct(

                build_business_content_struct(entity)

            ).alias(
                DISTINCT_CONTENT_COUNT_COLUMN
            )

        )

        .withColumn(

            VERSION_CONFLICT_COLUMN,

            F.col(DISTINCT_CONTENT_COUNT_COLUMN) > 1

        )

    )


def build_business_version_window(entity):

    primary_key = (
        get_deduplication_primary_key(entity)
    )

    version_column = (
        get_deduplication_version_column(entity)
    )

    return (

        Window

        .partitionBy(
            primary_key,
            version_column
        )

        .orderBy(
            *build_record_ordering_expressions(entity)
        )

    )


def build_invalid_business_key_condition(entity):

    primary_key = get_deduplication_primary_key(entity)

    return (

        F.col(primary_key).isNull()

        | F.col(primary_key).rlike(r"(?U)^\s*$")

    )


def build_invalid_version_condition(entity):

    version_column = (
        get_deduplication_version_column(entity)
    )

    return F.col(version_column).isNull()


def build_latest_business_versions(df, entity):

    validated_df = enforce_deduplication_input(
        df,
        entity
    )

    primary_key = get_deduplication_primary_key(entity)

    version_column = (
        get_deduplication_version_column(entity)
    )

    return (

        validated_df

        .filter(

            ~build_invalid_business_key_condition(entity)

            & ~build_invalid_version_condition(entity)

        )

        .groupBy(primary_key)

        .agg(

            F.max(version_column).alias(
                LATEST_VERSION_COLUMN
            )

        )

    )


def build_record_ordering_expressions(entity):

    selection_order = (
        get_record_selection_order(entity)
    )

    expressions = []

    for rule in selection_order:

        column = F.col(rule["column"])

        direction = rule["direction"]

        nulls = rule["nulls"]

        if direction == "DESC" and nulls == "LAST":

            expression = column.desc_nulls_last()

        elif direction == "DESC" and nulls == "FIRST":

            expression = column.desc_nulls_first()

        elif direction == "ASC" and nulls == "LAST":

            expression = column.asc_nulls_last()

        elif direction == "ASC" and nulls == "FIRST":

            expression = column.asc_nulls_first()

        else:

            raise ValueError(
                f"Unsupported ordering rule: {rule}"
            )

        expressions.append(expression)

    return expressions


def calculate_deduplication_outcome_metrics(df):

    observed_counts = {

        row[DEDUPLICATION_OUTCOME_COLUMN]:
            row["count"]

        for row in (

            df.groupBy(
                DEDUPLICATION_OUTCOME_COLUMN
            )

            .count()

            .collect()

        )

    }

    outcome_counts = {

        outcome: observed_counts.get(outcome, 0)

        for outcome in DEDUPLICATION_OUTCOMES

    }

    unknown_records = sum(

        count

        for outcome, count in observed_counts.items()

        if outcome not in DEDUPLICATION_OUTCOMES

    )

    return {

        "total_records":
            sum(observed_counts.values()),

        "retained_records":
            outcome_counts["RETAINED"],

        "exact_duplicate_records":
            outcome_counts["EXACT_DUPLICATE"],

        "superseded_records":
            outcome_counts["SUPERSEDED"],

        "version_conflict_records":
            outcome_counts["VERSION_CONFLICT"],

        "blocked_key_records":
            outcome_counts["BLOCKED_KEY"],

        "invalid_key_records":
            outcome_counts["INVALID_KEY"],

        "invalid_version_records":
            outcome_counts["INVALID_VERSION"],

        "unknown_outcome_records":
            unknown_records,

        "outcome_counts":
            outcome_counts

    }


def calculate_version_conflict_metrics(
    conflict_result
):

    analysis_df = conflict_result[
        "version_analysis_df"
    ]

    metrics = analysis_df.agg(

        F.count("*").alias(
            "business_version_groups"
        ),

        F.coalesce(

            F.sum(
                F.col(VERSION_RECORD_COUNT_COLUMN)
            ),

            F.lit(0)

        ).alias("valid_records"),

        F.count(

            F.when(
                F.col(VERSION_CONFLICT_COLUMN),
                1
            )

        ).alias("conflicting_version_groups"),

        F.count(

            F.when(

                F.col(VERSION_CONFLICT_COLUMN)

                & F.col(LATEST_VERSION_FLAG_COLUMN),

                1

            )

        ).alias("latest_conflict_groups"),

        F.count(

            F.when(

                F.col(VERSION_CONFLICT_COLUMN)

                & ~F.col(LATEST_VERSION_FLAG_COLUMN),

                1

            )

        ).alias("historical_conflict_groups"),

        F.coalesce(

            F.sum(

                F.when(

                    F.col(VERSION_CONFLICT_COLUMN),

                    F.col(VERSION_RECORD_COUNT_COLUMN)

                ).otherwise(0)

            ),

            F.lit(0)

        ).alias("records_in_conflicting_groups")

    ).first().asDict()

    metrics["blocked_business_keys"] = (

        conflict_result["blocked_keys_df"].count()

    )

    return metrics


def classify_deduplication_records(df, entity):

    conflict_result = (
        annotate_business_version_conflicts(
            df,
            entity
        )
    )

    classified_valid_df = (
        classify_valid_deduplication_records(

            conflict_result["annotated_df"],

            entity

        )
    )

    classification_columns = (

        get_deduplication_target_columns(entity)

        + [

            DEDUPLICATION_OUTCOME_COLUMN,

            DEDUPLICATION_REASON_COLUMN

        ]

    )

    classified_df = (

        classified_valid_df

        .select(*classification_columns)

        .unionByName(

            conflict_result["invalid_df"].select(
                *classification_columns
            )

        )

    )

    return classified_df


def classify_valid_deduplication_records(df, entity):

    ranked_df = rank_business_version_records(
        df,
        entity
    )

    return (

        ranked_df

        .withColumn(

            DEDUPLICATION_OUTCOME_COLUMN,

            F.when(

                F.col(VERSION_CONFLICT_COLUMN),

                F.lit("VERSION_CONFLICT")

            )

            .when(

                F.col(BLOCKED_KEY_COLUMN),

                F.lit("BLOCKED_KEY")

            )

            .when(

                F.col(VERSION_RANK_COLUMN) > 1,

                F.lit("EXACT_DUPLICATE")

            )

            .when(

                ~F.col(LATEST_VERSION_FLAG_COLUMN),

                F.lit("SUPERSEDED")

            )

            .otherwise(

                F.lit("RETAINED")

            )

        )

        .withColumn(

            DEDUPLICATION_REASON_COLUMN,

            F.when(

                F.col(VERSION_CONFLICT_COLUMN)
                & F.col(LATEST_VERSION_FLAG_COLUMN),

                F.lit("CONFLICTING_LATEST_VERSION")

            )

            .when(

                F.col(VERSION_CONFLICT_COLUMN),

                F.lit("CONFLICTING_HISTORICAL_VERSION")

            )

            .when(

                F.col(BLOCKED_KEY_COLUMN),

                F.lit("LATEST_VERSION_CONFLICT_BLOCKS_KEY")

            )

            .when(

                F.col(VERSION_RANK_COLUMN) > 1,

                F.lit("REPEATED_IDENTICAL_BUSINESS_CONTENT")

            )

            .when(

                ~F.col(LATEST_VERSION_FLAG_COLUMN),

                F.lit("SUPERSEDED_BY_NEWER_VERSION")

            )

            .otherwise(

                F.lit("LATEST_UNAMBIGUOUS_VERSION")

            )

        )

    )


def detect_business_version_conflicts(df, entity):

    primary_key = get_deduplication_primary_key(entity)

    version_column = (
        get_deduplication_version_column(entity)
    )

    version_statistics = (
        build_business_version_statistics(
            df,
            entity
        )
    )

    latest_versions = (
        build_latest_business_versions(
            df,
            entity
        )
    )

    version_analysis = (

        version_statistics

        .join(
            latest_versions,
            on=primary_key,
            how="inner"
        )

        .withColumn(

            LATEST_VERSION_FLAG_COLUMN,

            F.col(version_column)
            == F.col(LATEST_VERSION_COLUMN)

        )

    )

    conflicting_versions = version_analysis.filter(

        F.col(VERSION_CONFLICT_COLUMN)

    )

    latest_conflicts = conflicting_versions.filter(

        F.col(LATEST_VERSION_FLAG_COLUMN)

    )

    historical_conflicts = conflicting_versions.filter(

        ~F.col(LATEST_VERSION_FLAG_COLUMN)

    )

    blocked_keys = (

        latest_conflicts

        .select(primary_key)

        .distinct()

        .withColumn(
            BLOCKED_KEY_COLUMN,
            F.lit(True)
        )

    )

    return {

        "entity": entity,

        "version_analysis_df": version_analysis,

        "conflicting_versions_df":
            conflicting_versions,

        "latest_conflicts_df":
            latest_conflicts,

        "historical_conflicts_df":
            historical_conflicts,

        "blocked_keys_df":
            blocked_keys

    }


def determine_deduplication_pipeline_status(
    entity_reports,
    errors
):

    if errors:

        return "FAILED"

    statuses = [

        report["execution_status"]

        for report in entity_reports.values()

    ]

    if not statuses:

        return "EMPTY_INPUT"

    if all(

        status == "EMPTY_INPUT"

        for status in statuses

    ):

        return "EMPTY_INPUT"

    if all(

        status in {
            "EMPTY_INPUT",
            "NO_ELIGIBLE_RECORDS"
        }

        for status in statuses

    ):

        return "NO_ELIGIBLE_RECORDS"

    if any(

        status in {

            "SUCCESS_WITH_REJECTIONS",

            "NO_ELIGIBLE_RECORDS"

        }

        for status in statuses

    ):

        return "SUCCESS_WITH_REJECTIONS"

    return "SUCCESS"


def determine_deduplication_status(metrics):

    if metrics["unknown_outcome_records"] > 0:

        return "FAILED"

    if metrics["total_records"] == 0:

        return "EMPTY_INPUT"

    if metrics["retained_records"] == 0:

        return "NO_ELIGIBLE_RECORDS"

    rejected_records = (

        metrics["version_conflict_records"]

        + metrics["blocked_key_records"]

        + metrics["invalid_key_records"]

        + metrics["invalid_version_records"]

    )

    if rejected_records > 0:

        return "SUCCESS_WITH_REJECTIONS"

    return "SUCCESS"


def enforce_deduplication_input(df, entity):

    report = validate_deduplication_input(
        df,
        entity
    )

    if not report["is_valid"]:

        failed_checks = [

            name

            for name, passed in report["checks"].items()

            if not passed

        ]

        raise DeduplicationInputError(

            f"Invalid deduplication input for {entity}: "
            f"{', '.join(failed_checks)}",

            report=report

        )

    # Restore canonical column ordering

    target_columns = (
        get_deduplication_target_columns(entity)
    )

    return df.select(*target_columns)


def execute_entity_deduplication(df, entity):

    execution_id = str(uuid4())

    started_at = datetime.now(timezone.utc)

    started_timer = time.perf_counter()

    validated_df = enforce_deduplication_input(
        df,
        entity
    )

    classified_df = classify_deduplication_records(
        validated_df,
        entity
    )

    separated = separate_deduplication_outcomes(
        classified_df,
        entity
    )

    metrics = calculate_deduplication_outcome_metrics(
        classified_df
    )

    reconciliation = reconcile_deduplication_records(

        validated_df,

        classified_df,

        separated,

        metrics,

        entity

    )

    if not reconciliation["is_reconciled"]:

        raise DeduplicationReconciliationError(

            f"Deduplication reconciliation failed: "
            f"{entity}",

            reconciliation

        )

    execution_status = (
        determine_deduplication_status(metrics)
    )

    completed_at = datetime.now(timezone.utc)

    report = {

        "execution_id": execution_id,

        "entity": entity,

        "source_table":
            BRONZE_TABLES[entity],

        "target_table":
            SILVER_TABLES[entity],

        "deduplication_rule_version":
            DEDUPLICATION_RULE_VERSION,

        "schema_contract_version":
            SCHEMA_CONTRACT_VERSION,

        "cleaning_rule_version":
            CLEANING_RULE_VERSION,

        "started_at": started_at.isoformat(),

        "completed_at": completed_at.isoformat(),

        "duration_seconds": round(

            time.perf_counter() - started_timer,

            4

        ),

        "metrics": metrics,

        "reconciliation": reconciliation,

        "execution_status": execution_status,

        "physical_data_writes": 0

    }

    return {

        "entity": entity,

        "execution_id": execution_id,

        "execution_status": execution_status,

        "classified_df": classified_df,

        **separated,

        "report": report

    }


def get_deduplication_business_columns(entity):

    return get_deduplication_contract(
        entity
    )["business_columns"]


def get_deduplication_contract(entity):

    if not isinstance(entity, str):

        raise TypeError(
            "Entity must be a string"
        )

    if entity not in DEDUPLICATION_REGISTRY:

        raise ValueError(
            f"Unsupported entity: {entity}"
        )

    return deepcopy(
        DEDUPLICATION_REGISTRY[entity]
    )


def get_deduplication_metadata_columns(entity):

    return get_deduplication_contract(
        entity
    )["metadata_columns"]


def get_deduplication_primary_key(entity):

    return get_deduplication_contract(
        entity
    )["primary_key"]


def get_deduplication_target_columns(entity):

    return get_deduplication_contract(
        entity
    )["target_columns"]


def get_deduplication_version_column(entity):

    return get_deduplication_contract(
        entity
    )["version_column"]


def get_record_selection_order(entity):

    return get_deduplication_contract(
        entity
    )["record_selection_order"]


def rank_business_version_records(df, entity):

    return df.withColumn(

        VERSION_RANK_COLUMN,

        F.row_number().over(
            build_business_version_window(entity)
        )

    )


def reconcile_deduplication_records(
    source_df,
    classified_df,
    separated,
    metrics,
    entity
):

    target_columns = (
        get_deduplication_target_columns(entity)
    )

    primary_key = (
        get_deduplication_primary_key(entity)
    )

    source = enforce_deduplication_input(
        source_df,
        entity
    )

    classified_source = classified_df.select(
        *target_columns
    )

    retained = separated["retained_df"]

    source_count = source.count()

    retained_count = retained.count()

    duplicate_count = (
        separated["duplicate_df"].count()
    )

    conflict_count = (
        separated["conflict_df"].count()
    )

    invalid_count = (
        separated["invalid_df"].count()
    )

    missing_records = source.exceptAll(
        classified_source
    ).count()

    unexpected_records = classified_source.exceptAll(
        source
    ).count()

    distinct_retained_keys = (

        retained.select(primary_key)

        .distinct()

        .count()

    )

    invalid_retained_records = retained.filter(

        build_invalid_business_key_condition(entity)

        | build_invalid_version_condition(entity)

    ).count()

    blocked_keys = (

        classified_df

        .filter(

            F.col(DEDUPLICATION_REASON_COLUMN)

            .isin(

                "CONFLICTING_LATEST_VERSION",

                "LATEST_VERSION_CONFLICT_BLOCKS_KEY"

            )

        )

        .select(primary_key)

        .distinct()

    )

    retained_blocked_keys = (

        retained.select(primary_key)

        .join(
            blocked_keys,
            on=primary_key,
            how="inner"
        )

        .count()

    )

    missing_reasons = classified_df.filter(

        F.col(
            DEDUPLICATION_REASON_COLUMN
        ).isNull()

    ).count()

    retained_schema_report = (
        validate_deduplication_input(
            retained,
            entity
        )
    )

    checks = {

        "input_classification_count_matches":

            source_count
            == metrics["total_records"],

        "all_output_groups_reconciled":

            source_count == (

                retained_count

                + duplicate_count

                + conflict_count

                + invalid_count

            ),

        "retained_count_matches_metrics":

            retained_count
            == metrics["retained_records"],

        "duplicate_count_matches_metrics":

            duplicate_count == (

                metrics["exact_duplicate_records"]

                + metrics["superseded_records"]

            ),

        "conflict_count_matches_metrics":

            conflict_count == (

                metrics["version_conflict_records"]

                + metrics["blocked_key_records"]

            ),

        "invalid_count_matches_metrics":

            invalid_count == (

                metrics["invalid_key_records"]

                + metrics["invalid_version_records"]

            ),

        "zero_unknown_outcomes":

            metrics["unknown_outcome_records"] == 0,

        "zero_missing_source_records":

            missing_records == 0,

        "zero_unexpected_source_records":

            unexpected_records == 0,

        "retained_business_keys_unique":

            retained_count
            == distinct_retained_keys,

        "zero_invalid_retained_records":

            invalid_retained_records == 0,

        "zero_blocked_keys_retained":

            retained_blocked_keys == 0,

        "retained_schema_valid":

            retained_schema_report["is_valid"],

        "all_classification_reasons_available":

            missing_reasons == 0

    }

    return {

        "entity": entity,

        "source_records": source_count,

        "retained_records": retained_count,

        "duplicate_records": duplicate_count,

        "conflict_records": conflict_count,

        "invalid_records": invalid_count,

        "missing_source_records": missing_records,

        "unexpected_source_records": unexpected_records,

        "distinct_retained_keys":
            distinct_retained_keys,

        "invalid_retained_records":
            invalid_retained_records,

        "retained_blocked_keys":
            retained_blocked_keys,

        "checks": checks,

        "total_checks": len(checks),

        "passed_checks": sum(checks.values()),

        "failed_checks": sum(
            not passed
            for passed in checks.values()
        ),

        "is_reconciled": all(checks.values())

    }


def run_unified_deduplication_pipeline(source_dfs):

    if not isinstance(source_dfs, dict):

        raise TypeError(
            "source_dfs must be a dictionary"
        )

    unsupported_entities = (
        set(source_dfs) - set(ENTITIES)
    )

    if unsupported_entities:

        raise ValueError(

            f"Unsupported entities: "
            f"{sorted(unsupported_entities)}"

        )

    pipeline_run_id = str(uuid4())

    pipeline_started_at = datetime.now(timezone.utc)

    pipeline_timer = time.perf_counter()

    planned_entities = [

        entity

        for entity in ENTITIES

        if entity in source_dfs

    ]

    entity_results = {}

    entity_reports = {}

    retained_dfs = {}

    duplicate_dfs = {}

    conflict_dfs = {}

    invalid_dfs = {}

    errors = []

    for entity in planned_entities:

        try:

            result = execute_entity_deduplication(

                source_dfs[entity],

                entity

            )

            entity_results[entity] = result

            entity_reports[entity] = result["report"]

            retained_dfs[entity] = result["retained_df"]

            duplicate_dfs[entity] = result["duplicate_df"]

            conflict_dfs[entity] = result["conflict_df"]

            invalid_dfs[entity] = result["invalid_df"]

        except Exception as exc:

            errors.append({

                "entity": entity,

                "error_type": type(exc).__name__,

                "error_message": str(exc),

                "error_report": getattr(
                    exc,
                    "report",
                    None
                )

            })

            # Stop execution after the first failure.
            break

    metric_fields = [

        "total_records",

        "retained_records",

        "exact_duplicate_records",

        "superseded_records",

        "version_conflict_records",

        "blocked_key_records",

        "invalid_key_records",

        "invalid_version_records",

        "unknown_outcome_records"

    ]

    total_metrics = {

        field: sum(

            report["metrics"][field]

            for report in entity_reports.values()

        )

        for field in metric_fields

    }

    total_checks = sum(

        report["reconciliation"]["total_checks"]

        for report in entity_reports.values()

    )

    passed_checks = sum(

        report["reconciliation"]["passed_checks"]

        for report in entity_reports.values()

    )

    pipeline_status = (
        determine_deduplication_pipeline_status(

            entity_reports,

            errors

        )
    )

    pipeline_summary = {

        "pipeline_run_id": pipeline_run_id,

        "pipeline_name":
            "CommerceLake Silver Deduplication",

        "deduplication_rule_version":
            DEDUPLICATION_RULE_VERSION,

        "started_at":
            pipeline_started_at.isoformat(),

        "completed_at":
            datetime.now(timezone.utc).isoformat(),

        "planned_entities":
            len(planned_entities),

        "successful_entities":
            len(entity_reports),

        "failed_entities":
            len(errors),

        "unprocessed_entities": (

            len(planned_entities)

            - len(entity_reports)

            - len(errors)

        ),

        **total_metrics,

        "total_validation_checks":
            total_checks,

        "passed_validation_checks":
            passed_checks,

        "failed_validation_checks":
            total_checks - passed_checks,

        "duration_seconds": round(

            time.perf_counter() - pipeline_timer,

            4

        ),

        "physical_data_writes": 0,

        "pipeline_status": pipeline_status

    }

    return {

        "pipeline_summary": pipeline_summary,

        "entity_results": entity_results,

        "entity_reports": entity_reports,

        "retained_dfs": retained_dfs,

        "duplicate_dfs": duplicate_dfs,

        "conflict_dfs": conflict_dfs,

        "invalid_dfs": invalid_dfs,

        "errors": errors

    }


def separate_deduplication_outcomes(df, entity):

    target_columns = (
        get_deduplication_target_columns(entity)
    )

    outcome = F.col(
        DEDUPLICATION_OUTCOME_COLUMN
    )

    retained_df = (

        df.filter(outcome == "RETAINED")

        .select(*target_columns)

    )

    duplicate_df = df.filter(

        outcome.isin(

            "EXACT_DUPLICATE",

            "SUPERSEDED"

        )

    )

    conflict_df = df.filter(

        outcome.isin(

            "VERSION_CONFLICT",

            "BLOCKED_KEY"

        )

    )

    invalid_df = df.filter(

        outcome.isin(

            "INVALID_KEY",

            "INVALID_VERSION"

        )

    )

    return {

        "retained_df": retained_df,

        "duplicate_df": duplicate_df,

        "conflict_df": conflict_df,

        "invalid_df": invalid_df

    }


def separate_invalid_deduplication_records(df, entity):

    annotated_df = (
        annotate_invalid_deduplication_records(
            df,
            entity
        )
    )

    valid_df = (

        annotated_df

        .filter(
            F.col(
                DEDUPLICATION_OUTCOME_COLUMN
            ).isNull()
        )

        .select(
            *get_deduplication_target_columns(entity)
        )

    )

    invalid_df = (

        annotated_df

        .filter(
            F.col(
                DEDUPLICATION_OUTCOME_COLUMN
            ).isNotNull()
        )

    )

    return {

        "entity": entity,

        "annotated_df": annotated_df,

        "valid_df": valid_df,

        "invalid_df": invalid_df

    }


def validate_deduplication_input(df, entity):

    contract = get_deduplication_contract(entity)

    if not isinstance(df, DataFrame):

        raise TypeError(
            "Input must be a PySpark DataFrame"
        )

    expected_schema = (
        schema_registry.get_silver_schema(entity)
    )

    expected_columns = expected_schema.fieldNames()

    actual_columns = df.columns

    expected_types = {

        field.name: field.dataType

        for field in expected_schema.fields
    }

    actual_types = {

        field.name: field.dataType

        for field in df.schema.fields
    }

    # Detect missing columns

    missing_columns = sorted(

        set(expected_columns)
        - set(actual_columns)

    )

    # Detect unexpected columns

    unexpected_columns = sorted(

        set(actual_columns)
        - set(expected_columns)

    )

    # Detect duplicate column names

    duplicate_columns = sorted({

        column

        for column in actual_columns

        if actual_columns.count(column) > 1

    })

    # Detect case-insensitive naming collisions

    case_groups = {}

    for column in actual_columns:

        case_groups.setdefault(
            column.casefold(),
            []
        ).append(column)

    case_collisions = sorted([

        sorted(set(columns))

        for columns in case_groups.values()

        if len(set(columns)) > 1

    ])

    # Detect data type mismatches

    type_mismatches = []

    for column in expected_columns:

        if column not in actual_types:

            continue

        if actual_types[column] != expected_types[column]:

            type_mismatches.append({

                "column": column,

                "expected_type":
                    expected_types[column].simpleString(),

                "actual_type":
                    actual_types[column].simpleString()

            })

    # Construct structured validation checks

    checks = {

        "no_missing_columns":
            len(missing_columns) == 0,

        "no_unexpected_columns":
            len(unexpected_columns) == 0,

        "no_duplicate_columns":
            len(duplicate_columns) == 0,

        "no_case_insensitive_collisions":
            len(case_collisions) == 0,

        "all_data_types_match":
            len(type_mismatches) == 0,

        "primary_key_available":
            contract["primary_key"] in actual_columns,

        "version_column_available":
            contract["version_column"] in actual_columns,

        "all_metadata_columns_available":
            set(
                contract["metadata_columns"]
            ).issubset(actual_columns)

    }

    return {

        "entity": entity,

        "is_valid": all(checks.values()),

        "expected_column_count":
            len(expected_columns),

        "actual_column_count":
            len(actual_columns),

        "missing_columns": missing_columns,

        "unexpected_columns": unexpected_columns,

        "duplicate_columns": duplicate_columns,

        "case_insensitive_collisions":
            case_collisions,

        "type_mismatches": type_mismatches,

        "column_order_matches":
            actual_columns == expected_columns,

        "checks": checks,

        "total_checks": len(checks),

        "passed_checks": sum(checks.values())

    }
