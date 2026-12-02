"""CommerceLake merge_utils."""


from .deduplication_utils import enforce_deduplication_input
from .deduplication_utils import get_deduplication_business_columns
from .deduplication_utils import get_deduplication_contract
from .deduplication_utils import get_deduplication_primary_key
from .deduplication_utils import get_deduplication_target_columns
from .deduplication_utils import get_deduplication_version_column
from .deduplication_utils import validate_deduplication_input
from .merge_exceptions import MergeExecutionError
from .merge_exceptions import MergeReconciliationError
from .merge_exceptions import MergeValidationError
from .merge_registry import ALLOWED_POST_MERGE_OPERATIONS
from .merge_registry import MERGE_ACTION_NAMES
from .merge_registry import MERGE_ACTION_REASONS
from .merge_registry import METADATA_COLUMNS
from .schema_registry import get_silver_schema
from .silver_table_utils import quote_qualified_table_name
from copy import deepcopy
from datetime import datetime
from datetime import timezone
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from uuid import uuid4
import time


MERGE_TARGET_REGISTRY = None
spark = None

def configure_runtime(merge_target_registry_value, spark_value):
    """Supply required runtime dependencies."""
    global MERGE_TARGET_REGISTRY, spark
    if merge_target_registry_value is None:
        raise ValueError('MERGE_TARGET_REGISTRY must be configured')
    if spark_value is None:
        raise ValueError('spark must be configured')
    MERGE_TARGET_REGISTRY = merge_target_registry_value
    spark = spark_value


def ORIGINAL_RECONCILE_DELTA_MERGE_EXECUTION(
    plan,
    execution_result
):

    result = dict(execution_result)

    status = result["execution_status"]

    if status not in {

        "DRY_RUN",

        "NO_CHANGES",

        "EXECUTED_PENDING_RECONCILIATION"

    }:

        raise MergeReconciliationError(
            f"Unsupported execution status: {status}"
        )

    if (

        result["execution_id"] != plan["execution_id"]

        or result["target_table_id"]
            != plan["target_table_id"]

    ):

        raise MergeReconciliationError(
            "Execution result does not match MERGE plan"
        )

    entity = plan["entity"]

    current_state = get_merge_target_state(
        entity,
        plan["target_table"]
    )

    if status in {"DRY_RUN", "NO_CHANGES"}:

        checks = {

            "target_identity_unchanged":

                current_state["table_id"]
                == plan["target_table_id"],

            "target_version_unchanged":

                current_state["delta_version"]
                == plan["expected_target_version"],

            "zero_executed_merge_statements":

                result["merge_statements_executed"] == 0,

            "no_write_attempted":

                not result["write_attempted"],

            "no_uncertain_write":

                not result["write_uncertain"],

            "valid_no_change_status":

                status == "DRY_RUN"

                or plan["metrics"][
                    "write_eligible_records"
                ] == 0

        }

        result.update({

            "target_version_after":
                current_state["delta_version"],

            "target_records_after":
                plan["target_records_before"],

            "actual_inserted_records": 0,

            "actual_updated_records": 0,

            "actual_deleted_records": 0,

            "reconciliation_checks": checks,

            "total_reconciliation_checks":
                len(checks),

            "passed_reconciliation_checks":
                sum(checks.values()),

            "is_reconciled": all(checks.values()),

            "reconciliation_status":

                "SUCCESS"

                if all(checks.values())

                else "FAILED"

        })

    else:

        try:

            transaction = get_delta_merge_transaction(
                plan
            )

            transaction_report = (
                validate_merge_transaction_metrics(
                    plan,
                    transaction
                )
            )

            actual_df = (

                spark.read

                .format("delta")

                .option(
                    "versionAsOf",
                    transaction["delta_version"]
                )

                .table(plan["target_table"])

            )

            data_report = reconcile_post_merge_data(
                plan,
                actual_df
            )

            protected_report = (
                validate_preserved_merge_records(
                    plan,
                    actual_df
                )
            )

            checks = {}

            for prefix, report in [

                ("transaction", transaction_report),

                ("data", data_report),

                ("protected", protected_report)

            ]:

                for name, passed in report["checks"].items():

                    checks[f"{prefix}.{name}"] = passed

            final_state = get_merge_target_state(
                entity,
                plan["target_table"]
            )

            checks["final_target_version_stable"] = (

                final_state["delta_version"]

                == transaction["delta_version"]

            )

            checks["final_target_identity_stable"] = (

                final_state["table_id"]

                == plan["target_table_id"]

            )

            reconciled = all(checks.values())

            result.update({

                "transaction": transaction,

                "transaction_report":
                    transaction_report,

                "data_report": data_report,

                "protected_report": protected_report,

                "target_version_after":
                    transaction["delta_version"],

                "target_records_after":
                    data_report["actual_records"],

                "actual_inserted_records":

                    transaction["metrics"][
                        "inserted_records"
                    ],

                "actual_updated_records":

                    transaction["metrics"][
                        "updated_records"
                    ],

                "actual_deleted_records":

                    transaction["metrics"][
                        "deleted_records"
                    ],

                "reconciliation_checks": checks,

                "total_reconciliation_checks":
                    len(checks),

                "passed_reconciliation_checks":
                    sum(checks.values()),

                "is_reconciled": reconciled,

                "write_uncertain": not reconciled,

                "reconciliation_status":

                    "SUCCESS"

                    if reconciled

                    else "FAILED",

                "execution_status":

                    (

                        "SUCCESS_WITH_CONFLICTS"

                        if plan["metrics"][
                            "conflict_records"
                        ] > 0

                        else "SUCCESS"

                    )

                    if reconciled

                    else "RECONCILIATION_FAILED"

            })

        except Exception as error:

            result.update({

                "execution_status":
                    "RECONCILIATION_FAILED",

                "reconciliation_status": "FAILED",

                "is_reconciled": False,

                "write_uncertain": True,

                "error_type": type(error).__name__,

                "error_message": str(error)

            })

            raise MergeReconciliationError(

                "Post-MERGE verification failed",

                report=result

            ) from error

    if not result["is_reconciled"]:

        raise MergeReconciliationError(

            "MERGE reconciliation checks failed",

            report=result

        )

    return result


def build_conditional_delta_merge(plan):

    entity = plan["entity"]

    target_table = resolve_merge_target(
        entity,
        plan["target_table"]
    )

    expressions = build_delta_merge_expressions(
        entity
    )

    # Preserve the action classification for explicit
    # INSERT and UPDATE clause protection.

    source_df = (
        plan["classification"]["classified_df"]
        .filter(
            F.col("_merge_action").isin(
                "INSERT",
                "UPDATE"
            )
        )
        .select(
            *get_deduplication_target_columns(entity),
            "_merge_action"
        )
    )

    delta_target = DeltaTable.forName(
        spark,
        target_table
    )

    builder = (
        delta_target.alias("t")
        .merge(
            source_df.alias("s"),
            expressions["match_condition"]
        )
        .whenMatchedUpdate(
            condition=(
                "s._merge_action = 'UPDATE' AND "
                + expressions["update_condition"]
            ),
            set=expressions["update_mapping"]
        )
        .whenNotMatchedInsert(
            condition="s._merge_action = 'INSERT'",
            values=expressions["insert_mapping"]
        )
    )

    return builder


def build_delta_merge_expressions(entity):

    primary_key = get_deduplication_primary_key(
        entity
    )

    version_column = get_deduplication_version_column(
        entity
    )

    columns = get_deduplication_target_columns(
        entity
    )

    match_condition = (
        f"t.`{primary_key}` = s.`{primary_key}`"
    )

    update_condition = (
        f"s.`{version_column}` > "
        f"t.`{version_column}`"
    )

    update_mapping = {
        f"`{column}`": f"s.`{column}`"
        for column in columns
        if column != primary_key
    }

    insert_mapping = {
        f"`{column}`": f"s.`{column}`"
        for column in columns
    }

    return {
        "entity": entity,
        "primary_key": primary_key,
        "version_column": version_column,
        "match_condition": match_condition,
        "update_condition": update_condition,
        "update_mapping": update_mapping,
        "insert_mapping": insert_mapping,
        "allow_delete": False,
        "allow_schema_evolution": False
    }


def build_expected_post_merge_dataframe(plan):

    entity = plan["entity"]

    primary_key = get_deduplication_primary_key(
        entity
    )

    columns = get_deduplication_target_columns(
        entity
    )

    target_before = plan["target_df_before"].select(
        *columns
    )

    classified = plan["classification"]["classified_df"]

    update_records = (

        classified

        .filter(
            F.col("_merge_action") == "UPDATE"
        )

        .select(*columns)

    )

    insert_records = (

        classified

        .filter(
            F.col("_merge_action") == "INSERT"
        )

        .select(*columns)

    )

    updated_keys = update_records.select(
        primary_key
    )

    preserved_target_records = target_before.join(

        updated_keys,

        primary_key,

        "left_anti"

    ).select(*columns)

    expected_df = (

        preserved_target_records

        .unionByName(update_records)

        .unionByName(insert_records)

    )

    return expected_df


def build_merge_action_expression(entity):

    primary_key = get_deduplication_primary_key(
        entity
    )

    version_column = get_deduplication_version_column(
        entity
    )

    source_version = F.col(
        f"s.`{version_column}`"
    )

    target_version = F.col(
        f"t.`{version_column}`"
    )

    business_equal = build_merge_business_equality(
        entity
    )

    return (

        F.when(

            F.col(f"t.`{primary_key}`").isNull(),

            F.lit("INSERT")

        )

        .when(

            source_version > target_version,

            F.lit("UPDATE")

        )

        .when(

            source_version < target_version,

            F.lit("SKIP_STALE")

        )

        .when(

            (source_version == target_version)
            & business_equal,

            F.lit("SKIP_UNCHANGED")

        )

        .when(

            source_version == target_version,

            F.lit("VERSION_CONFLICT")

        )

        .otherwise(F.lit("UNKNOWN"))

    )


def build_merge_business_equality(entity):

    business_columns = get_deduplication_business_columns(
        entity
    )

    equality_condition = F.lit(True)

    for column in business_columns:

        equality_condition = (

            equality_condition

            & F.col(f"s.`{column}`").eqNullSafe(
                F.col(f"t.`{column}`")
            )

        )

    return equality_condition


def calculate_merge_action_metrics(classified_df):

    action_rows = (

        classified_df

        .groupBy("_merge_action")

        .count()

        .collect()

    )

    observed_counts = {

        row["_merge_action"]: row["count"]

        for row in action_rows

    }

    action_counts = {

        action: observed_counts.get(action, 0)

        for action in MERGE_ACTION_NAMES

    }

    unknown_records = sum(

        count

        for action, count in observed_counts.items()

        if action not in MERGE_ACTION_NAMES

    )

    return {

        "classified_records":
            sum(observed_counts.values()),

        "action_counts": action_counts,

        "insert_records":
            action_counts["INSERT"],

        "update_records":
            action_counts["UPDATE"],

        "stale_records":
            action_counts["SKIP_STALE"],

        "unchanged_records":
            action_counts["SKIP_UNCHANGED"],

        "conflict_records":
            action_counts["VERSION_CONFLICT"],

        "write_eligible_records":

            action_counts["INSERT"]

            + action_counts["UPDATE"],

        "skipped_records":

            action_counts["SKIP_STALE"]

            + action_counts["SKIP_UNCHANGED"],

        "unknown_records": unknown_records

    }


def calculate_merge_record_metrics(df, entity):

    primary_key = get_deduplication_primary_key(
        entity
    )

    version_column = get_deduplication_version_column(
        entity
    )

    required_columns = [

        field.name

        for field in get_silver_schema(entity).fields

        if not field.nullable

    ]

    expressions = [

        F.count(F.lit(1)).alias("total_records"),

        F.countDistinct(
            F.col(primary_key)
        ).alias("distinct_business_keys"),

        F.count(

            F.when(
                F.col(primary_key).isNull(),
                1
            )

        ).alias("null_business_keys"),

        F.count(

            F.when(
                F.col(primary_key).rlike(r"^\s*$"),
                1
            )

        ).alias("blank_business_keys"),

        F.count(

            F.when(
                F.col(version_column).isNull(),
                1
            )

        ).alias("null_version_timestamps")

    ]

    expressions.extend([

        F.count(

            F.when(
                F.col(column).isNull(),
                1
            )

        ).alias(f"required_null_{index}")

        for index, column in enumerate(required_columns)

    ])

    row = df.agg(*expressions).first().asDict()

    required_null_counts = {

        column: row[f"required_null_{index}"]

        for index, column in enumerate(required_columns)

    }

    return {

        "total_records": row["total_records"],

        "distinct_business_keys":
            row["distinct_business_keys"],

        "null_business_keys":
            row["null_business_keys"],

        "blank_business_keys":
            row["blank_business_keys"],

        "null_version_timestamps":
            row["null_version_timestamps"],

        "excess_duplicate_records":

            row["total_records"]

            - row["null_business_keys"]

            - row["distinct_business_keys"],

        "required_null_counts":
            required_null_counts,

        "total_required_nulls":

            sum(required_null_counts.values())

    }


def classify_merge_records(
    source_df,
    target_df,
    entity
):

    source_df = enforce_deduplication_input(
        source_df,
        entity
    )

    target_df = enforce_deduplication_input(
        target_df,
        entity
    )

    primary_key = get_deduplication_primary_key(
        entity
    )

    version_column = get_deduplication_version_column(
        entity
    )

    target_columns = get_deduplication_target_columns(
        entity
    )

    source = source_df.alias("s")

    target = target_df.alias("t")

    joined = source.join(

        target,

        F.col(f"s.`{primary_key}`")
        == F.col(f"t.`{primary_key}`"),

        "left"

    )

    classified = joined.select(

        *[

            F.col(f"s.`{column}`").alias(column)

            for column in target_columns

        ],

        F.col(
            f"t.`{version_column}`"
        ).alias("_target_version"),

        F.col(
            f"t.`{primary_key}`"
        ).isNotNull().alias("_target_exists"),

        build_merge_action_expression(
            entity
        ).alias("_merge_action")

    )

    reason_mapping = F.create_map(

        *[

            expression

            for action, reason in
            MERGE_ACTION_REASONS.items()

            for expression in [
                F.lit(action),
                F.lit(reason)
            ]

        ]

    )

    return classified.withColumn(

        "_merge_reason",

        F.element_at(
            reason_mapping,
            F.col("_merge_action")
        )

    )


def enforce_merge_source(df, entity):

    report = validate_merge_source(df, entity)

    if not report["is_valid"]:

        failed_checks = [

            name

            for name, passed in report["checks"].items()

            if not passed

        ]

        raise MergeValidationError(

            f"MERGE source rejected for {entity}: "

            + ", ".join(failed_checks),

            report=report

        )

    return report


def enforce_merge_target(entity, target_table=None):

    report = validate_merge_target(
        entity,
        target_table
    )

    if not report["is_valid"]:

        failed_checks = [

            name

            for name, passed in report["checks"].items()

            if not passed

        ]

        raise MergeValidationError(

            f"MERGE target rejected for {entity}: "

            + ", ".join(failed_checks),

            report=report

        )

    return report


def execute_conditional_delta_merge(
    plan,
    execute=False
):

    if not isinstance(execute, bool):

        raise TypeError(
            "execute must be a boolean"
        )

    started_at = datetime.now(timezone.utc)

    started_timer = time.perf_counter()

    guard = validate_merge_execution_guard(plan)

    metrics = plan["metrics"]

    result = {
        "execution_id": plan["execution_id"],
        "entity": plan["entity"],
        "target_table": plan["target_table"],
        "target_table_id": plan["target_table_id"],
        "started_at": started_at.isoformat(),
        "target_version_before":
            plan["expected_target_version"],
        "target_records_before":
            plan["target_records_before"],
        "source_records":
            metrics["classified_records"],
        "planned_inserts":
            metrics["insert_records"],
        "planned_updates":
            metrics["update_records"],
        "planned_stale_skips":
            metrics["stale_records"],
        "planned_unchanged_skips":
            metrics["unchanged_records"],
        "planned_conflicts":
            metrics["conflict_records"],
        "planned_write_records":
            metrics["write_eligible_records"],
        "actual_inserted_records": None,
        "actual_updated_records": None,
        "merge_statements_executed": 0,
        "write_attempted": False,
        "write_uncertain": False,
        "guard_report": guard
    }

    if not execute:

        result["execution_status"] = "DRY_RUN"

    elif metrics["write_eligible_records"] == 0:

        result["execution_status"] = "NO_CHANGES"

        result["actual_inserted_records"] = 0
        result["actual_updated_records"] = 0

    else:

        try:

            merge_builder = build_conditional_delta_merge(
                plan
            )

            # Recheck immediately before execution.
            validate_merge_execution_guard(plan)

            result["write_attempted"] = True
            result["write_uncertain"] = True

            merge_builder.execute()

            result["merge_statements_executed"] = 1

            # Actual transaction metrics will be
            # verified in the reconciliation layer.

            result["execution_status"] = (
                "EXECUTED_PENDING_RECONCILIATION"
            )

        except Exception as error:

            result["execution_status"] = "FAILED"

            result["error_type"] = type(error).__name__

            result["error_message"] = str(error)

            raise MergeExecutionError(
                f"Delta MERGE failed: {plan['entity']}",
                report=result
            ) from error

    result["completed_at"] = (
        datetime.now(timezone.utc).isoformat()
    )

    result["duration_seconds"] = round(
        time.perf_counter() - started_timer,
        4
    )

    return result


def execute_merge_classification(
    source_df,
    target_df,
    entity
):

    # Both inputs must contain valid and unique keys.

    source_report = enforce_merge_source(
        source_df,
        entity
    )

    target_report = enforce_merge_source(
        target_df,
        entity
    )

    canonical_source = source_report["source_df"]

    canonical_target = target_report["source_df"]

    classified_df = classify_merge_records(

        canonical_source,

        canonical_target,

        entity

    )

    metrics = calculate_merge_action_metrics(
        classified_df
    )

    reconciliation = reconcile_merge_classification(

        canonical_source,

        classified_df,

        entity,

        metrics

    )

    if not reconciliation["is_reconciled"]:

        raise MergeValidationError(

            f"MERGE classification reconciliation failed: {entity}",

            report=reconciliation

        )

    groups = separate_merge_action_groups(

        classified_df,

        entity

    )

    if metrics["classified_records"] == 0:

        status = "EMPTY_INPUT"

    elif metrics["conflict_records"] > 0:

        status = "SUCCESS_WITH_CONFLICTS"

    elif metrics["write_eligible_records"] == 0:

        status = "NO_CHANGES"

    else:

        status = "SUCCESS"

    return {

        "entity": entity,

        "execution_status": status,

        "classified_df": classified_df,

        "metrics": metrics,

        "reconciliation": reconciliation,

        **groups

    }


def execute_reconciled_entity_merge(
    plan,
    execute=False
):

    execution_result = execute_conditional_delta_merge(

        plan,

        execute=execute

    )

    reconciled_result = reconcile_delta_merge_execution(

        plan,

        execution_result

    )

    return reconciled_result


def get_delta_merge_transaction(plan):

    entity = plan["entity"]

    table_name = resolve_merge_target(
        entity,
        plan["target_table"]
    )

    current_state = get_merge_target_state(
        entity,
        table_name
    )

    expected_version = (
        plan["expected_target_version"] + 1
    )

    latest_version = current_state["delta_version"]

    # --------------------------------------------------------
    # 1. Validate target identity and version
    # --------------------------------------------------------

    if current_state["table_id"] != plan["target_table_id"]:

        raise MergeReconciliationError(
            "Target table identity changed"
        )

    if latest_version < expected_version:

        raise MergeReconciliationError(
            "Expected MERGE version has not been committed"
        )

    # --------------------------------------------------------
    # 2. Retrieve relevant transaction history
    # --------------------------------------------------------

    history_rows = (
        spark.sql(
            f"DESCRIBE HISTORY "
            f"{quote_qualified_table_name(table_name)}"
        )
        .filter(
            F.col("version").between(
                expected_version,
                latest_version
            )
        )
        .orderBy("version")
        .collect()
    )

    history = [
        row.asDict()
        for row in history_rows
    ]

    expected_versions = list(
        range(
            expected_version,
            latest_version + 1
        )
    )

    actual_versions = [
        row["version"]
        for row in history
    ]

    if actual_versions != expected_versions:

        raise MergeReconciliationError(
            "Incomplete or inconsistent transaction history"
        )

    transaction = history[0]

    if transaction["operation"] != "MERGE":

        raise MergeReconciliationError(
            "Expected Delta MERGE transaction not found"
        )

    if (
        transaction.get("readVersion")
        != plan["expected_target_version"]
    ):

        raise MergeReconciliationError(
            "MERGE read version does not match plan"
        )

    # --------------------------------------------------------
    # 3. Validate subsequent maintenance operations
    # --------------------------------------------------------

    maintenance_transactions = []

    for maintenance in history[1:]:

        operation = maintenance["operation"]

        version = maintenance["version"]

        if operation not in ALLOWED_POST_MERGE_OPERATIONS:

            raise MergeReconciliationError(
                f"Unexpected post-MERGE operation: "
                f"{operation} at version {version}"
            )

        if maintenance.get("readVersion") != version - 1:

            raise MergeReconciliationError(
                f"Unexpected maintenance read version "
                f"at version {version}"
            )

        maintenance_transactions.append({
            "version": version,
            "operation": operation,
            "read_version": maintenance.get("readVersion"),
            "timestamp": maintenance["timestamp"],
            "operation_metrics":
                maintenance.get("operationMetrics")
        })

    # --------------------------------------------------------
    # 4. Verify logical data preservation
    # --------------------------------------------------------

    maintenance_data_checks = {}

    if maintenance_transactions:

        previous_df = (
            spark.read
            .format("delta")
            .option("versionAsOf", expected_version)
            .table(table_name)
        )

        for maintenance in maintenance_transactions:

            version = maintenance["version"]

            maintenance_df = (
                spark.read
                .format("delta")
                .option("versionAsOf", version)
                .table(table_name)
            )

            schema_preserved = (
                previous_df.schema
                == maintenance_df.schema
            )

            if not schema_preserved:

                raise MergeReconciliationError(
                    f"Maintenance changed schema "
                    f"at version {version}"
                )

            missing_records = (
                previous_df
                .exceptAll(maintenance_df)
                .count()
            )

            unexpected_records = (
                maintenance_df
                .exceptAll(previous_df)
                .count()
            )

            maintenance_data_checks[
                f"version_{version}_schema_preserved"
            ] = schema_preserved

            maintenance_data_checks[
                f"version_{version}_no_missing_records"
            ] = missing_records == 0

            maintenance_data_checks[
                f"version_{version}_no_unexpected_records"
            ] = unexpected_records == 0

            if missing_records or unexpected_records:

                raise MergeReconciliationError(
                    f"Maintenance changed logical records "
                    f"at version {version}"
                )

            previous_df = maintenance_df

    # --------------------------------------------------------
    # 5. Verify target remained stable during inspection
    # --------------------------------------------------------

    final_state = get_merge_target_state(
        entity,
        table_name
    )

    if final_state["table_id"] != plan["target_table_id"]:

        raise MergeReconciliationError(
            "Target identity changed during reconciliation"
        )

    if final_state["delta_version"] != latest_version:

        raise MergeReconciliationError(
            "Target version changed during reconciliation"
        )

    # --------------------------------------------------------
    # 6. Preserve existing transaction return contract
    # --------------------------------------------------------

    return {
        "table_name": table_name,

        "table_id": current_state["table_id"],

        "delta_version": transaction["version"],

        "operation": transaction["operation"],

        "read_version": transaction.get("readVersion"),

        "timestamp": transaction["timestamp"],

        "operation_parameters":
            transaction.get("operationParameters"),

        "raw_operation_metrics":
            transaction.get("operationMetrics"),

        "metrics": normalize_delta_merge_metrics(
            transaction.get("operationMetrics")
        ),

        # New maintenance-aware fields
        "merge_commit_version": transaction["version"],

        "latest_target_version": latest_version,

        "maintenance_transaction_count":
            len(maintenance_transactions),

        "maintenance_transactions":
            maintenance_transactions,

        "maintenance_data_checks":
            maintenance_data_checks,

        "maintenance_verified":
            all(maintenance_data_checks.values())
    }


def get_merge_target_contract(entity):

    get_deduplication_contract(entity)

    if entity not in MERGE_TARGET_REGISTRY:

        raise MergeValidationError(
            f"No approved MERGE target for {entity}"
        )

    return deepcopy(
        MERGE_TARGET_REGISTRY[entity]
    )


def get_merge_target_state(entity, target_table=None):

    table_name = resolve_merge_target(
        entity,
        target_table
    )

    quoted_table = quote_qualified_table_name(
        table_name
    )

    detail = spark.sql(
        f"DESCRIBE DETAIL {quoted_table}"
    ).first().asDict()

    history = (
        spark.sql(
            f"DESCRIBE HISTORY {quoted_table}"
        )
        .orderBy(F.col("version").desc())
        .first()
        .asDict()
    )

    return {
        "entity": entity,
        "table_name": table_name,
        "table_id": detail["id"],
        "storage_format": detail["format"],
        "delta_version": history["version"],
        "latest_operation": history["operation"],
        "active_files": detail["numFiles"],
        "size_bytes": detail["sizeInBytes"]
    }


def normalize_delta_merge_metrics(operation_metrics):

    metrics = dict(operation_metrics or {})

    metric_mapping = {

        "source_records": "numSourceRows",

        "inserted_records": "numTargetRowsInserted",

        "updated_records": "numTargetRowsUpdated",

        "deleted_records": "numTargetRowsDeleted",

        "copied_records": "numTargetRowsCopied",

        "output_records": "numOutputRows",

        "files_added": "numTargetFilesAdded",

        "files_removed": "numTargetFilesRemoved",

        "execution_time_ms": "executionTimeMs",

        "scan_time_ms": "scanTimeMs",

        "rewrite_time_ms": "rewriteTimeMs"

    }

    normalized = {}

    for name, delta_name in metric_mapping.items():

        value = metrics.get(delta_name)

        normalized[name] = (
            int(value)
            if value is not None
            else None
        )

    return normalized


def prepare_delta_merge_plan(
    source_df,
    entity,
    target_table=None
):

    source_report = enforce_merge_source(
        source_df,
        entity
    )

    target_report = enforce_merge_target(
        entity,
        target_table
    )

    classification = execute_merge_classification(
        source_report["source_df"],
        target_report["target_df"],
        entity
    )

    return {
        "execution_id": str(uuid4()),
        "entity": entity,
        "target_table": target_report["table_name"],
        "target_table_id": target_report["table_id"],
        "expected_target_version":
            target_report["delta_version"],
        "target_records_before":
            target_report["metrics"]["total_records"],
        "source_df": source_report["source_df"],
        "target_df_before": target_report["target_df"],
        "classification": classification,
        "metrics": classification["metrics"],
        "expressions": build_delta_merge_expressions(
            entity
        )
    }


def protect_merge_plan_snapshot(plan):

    entity = plan["entity"]

    validate_merge_execution_guard(plan)

    pinned_target_df = read_pinned_delta_snapshot(

        plan["target_table"],

        plan["expected_target_version"]

    )

    pinned_target_df = enforce_deduplication_input(

        pinned_target_df,

        entity

    )

    # Source lineage already originates from pinned
    # Bronze snapshots prepared in Cell 3.

    canonical_source_df = enforce_deduplication_input(

        plan["source_df"],

        entity

    )

    # Rebuild classification against the immutable target.
    # Do not reuse classification DataFrames referencing
    # a potentially changing target.

    classified_df = classify_merge_records(

        canonical_source_df,

        pinned_target_df,

        entity

    )

    metrics = calculate_merge_action_metrics(
        classified_df
    )

    reconciliation = reconcile_merge_classification(

        canonical_source_df,

        classified_df,

        entity,

        metrics

    )

    if not reconciliation["is_reconciled"]:

        raise MergeReconciliationError(

            f"Snapshot classification failed: {entity}",

            report=reconciliation

        )

    if metrics != plan["metrics"]:

        raise MergeExecutionError(

            f"Classification metrics changed: {entity}"

        )

    groups = separate_merge_action_groups(

        classified_df,

        entity

    )

    protected_plan = {

        **plan,

        "execution_id": str(uuid4()),

        "source_df": canonical_source_df,

        "target_df_before": pinned_target_df,

        "classification": {

            "entity": entity,

            "classified_df": classified_df,

            "metrics": metrics,

            "reconciliation": reconciliation,

            **groups

        },

        "metrics": metrics,

        "snapshot_protected": True,

        "pinned_target_version":
            plan["expected_target_version"]

    }

    validate_merge_execution_guard(
        protected_plan
    )

    return protected_plan


def read_pinned_delta_snapshot(table_name, version):

    if not isinstance(version, int) or version < 0:

        raise ValueError(
            "Delta version must be a non-negative integer"
        )

    return (
        spark.read
        .format("delta")
        .option("versionAsOf", version)
        .table(table_name)
    )


def reconcile_delta_merge_execution(
    plan,
    execution_result
):

    result = dict(execution_result)

    status = result["execution_status"]

    # --------------------------------------------------------
    # 1. Preserve original dry-run and no-change behaviour
    # --------------------------------------------------------

    if status in {"DRY_RUN", "NO_CHANGES"}:

        return ORIGINAL_RECONCILE_DELTA_MERGE_EXECUTION(
            plan,
            execution_result
        )

    if status != "EXECUTED_PENDING_RECONCILIATION":

        raise MergeReconciliationError(
            f"Unsupported execution status: {status}"
        )

    if (
        result["execution_id"] != plan["execution_id"]
        or result["target_table_id"]
        != plan["target_table_id"]
    ):

        raise MergeReconciliationError(
            "Execution result does not match MERGE plan"
        )

    entity = plan["entity"]

    try:

        # ----------------------------------------------------
        # 2. Retrieve committed MERGE and verified maintenance
        # ----------------------------------------------------

        transaction = get_delta_merge_transaction(plan)

        transaction_report = (
            validate_merge_transaction_metrics(
                plan,
                transaction
            )
        )

        merge_commit_version = (
            transaction["merge_commit_version"]
        )

        latest_verified_version = (
            transaction["latest_target_version"]
        )

        # ----------------------------------------------------
        # 3. Reconcile actual committed MERGE snapshot
        # ----------------------------------------------------

        actual_df = (
            spark.read
            .format("delta")
            .option(
                "versionAsOf",
                merge_commit_version
            )
            .table(plan["target_table"])
        )

        data_report = reconcile_post_merge_data(
            plan,
            actual_df
        )

        protected_report = (
            validate_preserved_merge_records(
                plan,
                actual_df
            )
        )

        # ----------------------------------------------------
        # 4. Consolidate original reconciliation checks
        # ----------------------------------------------------

        checks = {}

        for prefix, report in [
            ("transaction", transaction_report),
            ("data", data_report),
            ("protected", protected_report)
        ]:

            for name, passed in report["checks"].items():

                checks[f"{prefix}.{name}"] = passed

        # ----------------------------------------------------
        # 5. Include maintenance preservation checks
        # ----------------------------------------------------

        for name, passed in (
            transaction["maintenance_data_checks"].items()
        ):

            checks[f"maintenance.{name}"] = passed

        checks["maintenance_transactions_verified"] = (
            transaction["maintenance_verified"]
        )

        # ----------------------------------------------------
        # 6. Validate final target identity and stability
        # ----------------------------------------------------

        final_state = get_merge_target_state(
            entity,
            plan["target_table"]
        )

        checks["final_target_version_stable"] = (
            final_state["delta_version"]
            == latest_verified_version
        )

        checks["final_target_identity_stable"] = (
            final_state["table_id"]
            == plan["target_table_id"]
        )

        reconciled = all(checks.values())

        # ----------------------------------------------------
        # 7. Preserve existing result contract
        # ----------------------------------------------------

        result.update({

            "transaction": transaction,

            "transaction_report":
                transaction_report,

            "data_report":
                data_report,

            "protected_report":
                protected_report,

            "target_version_after":
                latest_verified_version,

            "target_records_after":
                data_report["actual_records"],

            "actual_inserted_records":
                transaction["metrics"]["inserted_records"],

            "actual_updated_records":
                transaction["metrics"]["updated_records"],

            "actual_deleted_records":
                transaction["metrics"]["deleted_records"],

            "reconciliation_checks":
                checks,

            "total_reconciliation_checks":
                len(checks),

            "passed_reconciliation_checks":
                sum(checks.values()),

            "is_reconciled":
                reconciled,

            "write_uncertain":
                not reconciled,

            "reconciliation_status":
                "SUCCESS" if reconciled else "FAILED",

            "execution_status":
                (
                    "SUCCESS_WITH_CONFLICTS"
                    if plan["metrics"]["conflict_records"] > 0
                    else "SUCCESS"
                )
                if reconciled
                else "RECONCILIATION_FAILED",

            # New maintenance-aware fields

            "merge_commit_version":
                merge_commit_version,

            "latest_verified_target_version":
                latest_verified_version,

            "maintenance_transaction_count":
                transaction["maintenance_transaction_count"],

            "maintenance_transactions":
                transaction["maintenance_transactions"],

            "maintenance_verified":
                transaction["maintenance_verified"]

        })

    except Exception as error:

        result.update({

            "execution_status":
                "RECONCILIATION_FAILED",

            "reconciliation_status":
                "FAILED",

            "is_reconciled":
                False,

            "write_uncertain":
                True,

            "error_type":
                type(error).__name__,

            "error_message":
                str(error)

        })

        raise MergeReconciliationError(
            "Post-MERGE verification failed",
            report=result
        ) from error

    if not result["is_reconciled"]:

        raise MergeReconciliationError(
            "MERGE reconciliation checks failed",
            report=result
        )

    return result


def reconcile_merge_classification(
    source_df,
    classified_df,
    entity,
    metrics
):

    columns = get_deduplication_target_columns(
        entity
    )

    primary_key = get_deduplication_primary_key(
        entity
    )

    original = source_df.select(*columns)

    classified_content = classified_df.select(
        *columns
    )

    source_count = original.count()

    missing_records = (

        original

        .exceptAll(classified_content)

        .count()

    )

    unexpected_records = (

        classified_content

        .exceptAll(original)

        .count()

    )

    duplicate_classified_keys = (

        classified_df

        .groupBy(primary_key)

        .count()

        .filter(F.col("count") > 1)

        .count()

    )

    missing_reasons = (

        classified_df

        .filter(F.col("_merge_reason").isNull())

        .count()

    )

    checks = {

        "all_source_records_classified":

            source_count
            == metrics["classified_records"],

        "action_counts_reconciled":

            sum(metrics["action_counts"].values())
            == source_count,

        "zero_unknown_actions":

            metrics["unknown_records"] == 0,

        "zero_missing_source_records":

            missing_records == 0,

        "zero_unexpected_source_records":

            unexpected_records == 0,

        "unique_classified_business_keys":

            duplicate_classified_keys == 0,

        "all_action_reasons_available":

            missing_reasons == 0,

        "write_skip_conflict_counts_reconciled":

            metrics["write_eligible_records"]

            + metrics["skipped_records"]

            + metrics["conflict_records"]

            == source_count

    }

    return {

        "source_records": source_count,

        "missing_records": missing_records,

        "unexpected_records": unexpected_records,

        "checks": checks,

        "total_checks": len(checks),

        "passed_checks": sum(checks.values()),

        "is_reconciled": all(checks.values())

    }


def reconcile_post_merge_data(
    plan,
    actual_df
):

    entity = plan["entity"]

    columns = get_deduplication_target_columns(
        entity
    )

    expected_df = build_expected_post_merge_dataframe(
        plan
    )

    actual_df = enforce_deduplication_input(
        actual_df,
        entity
    ).select(*columns)

    actual_metrics = calculate_merge_record_metrics(
        actual_df,
        entity
    )

    expected_count = (

        plan["target_records_before"]

        + plan["metrics"]["insert_records"]

    )

    missing_records = (

        expected_df

        .exceptAll(actual_df)

        .count()

    )

    unexpected_records = (

        actual_df

        .exceptAll(expected_df)

        .count()

    )

    checks = {

        "expected_final_record_count":

            actual_metrics["total_records"]
            == expected_count,

        "unique_business_keys":

            actual_metrics["excess_duplicate_records"]
            == 0,

        "zero_null_business_keys":

            actual_metrics["null_business_keys"] == 0,

        "zero_blank_business_keys":

            actual_metrics["blank_business_keys"] == 0,

        "zero_null_version_timestamps":

            actual_metrics["null_version_timestamps"]
            == 0,

        "zero_required_field_nulls":

            actual_metrics["total_required_nulls"] == 0,

        "zero_missing_expected_records":

            missing_records == 0,

        "zero_unexpected_records":

            unexpected_records == 0

    }

    return {

        "entity": entity,

        "expected_records": expected_count,

        "actual_records":
            actual_metrics["total_records"],

        "missing_records": missing_records,

        "unexpected_records": unexpected_records,

        "checks": checks,

        "total_checks": len(checks),

        "passed_checks": sum(checks.values()),

        "is_reconciled": all(checks.values())

    }


def resolve_merge_target(entity, target_table=None):

    contract = get_merge_target_contract(entity)

    approved_table = contract["table_name"]

    if target_table is None:

        target_table = approved_table

    if target_table != approved_table:

        raise MergeValidationError(

            f"Unapproved MERGE target: {target_table}"

        )

    if not contract["write_enabled"]:

        raise MergeValidationError(

            f"MERGE writes disabled for {entity}"

        )

    return target_table


def separate_merge_action_groups(
    classified_df,
    entity
):

    target_columns = get_deduplication_target_columns(
        entity
    )

    action_dfs = {

        action: classified_df.filter(

            F.col("_merge_action") == action

        )

        for action in MERGE_ACTION_NAMES

    }

    write_df = (

        classified_df

        .filter(

            F.col("_merge_action").isin(
                "INSERT",
                "UPDATE"
            )

        )

        .select(*target_columns)

    )

    return {

        "action_dfs": action_dfs,

        "write_df": write_df,

        "conflict_df":
            action_dfs["VERSION_CONFLICT"],

        "skipped_df":

            classified_df.filter(

                F.col("_merge_action").isin(

                    "SKIP_STALE",
                    "SKIP_UNCHANGED"

                )

            )

    }


def validate_merge_execution_guard(plan):

    entity = plan["entity"]

    approved_table = resolve_merge_target(
        entity,
        plan["target_table"]
    )

    contract = get_merge_target_contract(entity)

    current_state = get_merge_target_state(
        entity,
        approved_table
    )

    checks = {
        "approved_target":
            approved_table == plan["target_table"],

        "registered_target_identity":
            current_state["table_id"]
            == contract["table_id"],

        "planned_target_identity":
            current_state["table_id"]
            == plan["target_table_id"],

        "target_version_unchanged":
            current_state["delta_version"]
            == plan["expected_target_version"],

        "delta_storage_format":
            current_state["storage_format"].lower()
            == "delta",

        "classification_reconciled":
            plan["classification"]["reconciliation"][
                "is_reconciled"
            ],

        "zero_unknown_actions":
            plan["metrics"]["unknown_records"] == 0,

        "delete_disabled":
            not plan["expressions"]["allow_delete"],

        "schema_evolution_disabled":
            not plan["expressions"][
                "allow_schema_evolution"
            ]
    }

    report = {
        "entity": entity,
        "current_state": current_state,
        "checks": checks,
        "total_checks": len(checks),
        "passed_checks": sum(checks.values()),
        "is_valid": all(checks.values())
    }

    if not report["is_valid"]:

        failed_checks = [
            name
            for name, passed in checks.items()
            if not passed
        ]

        raise MergeExecutionError(
            "MERGE execution guard rejected: "
            + ", ".join(failed_checks),
            report=report
        )

    return report


def validate_merge_source(df, entity):

    schema_report = validate_deduplication_input(
        df,
        entity
    )

    if not schema_report["is_valid"]:

        raise MergeValidationError(

            f"Invalid MERGE source schema: {entity}",

            report=schema_report

        )

    canonical_df = enforce_deduplication_input(
        df,
        entity
    )

    metrics = calculate_merge_record_metrics(
        canonical_df,
        entity
    )

    checks = {

        "source_schema_valid":
            schema_report["is_valid"],

        "canonical_column_order":

            canonical_df.columns

            == get_deduplication_target_columns(entity),

        "unique_business_keys":

            metrics["excess_duplicate_records"] == 0,

        "zero_null_business_keys":

            metrics["null_business_keys"] == 0,

        "zero_blank_business_keys":

            metrics["blank_business_keys"] == 0,

        "zero_null_version_timestamps":

            metrics["null_version_timestamps"] == 0,

        "zero_required_field_nulls":

            metrics["total_required_nulls"] == 0,

        "all_metadata_columns_available":

            set(METADATA_COLUMNS).issubset(
                canonical_df.columns
            )

    }

    return {

        "entity": entity,

        "source_df": canonical_df,

        "metrics": metrics,

        "checks": checks,

        "total_checks": len(checks),

        "passed_checks": sum(checks.values()),

        "is_valid": all(checks.values()),

        "is_empty": metrics["total_records"] == 0

    }


def validate_merge_target(entity, target_table=None):

    table_name = resolve_merge_target(
        entity,
        target_table
    )

    contract = get_merge_target_contract(entity)

    if not spark.catalog.tableExists(table_name):

        raise MergeValidationError(

            f"MERGE target does not exist: {table_name}"

        )

    quoted_name = quote_qualified_table_name(
        table_name
    )

    detail = spark.sql(

        f"DESCRIBE DETAIL {quoted_name}"

    ).first().asDict()

    history = (

        spark.sql(
            f"DESCRIBE HISTORY {quoted_name}"
        )

        .orderBy(F.col("version").desc())

        .first()

        .asDict()

    )

    catalog_metadata = spark.catalog.getTable(
        table_name
    )

    # Read the specific target version being validated.

    target_df = (

        spark.read

        .format("delta")

        .option("versionAsOf", history["version"])

        .table(table_name)

    )

    expected_schema = get_silver_schema(entity)

    actual_schema = target_df.schema

    expected_fields = [

        (field.name, field.dataType, field.nullable)

        for field in expected_schema.fields

    ]

    actual_fields = [

        (field.name, field.dataType, field.nullable)

        for field in actual_schema.fields

    ]

    if expected_fields != actual_fields:

        raise MergeValidationError(

            f"Physical target schema mismatch: {table_name}"

        )

    metrics = calculate_merge_record_metrics(
        target_df,
        entity
    )

    checks = {

        "approved_target":

            table_name == contract["table_name"],

        "target_exists":

            spark.catalog.tableExists(table_name),

        "target_identity_preserved":

            detail["id"] == contract["table_id"],

        "delta_storage_format":

            detail["format"].lower() == "delta",

        "managed_table":

            catalog_metadata.tableType.upper()
            == "MANAGED",

        "persistent_table":

            not catalog_metadata.isTemporary,

        "physical_schema_matches":

            expected_fields == actual_fields,

        "unique_target_business_keys":

            metrics["excess_duplicate_records"] == 0,

        "zero_null_target_keys":

            metrics["null_business_keys"] == 0,

        "zero_blank_target_keys":

            metrics["blank_business_keys"] == 0,

        "zero_null_target_versions":

            metrics["null_version_timestamps"] == 0,

        "zero_required_target_nulls":

            metrics["total_required_nulls"] == 0

    }

    return {

        "entity": entity,

        "table_name": table_name,

        "table_id": detail["id"],

        "delta_version": history["version"],

        "target_df": target_df,

        "metrics": metrics,

        "checks": checks,

        "total_checks": len(checks),

        "passed_checks": sum(checks.values()),

        "is_valid": all(checks.values()),

        "is_empty": metrics["total_records"] == 0

    }


def validate_merge_transaction_metrics(
    plan,
    transaction
):

    planned = plan["metrics"]

    actual = transaction["metrics"]

    checks = {

        "transaction_is_merge":

            transaction["operation"] == "MERGE",

        "expected_transaction_version":

            transaction["delta_version"]
            == plan["expected_target_version"] + 1,

        "expected_read_version":

            transaction["read_version"]
            == plan["expected_target_version"],

        "target_identity_preserved":

            transaction["table_id"]
            == plan["target_table_id"],

        "actual_inserts_match_plan":

            actual["inserted_records"]
            == planned["insert_records"],

        "actual_updates_match_plan":

            actual["updated_records"]
            == planned["update_records"],

        "zero_deleted_records":

            actual["deleted_records"] == 0,

        "source_records_match_write_candidates":

            actual["source_records"]
            == planned["write_eligible_records"]

    }

    return {

        "checks": checks,

        "total_checks": len(checks),

        "passed_checks": sum(checks.values()),

        "is_valid": all(checks.values())

    }


def validate_preserved_merge_records(
    plan,
    actual_df
):

    entity = plan["entity"]

    primary_key = get_deduplication_primary_key(
        entity
    )

    columns = get_deduplication_target_columns(
        entity
    )

    protected_keys = (

        plan["classification"]["classified_df"]

        .filter(

            F.col("_merge_action").isin(

                "SKIP_STALE",

                "SKIP_UNCHANGED",

                "VERSION_CONFLICT"

            )

        )

        .select(primary_key)

    )

    expected_protected = (

        plan["target_df_before"]

        .join(
            protected_keys,
            primary_key,
            "inner"
        )

        .select(*columns)

    )

    actual_protected = (

        actual_df

        .join(
            protected_keys,
            primary_key,
            "inner"
        )

        .select(*columns)

    )

    expected_count = (

        plan["metrics"]["skipped_records"]

        + plan["metrics"]["conflict_records"]

    )

    actual_count = actual_protected.count()

    missing_records = (

        expected_protected

        .exceptAll(actual_protected)

        .count()

    )

    changed_records = (

        actual_protected

        .exceptAll(expected_protected)

        .count()

    )

    checks = {

        "protected_record_count_matches":

            actual_count == expected_count,

        "zero_missing_protected_records":

            missing_records == 0,

        "zero_changed_protected_records":

            changed_records == 0

    }

    return {

        "expected_protected_records":
            expected_count,

        "actual_protected_records":
            actual_count,

        "missing_records": missing_records,

        "changed_records": changed_records,

        "checks": checks,

        "total_checks": len(checks),

        "passed_checks": sum(checks.values()),

        "is_valid": all(checks.values())

    }
