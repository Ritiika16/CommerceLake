"""CommerceLake audit logging utilities.

Extracted from validated Databricks notebooks.
Requires a configured Databricks/Spark runtime for storage operations.
"""

from datetime import datetime, timezone

from time import perf_counter

import uuid

import hashlib

import json

from pyspark.sql import functions as F

from pyspark.sql import types as T

PROJECT_NAME = "CommerceLake"

ENVIRONMENT = "development"

CATALOG = "commercelake"

MONITORING_SCHEMA = "monitoring"

BRONZE_SCHEMA = "bronze"

BASE_PATH = "/Volumes/commercelake/landing/source_data"

PIPELINE_RUNS_TABLE = (
    f"{CATALOG}.{MONITORING_SCHEMA}.pipeline_runs"
)

INGESTION_LOG_TABLE = (
    f"{CATALOG}.{MONITORING_SCHEMA}.ingestion_log"
)

ERROR_LOG_TABLE = (
    f"{CATALOG}.{MONITORING_SCHEMA}.error_log"
)

AUDIT_TABLES = {
    "pipeline_runs": PIPELINE_RUNS_TABLE,
    "ingestion_log": INGESTION_LOG_TABLE,
    "error_log": ERROR_LOG_TABLE
}

EXPECTED_PIPELINE_SCHEMA = [
    ("pipeline_run_id", "string", False),
    ("pipeline_name", "string", False),
    ("execution_type", "string", False),
    ("environment", "string", False),
    ("is_test_run", "boolean", False),
    ("is_backfilled", "boolean", False),
    ("start_timestamp", "timestamp", False),
    ("end_timestamp", "timestamp", True),
    ("duration_seconds", "double", True),
    ("discovered_files", "bigint", True),
    ("planned_files", "bigint", True),
    ("processed_files", "bigint", True),
    ("successful_files", "bigint", True),
    ("planning_skipped_files", "bigint", True),
    ("runtime_skipped_files", "bigint", True),
    ("failed_files", "bigint", True),
    ("unprocessed_files", "bigint", True),
    ("uncertain_write_files", "bigint", True),
    ("total_source_records", "bigint", True),
    ("total_inserted_records", "bigint", True),
    ("pipeline_status", "string", False),
    ("error_message", "string", True),
    ("created_at", "timestamp", False),
    ("updated_at", "timestamp", False)
]

EXPECTED_INGESTION_SCHEMA = [
    ("ingestion_log_id", "string", False),
    ("pipeline_run_id", "string", False),
    ("entity", "string", False),
    ("batch_id", "string", False),
    ("is_backfilled", "boolean", False),
    ("source_file_path", "string", False),
    ("file_format", "string", False),
    ("file_size_bytes", "bigint", True),
    ("target_table", "string", False),
    ("execution_sequence", "int", True),
    ("attempt_number", "int", False),
    ("start_timestamp", "timestamp", True),
    ("end_timestamp", "timestamp", True),
    ("duration_seconds", "double", True),
    ("source_records", "bigint", True),
    ("inserted_records", "bigint", True),
    ("delta_version", "bigint", True),
    ("write_uncertain", "boolean", False),
    ("file_status", "string", False),
    ("skip_stage", "string", True),
    ("message", "string", True),
    ("created_at", "timestamp", False),
    ("updated_at", "timestamp", False)
]

EXPECTED_ERROR_SCHEMA = [
    ("error_id", "string", False),
    ("pipeline_run_id", "string", False),
    ("ingestion_log_id", "string", True),
    ("is_backfilled", "boolean", False),
    ("entity", "string", True),
    ("batch_id", "string", True),
    ("source_file_path", "string", True),
    ("target_table", "string", True),
    ("error_timestamp", "timestamp", False),
    ("error_stage", "string", False),
    ("error_type", "string", False),
    ("error_message", "string", False),
    ("severity", "string", False),
    ("is_retryable", "boolean", True),
    ("created_at", "timestamp", False)
]

from uuid import UUID, uuid4

from math import isfinite

VALID_PIPELINE_STATUSES = {
    "RUNNING",
    "SUCCESS",
    "FAILED",
    "NO_NEW_FILES"
}

TERMINAL_PIPELINE_STATUSES = {
    "SUCCESS",
    "FAILED",
    "NO_NEW_FILES"
}

VALID_EXECUTION_TYPES = {
    "INITIAL",
    "INCREMENTAL",
    "RERUN",
    "GUARD_TEST",
    "FAILURE_TEST"
}

VALID_PIPELINE_TRANSITIONS = {
    "RUNNING": {
        "SUCCESS",
        "FAILED",
        "NO_NEW_FILES"
    },
    "SUCCESS": set(),
    "FAILED": set(),
    "NO_NEW_FILES": set()
}

PIPELINE_FILE_METRIC_COLUMNS = [
    "discovered_files",
    "planned_files",
    "processed_files",
    "successful_files",
    "planning_skipped_files",
    "runtime_skipped_files",
    "failed_files",
    "unprocessed_files",
    "uncertain_write_files"
]

PIPELINE_RECORD_METRIC_COLUMNS = [
    "total_source_records",
    "total_inserted_records"
]

PIPELINE_METRIC_COLUMNS = (
    PIPELINE_FILE_METRIC_COLUMNS
    + PIPELINE_RECORD_METRIC_COLUMNS
)

def get_utc_timestamp():

    return datetime.now(timezone.utc)

def generate_pipeline_run_id():

    return str(uuid4())

def validate_pipeline_run_id(pipeline_run_id):

    if not isinstance(pipeline_run_id, str):
        raise ValueError(
            "Pipeline run ID must be a string."
        )

    try:
        parsed_id = UUID(pipeline_run_id)

    except ValueError as error:
        raise ValueError(
            "Invalid pipeline run UUID."
        ) from error

    if str(parsed_id) != pipeline_run_id:
        raise ValueError(
            "Pipeline run ID must use canonical UUID format."
        )

    return pipeline_run_id

def normalize_utc_timestamp(value):

    if value is None:
        return None

    if not isinstance(value, datetime):
        raise TypeError(
            "Timestamp must be a datetime object."
        )

    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(
            "Timezone-aware timestamp required."
        )

    return value.astimezone(timezone.utc)

def validate_non_negative_metric(
    metric_name,
    value
):

    if value is None:
        return None

    if isinstance(value, bool):
        raise TypeError(
            f"{metric_name} cannot be a boolean."
        )

    if not isinstance(value, int):
        raise TypeError(
            f"{metric_name} must be an integer."
        )

    if value < 0:
        raise ValueError(
            f"{metric_name} cannot be negative."
        )

    if value > 9223372036854775807:
        raise ValueError(
            f"{metric_name} exceeds BIGINT capacity."
        )

    return value

def validate_duration_seconds(value):

    if value is None:
        return None

    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
    ):
        raise TypeError(
            "Duration must be numeric."
        )

    duration = float(value)

    if not isfinite(duration) or duration < 0:
        raise ValueError(
            "Duration must be finite and non-negative."
        )

    return duration

def validate_pipeline_transition(
    current_status,
    new_status
):

    if current_status not in VALID_PIPELINE_STATUSES:
        raise ValueError(
            f"Invalid current status: {current_status}"
        )

    if new_status not in VALID_PIPELINE_STATUSES:
        raise ValueError(
            f"Invalid new status: {new_status}"
        )

    if new_status not in VALID_PIPELINE_TRANSITIONS[
        current_status
    ]:
        raise ValueError(
            f"Invalid status transition: "
            f"{current_status} -> {new_status}"
        )

    return True

PIPELINE_RECORD_COLUMNS = [
    column[0]
    for column in EXPECTED_PIPELINE_SCHEMA
]

PIPELINE_REQUIRED_COLUMNS = [
    column[0]
    for column in EXPECTED_PIPELINE_SCHEMA
    if not column[2]
]

PIPELINE_RECORD_COLUMNS = [
    column[0]
    for column in EXPECTED_PIPELINE_SCHEMA
]

PIPELINE_REQUIRED_COLUMNS = [
    column[0]
    for column in EXPECTED_PIPELINE_SCHEMA
    if not column[2]
]

def validate_required_string(field_name, value):

    if not isinstance(value, str):
        raise TypeError(
            f"{field_name} must be a string."
        )

    if not value.strip():
        raise ValueError(
            f"{field_name} cannot be empty."
        )

    return value.strip()

def validate_pipeline_record(record):

    if not isinstance(record, dict):
        raise TypeError(
            "Pipeline record must be a dictionary."
        )

    # Work on a copy to preserve the original record

    validated_record = record.copy()


    # 1. Validate record structure

    missing_columns = (
        set(PIPELINE_RECORD_COLUMNS)
        - set(validated_record)
    )

    unexpected_columns = (
        set(validated_record)
        - set(PIPELINE_RECORD_COLUMNS)
    )

    if missing_columns:
        raise ValueError(
            f"Missing pipeline columns: "
            f"{sorted(missing_columns)}"
        )

    if unexpected_columns:
        raise ValueError(
            f"Unexpected pipeline columns: "
            f"{sorted(unexpected_columns)}"
        )


    # 2. Validate mandatory fields

    for column in PIPELINE_REQUIRED_COLUMNS:

        if validated_record[column] is None:
            raise ValueError(
                f"Required field cannot be NULL: "
                f"{column}"
            )


    # 3. Validate pipeline identification

    validated_record["pipeline_run_id"] = (
        validate_pipeline_run_id(
            validated_record["pipeline_run_id"]
        )
    )

    for column in [
        "pipeline_name",
        "environment",
        "execution_type",
        "pipeline_status"
    ]:

        validated_record[column] = (
            validate_required_string(
                column,
                validated_record[column]
            )
        )


    # 4. Validate execution type

    execution_type = validated_record[
        "execution_type"
    ]

    if execution_type not in VALID_EXECUTION_TYPES:
        raise ValueError(
            f"Invalid execution type: {execution_type}"
        )


    # 5. Validate pipeline status

    pipeline_status = validated_record[
        "pipeline_status"
    ]

    if pipeline_status not in VALID_PIPELINE_STATUSES:
        raise ValueError(
            f"Invalid pipeline status: {pipeline_status}"
        )


    # 6. Validate boolean flags

    for column in [
        "is_test_run",
        "is_backfilled"
    ]:

        if not isinstance(
            validated_record[column],
            bool
        ):
            raise TypeError(
                f"{column} must be a boolean."
            )


    # 7. Normalize timestamps

    for column in [
        "start_timestamp",
        "end_timestamp",
        "created_at",
        "updated_at"
    ]:

        validated_record[column] = (
            normalize_utc_timestamp(
                validated_record[column]
            )
        )

    start_timestamp = validated_record[
        "start_timestamp"
    ]

    end_timestamp = validated_record[
        "end_timestamp"
    ]

    if (
        end_timestamp is not None
        and end_timestamp < start_timestamp
    ):
        raise ValueError(
            "End timestamp cannot precede "
            "start timestamp."
        )

    if (
        validated_record["updated_at"]
        < validated_record["created_at"]
    ):
        raise ValueError(
            "Updated timestamp cannot precede "
            "created timestamp."
        )


    # 8. Validate execution duration

    validated_record["duration_seconds"] = (
        validate_duration_seconds(
            validated_record["duration_seconds"]
        )
    )


    # 9. Validate file and record metrics

    for metric in PIPELINE_METRIC_COLUMNS:

        validated_record[metric] = (
            validate_non_negative_metric(
                metric,
                validated_record[metric]
            )
        )


    # 10. Validate error message

    error_message = validated_record[
        "error_message"
    ]

    if error_message is not None:

        validated_record["error_message"] = (
            validate_required_string(
                "error_message",
                error_message
            )
        )


    # 11. Validate RUNNING pipeline state

    if pipeline_status == "RUNNING":

        if end_timestamp is not None:
            raise ValueError(
                "RUNNING pipeline cannot have "
                "an end timestamp."
            )

        if validated_record["duration_seconds"] is not None:
            raise ValueError(
                "RUNNING pipeline cannot have "
                "a finalized duration."
            )


    # 12. Validate terminal pipeline state

    if pipeline_status in TERMINAL_PIPELINE_STATUSES:

        if end_timestamp is None:
            raise ValueError(
                "Terminal pipeline requires "
                "an end timestamp."
            )

        if not validated_record["is_backfilled"]:

            if validated_record["duration_seconds"] is None:
                raise ValueError(
                    "Live terminal execution requires "
                    "a duration."
                )


    # 13. Validate successful pipeline outcome

    if pipeline_status == "SUCCESS":

        for metric in [
            "failed_files",
            "unprocessed_files",
            "uncertain_write_files"
        ]:

            value = validated_record[metric]

            if value is not None and value != 0:
                raise ValueError(
                    f"SUCCESS pipeline requires "
                    f"{metric} to be zero."
                )

            if (
                not validated_record["is_backfilled"]
                and value is None
            ):
                raise ValueError(
                    f"Live SUCCESS pipeline requires "
                    f"a known value for {metric}."
                )


    # 14. Validate NO_NEW_FILES outcome

    if pipeline_status == "NO_NEW_FILES":

        for metric in [
            "planned_files",
            "processed_files",
            "successful_files",
            "runtime_skipped_files",
            "failed_files",
            "unprocessed_files",
            "uncertain_write_files",
            "total_inserted_records"
        ]:

            if validated_record[metric] != 0:
                raise ValueError(
                    f"NO_NEW_FILES requires "
                    f"{metric} to be zero."
                )


    # 15. Validate failed pipeline outcome

    if pipeline_status == "FAILED":

        if not validated_record["error_message"]:
            raise ValueError(
                "FAILED pipeline requires "
                "an error message."
            )


    # Return validated and normalized record

    return validated_record

from uuid import uuid4

AUDIT_TABLE_PRIMARY_KEYS = {
    PIPELINE_RUNS_TABLE: "pipeline_run_id",
    INGESTION_LOG_TABLE: "ingestion_log_id",
    ERROR_LOG_TABLE: "error_id"
}

VALID_AUDIT_MERGE_MODES = {
    "INSERT_ONLY",
    "UPSERT",
    "UPDATE_ONLY"
}

AUDIT_IMMUTABLE_COLUMNS = {
    PIPELINE_RUNS_TABLE: {
        "pipeline_run_id",
        "pipeline_name",
        "execution_type",
        "environment",
        "is_test_run",
        "is_backfilled",
        "start_timestamp",
        "created_at"
    },

    INGESTION_LOG_TABLE: {
        "ingestion_log_id",
        "pipeline_run_id",
        "entity",
        "batch_id",
        "is_backfilled",
        "source_file_path",
        "file_format",
        "target_table",
        "attempt_number",
        "created_at"
    },

    ERROR_LOG_TABLE: {
        field[0]
        for field in EXPECTED_ERROR_SCHEMA
    }
}

def create_audit_dataframe(table_name, record):

    if table_name not in AUDIT_TABLE_PRIMARY_KEYS:
        raise ValueError(
            f"Unsupported audit table: {table_name}"
        )

    if not isinstance(record, dict):
        raise TypeError(
            "Audit record must be a dictionary."
        )

    target_schema = spark.table(
        table_name
    ).schema

    expected_columns = [
        field.name
        for field in target_schema.fields
    ]

    missing_columns = (
        set(expected_columns) - set(record)
    )

    unexpected_columns = (
        set(record) - set(expected_columns)
    )

    if missing_columns or unexpected_columns:
        raise ValueError(
            f"Audit schema mismatch. "
            f"Missing={sorted(missing_columns)}, "
            f"Unexpected={sorted(unexpected_columns)}"
        )

    ordered_record = tuple(
        record[column]
        for column in expected_columns
    )

    return spark.createDataFrame(
        [ordered_record],
        schema=target_schema
    )

def merge_audit_record(
    table_name,
    record,
    merge_mode="INSERT_ONLY"
):

    # Validate target table

    if table_name not in AUDIT_TABLE_PRIMARY_KEYS:
        raise ValueError(
            f"Unsupported audit table: {table_name}"
        )

    if merge_mode not in VALID_AUDIT_MERGE_MODES:
        raise ValueError(
            f"Unsupported merge mode: {merge_mode}"
        )


    # Error events must remain immutable

    if (
        table_name == ERROR_LOG_TABLE
        and merge_mode != "INSERT_ONLY"
    ):
        raise ValueError(
            "Error log supports INSERT_ONLY mode."
        )


    # Identify primary key

    primary_key = AUDIT_TABLE_PRIMARY_KEYS[
        table_name
    ]

    record_id = validate_required_string(
        primary_key,
        record.get(primary_key)
    )


    # Create source DataFrame

    source_df = create_audit_dataframe(
        table_name,
        record
    )


    # Check existing target records

    existing_records = (
        spark.table(table_name)
        .filter(F.col(primary_key) == record_id)
        .limit(2)
        .collect()
    )

    existing_count = len(existing_records)

    if existing_count > 1:
        raise RuntimeError(
            f"Duplicate audit primary key detected: "
            f"{record_id}"
        )


    # Prevent modifications to immutable fields

    if existing_count == 1:

        immutable_columns = (
            AUDIT_IMMUTABLE_COLUMNS[table_name]
        )

        existing_record = existing_records[0].asDict()

        incoming_record = source_df.first().asDict()

        for column in immutable_columns:

            if (
                existing_record[column]
                != incoming_record[column]
            ):
                raise ValueError(
                    f"Immutable audit field mismatch: "
                    f"{column}"
                )


    # Skip existing records in INSERT_ONLY mode

    if (
        existing_count == 1
        and merge_mode == "INSERT_ONLY"
    ):

        return {
            "table_name": table_name,
            "record_id": record_id,
            "merge_mode": merge_mode,
            "action": "SKIPPED",
            "status": "SUCCESS"
        }


    # UPDATE_ONLY requires an existing record

    if (
        existing_count == 0
        and merge_mode == "UPDATE_ONLY"
    ):
        raise ValueError(
            f"Audit record not found: {record_id}"
        )


    # Determine updateable columns

    immutable_columns = (
        AUDIT_IMMUTABLE_COLUMNS[table_name]
    )

    update_columns = [
        column
        for column in source_df.columns
        if column not in immutable_columns
    ]


    # Create unique temporary view

    temp_view = (
        f"audit_merge_{uuid4().hex}"
    )

    source_df.createOrReplaceTempView(
        temp_view
    )


    try:

        merge_sql = f"""
            MERGE INTO {table_name} AS target
            USING {temp_view} AS source
            ON target.`{primary_key}` =
               source.`{primary_key}`
        """


        # Configure update operation

        if merge_mode in {
            "UPSERT",
            "UPDATE_ONLY"
        }:

            update_assignments = ",\n".join(
                f"target.`{column}` = "
                f"source.`{column}`"
                for column in update_columns
            )

            merge_sql += f"""
                WHEN MATCHED THEN
                UPDATE SET
                {update_assignments}
            """


        # Configure insert operation

        if merge_mode in {
            "INSERT_ONLY",
            "UPSERT"
        }:

            merge_sql += """
                WHEN NOT MATCHED THEN
                INSERT *
            """


        # Execute Delta MERGE

        spark.sql(merge_sql).collect()


        # Verify unique persisted record

        persisted_records = (
            spark.table(table_name)
            .filter(
                F.col(primary_key) == record_id
            )
            .limit(2)
            .collect()
        )

        if len(persisted_records) != 1:
            raise RuntimeError(
                "Audit MERGE verification failed."
            )


        # Verify persisted field values

        persisted_record = (
            persisted_records[0].asDict()
        )

        expected_record = (
            source_df.first().asDict()
        )

        mismatched_columns = [
            column
            for column in source_df.columns
            if persisted_record[column]
            != expected_record[column]
        ]

        if mismatched_columns:
            raise RuntimeError(
                f"Audit record verification failed. "
                f"Mismatched columns: "
                f"{mismatched_columns}"
            )


        action = (
            "INSERTED"
            if existing_count == 0
            else "UPDATED"
        )

        return {
            "table_name": table_name,
            "record_id": record_id,
            "merge_mode": merge_mode,
            "action": action,
            "status": "SUCCESS"
        }


    finally:

        # Always clean up temporary view

        spark.catalog.dropTempView(
            temp_view
        )

def build_pipeline_run_record(
    pipeline_name,
    execution_type,
    pipeline_run_id=None,
    start_timestamp=None,
    environment=ENVIRONMENT,
    is_test_run=False
):

    # Generate or validate pipeline run ID

    if pipeline_run_id is None:

        pipeline_run_id = (
            generate_pipeline_run_id()
        )

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )


    # Generate or normalize start timestamp

    if start_timestamp is None:

        start_timestamp = get_utc_timestamp()

    start_timestamp = normalize_utc_timestamp(
        start_timestamp
    )


    # Audit creation timestamp

    audit_timestamp = get_utc_timestamp()


    # Initialize all expected columns

    record = {
        column: None
        for column in PIPELINE_RECORD_COLUMNS
    }


    # Populate initial execution information

    record.update({

        "pipeline_run_id": pipeline_run_id,

        "pipeline_name": pipeline_name,

        "execution_type": execution_type,

        "environment": environment,

        "is_test_run": is_test_run,

        "is_backfilled": False,

        "start_timestamp": start_timestamp,

        "end_timestamp": None,

        "duration_seconds": None,

        "pipeline_status": "RUNNING",

        "error_message": None,

        "created_at": audit_timestamp,

        "updated_at": audit_timestamp
    })


    # Validate complete pipeline record

    return validate_pipeline_record(record)

def register_pipeline_run(
    pipeline_name,
    execution_type,
    pipeline_run_id=None,
    start_timestamp=None,
    environment=ENVIRONMENT,
    is_test_run=False
):

    # Build validated audit record

    record = build_pipeline_run_record(
        pipeline_name=pipeline_name,
        execution_type=execution_type,
        pipeline_run_id=pipeline_run_id,
        start_timestamp=start_timestamp,
        environment=environment,
        is_test_run=is_test_run
    )

    run_id = record["pipeline_run_id"]


    # Check whether execution already exists

    existing_records = (
        spark.table(PIPELINE_RUNS_TABLE)
        .filter(
            F.col("pipeline_run_id") == run_id
        )
        .limit(2)
        .collect()
    )


    # Reject duplicate audit records

    if len(existing_records) > 1:

        raise RuntimeError(
            f"Duplicate pipeline run ID: {run_id}"
        )


    # Handle repeated registration safely

    if len(existing_records) == 1:

        existing_record = (
            existing_records[0].asDict()
        )

        identity_columns = [
            "pipeline_name",
            "execution_type",
            "environment",
            "is_test_run",
            "is_backfilled"
        ]

        for column in identity_columns:

            if existing_record[column] != record[column]:

                raise ValueError(
                    f"Pipeline identity mismatch: "
                    f"{column}"
                )


        # Reject reuse of completed pipeline IDs

        if existing_record["pipeline_status"] != "RUNNING":

            raise ValueError(
                f"Cannot register terminal pipeline run: "
                f"{run_id}"
            )


        # Validate explicitly supplied start timestamp

        if start_timestamp is not None:

            existing_timestamp = existing_record[
                "start_timestamp"
            ]

            if existing_timestamp.tzinfo is None:

                existing_timestamp = (
                    existing_timestamp.replace(
                        tzinfo=timezone.utc
                    )
                )

            if (
                normalize_utc_timestamp(
                    existing_timestamp
                )
                != record["start_timestamp"]
            ):

                raise ValueError(
                    "Pipeline start timestamp mismatch."
                )


        # Preserve original execution information

        return {
            "pipeline_run_id": run_id,
            "pipeline_status": "RUNNING",
            "registration_action": "ALREADY_REGISTERED",
            "status": "SUCCESS"
        }


    # Persist new pipeline execution

    merge_result = merge_audit_record(
        table_name=PIPELINE_RUNS_TABLE,
        record=record,
        merge_mode="INSERT_ONLY"
    )


    # Return registration result

    return {
        "pipeline_run_id": run_id,
        "pipeline_status": "RUNNING",
        "registration_action": merge_result["action"],
        "status": merge_result["status"]
    }

def normalize_retrieved_timestamp(value):

    if value is None:
        return None

    if not isinstance(value, datetime):
        raise TypeError(
            "Retrieved timestamp must be a datetime."
        )

    if value.tzinfo is None:

        value = value.replace(
            tzinfo=timezone.utc
        )

    return normalize_utc_timestamp(value)

def get_pipeline_run(
    pipeline_run_id,
    required=True
):

    # Validate pipeline run ID

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    if not isinstance(required, bool):
        raise TypeError(
            "required must be a boolean."
        )


    # Retrieve matching pipeline records

    matching_records = (
        spark.table(PIPELINE_RUNS_TABLE)
        .filter(
            F.col("pipeline_run_id")
            == pipeline_run_id
        )
        .limit(2)
        .collect()
    )


    # Detect duplicate pipeline run IDs

    if len(matching_records) > 1:

        raise RuntimeError(
            f"Duplicate pipeline run ID detected: "
            f"{pipeline_run_id}"
        )


    # Handle missing pipeline run

    if len(matching_records) == 0:

        if required:

            raise LookupError(
                f"Pipeline run not found: "
                f"{pipeline_run_id}"
            )

        return None


    # Convert Spark Row into Python dictionary

    record = matching_records[0].asDict()


    # Normalize retrieved timestamps

    timestamp_columns = [
        "start_timestamp",
        "end_timestamp",
        "created_at",
        "updated_at"
    ]

    for column in timestamp_columns:

        record[column] = (
            normalize_retrieved_timestamp(
                record[column]
            )
        )


    # Validate retrieved record

    return validate_pipeline_record(record)

def pipeline_run_exists(pipeline_run_id):

    record = get_pipeline_run(
        pipeline_run_id=pipeline_run_id,
        required=False
    )

    return record is not None

def get_pipeline_run_status(pipeline_run_id):

    record = get_pipeline_run(
        pipeline_run_id=pipeline_run_id,
        required=True
    )

    return record["pipeline_status"]

def is_pipeline_run_terminal(pipeline_run_id):

    current_status = get_pipeline_run_status(
        pipeline_run_id
    )

    return (
        current_status
        in TERMINAL_PIPELINE_STATUSES
    )

def calculate_pipeline_duration(
    start_timestamp,
    end_timestamp
):

    start_timestamp = normalize_utc_timestamp(
        start_timestamp
    )

    end_timestamp = normalize_utc_timestamp(
        end_timestamp
    )

    if start_timestamp is None or end_timestamp is None:
        raise ValueError(
            "Start and end timestamps are required."
        )

    duration = (
        end_timestamp - start_timestamp
    ).total_seconds()

    return validate_duration_seconds(duration)

def build_finalized_pipeline_record(
    existing_record,
    final_status,
    metrics,
    end_timestamp=None,
    error_message=None
):

    # Validate existing audit record

    existing_record = validate_pipeline_record(
        existing_record
    )


    # Protect historical audit records

    if existing_record["is_backfilled"]:
        raise ValueError(
            "Cannot finalize a backfilled pipeline run."
        )


    # Validate terminal status

    if final_status not in TERMINAL_PIPELINE_STATUSES:
        raise ValueError(
            f"Invalid final status: {final_status}"
        )


    # Validate lifecycle transition

    validate_pipeline_transition(
        existing_record["pipeline_status"],
        final_status
    )


    # Validate supplied metrics

    if not isinstance(metrics, dict):
        raise TypeError(
            "Pipeline metrics must be a dictionary."
        )

    unexpected_metrics = (
        set(metrics)
        - set(PIPELINE_METRIC_COLUMNS)
    )

    if unexpected_metrics:
        raise ValueError(
            f"Unexpected pipeline metrics: "
            f"{sorted(unexpected_metrics)}"
        )


    # Require explicit values for every metric

    missing_metrics = (
        set(PIPELINE_METRIC_COLUMNS)
        - set(metrics)
    )

    if missing_metrics:
        raise ValueError(
            f"Missing pipeline metrics: "
            f"{sorted(missing_metrics)}"
        )


    # Preserve original execution information

    finalized_record = existing_record.copy()


    # Populate execution metrics

    for metric in PIPELINE_METRIC_COLUMNS:

        finalized_record[metric] = (
            validate_non_negative_metric(
                metric,
                metrics[metric]
            )
        )


    # Successful executions require known metrics

    if final_status in {
        "SUCCESS",
        "NO_NEW_FILES"
    }:

        for metric in PIPELINE_METRIC_COLUMNS:

            if finalized_record[metric] is None:
                raise ValueError(
                    f"{final_status} requires a known "
                    f"value for {metric}."
                )


    # Generate or normalize completion timestamp

    if end_timestamp is None:

        end_timestamp = get_utc_timestamp()

    end_timestamp = normalize_utc_timestamp(
        end_timestamp
    )


    # Calculate execution duration

    duration_seconds = calculate_pipeline_duration(
        start_timestamp=existing_record[
            "start_timestamp"
        ],
        end_timestamp=end_timestamp
    )


    # Validate error information

    if final_status == "FAILED":

        error_message = validate_required_string(
            "error_message",
            error_message
        )

    elif error_message is not None:

        raise ValueError(
            "Successful pipeline outcomes cannot "
            "contain a fatal error message."
        )


    # Update final execution information

    finalized_record.update({

        "pipeline_status": final_status,

        "end_timestamp": end_timestamp,

        "duration_seconds": duration_seconds,

        "error_message": error_message,

        "updated_at": get_utc_timestamp()
    })


    # Validate complete finalized record

    return validate_pipeline_record(
        finalized_record
    )

def finalize_pipeline_run(
    pipeline_run_id,
    final_status,
    metrics,
    end_timestamp=None,
    error_message=None
):

    # Validate requested status and metrics

    if final_status not in TERMINAL_PIPELINE_STATUSES:
        raise ValueError(
            f"Invalid final status: {final_status}"
        )

    if not isinstance(metrics, dict):
        raise TypeError(
            "Pipeline metrics must be a dictionary."
        )

    if set(metrics) != set(PIPELINE_METRIC_COLUMNS):
        raise ValueError(
            "All 11 pipeline metrics must be supplied."
        )

    metrics = {
        metric: validate_non_negative_metric(
            metric,
            value
        )
        for metric, value in metrics.items()
    }

    if error_message is not None:

        error_message = validate_required_string(
            "error_message",
            error_message
        )


    # Retrieve existing pipeline audit record

    existing_record = get_pipeline_run(
        pipeline_run_id=pipeline_run_id,
        required=True
    )


    # Protect historical records

    if existing_record["is_backfilled"]:
        raise ValueError(
            "Cannot finalize a backfilled pipeline run."
        )


    # Handle repeated finalization safely

    if existing_record["pipeline_status"] in (
        TERMINAL_PIPELINE_STATUSES
    ):

        if (
            existing_record["pipeline_status"]
            != final_status
        ):

            raise ValueError(
                "Cannot change a terminal pipeline status."
            )


        # Verify repeated finalization metrics

        for metric in PIPELINE_METRIC_COLUMNS:

            if existing_record[metric] != metrics[metric]:

                raise ValueError(
                    f"Finalized metric mismatch: {metric}"
                )


        # Verify error information

        if (
            existing_record["error_message"]
            != error_message
        ):

            raise ValueError(
                "Finalized error message mismatch."
            )


        # Verify explicitly supplied end timestamp

        if end_timestamp is not None:

            if (
                existing_record["end_timestamp"]
                != normalize_utc_timestamp(end_timestamp)
            ):

                raise ValueError(
                    "Finalized end timestamp mismatch."
                )


        # Preserve previously finalized execution

        return {
            "pipeline_run_id": pipeline_run_id,
            "pipeline_status": final_status,
            "finalization_action": "ALREADY_FINALIZED",
            "duration_seconds": existing_record[
                "duration_seconds"
            ],
            "total_inserted_records": existing_record[
                "total_inserted_records"
            ],
            "status": "SUCCESS"
        }


    # Build finalized pipeline audit record

    finalized_record = build_finalized_pipeline_record(
        existing_record=existing_record,
        final_status=final_status,
        metrics=metrics,
        end_timestamp=end_timestamp,
        error_message=error_message
    )

    # Enforce metric reconciliation before persistence

    reconciliation_report = (
        enforce_pipeline_metric_reconciliation(
            finalized_record
        )
    )

    # Persist final execution state

    merge_result = merge_audit_record(
        table_name=PIPELINE_RUNS_TABLE,
        record=finalized_record,
        merge_mode="UPDATE_ONLY"
    )


    # Retrieve and verify persisted execution

    persisted_record = get_pipeline_run(
        pipeline_run_id=pipeline_run_id,
        required=True
    )

    if persisted_record != finalized_record:

        raise RuntimeError(
            "Finalized pipeline record verification failed."
        )


    # Return finalization result

    return {
        "pipeline_run_id": pipeline_run_id,
        "pipeline_status": final_status,
        "finalization_action": merge_result["action"],
        "duration_seconds": persisted_record[
            "duration_seconds"
        ],
        "total_inserted_records": persisted_record[
            "total_inserted_records"
        ],
        "status": merge_result["status"]
    }

def reconcile_pipeline_metrics(record):

    record = validate_pipeline_record(record)

    reconciliation_results = []


    # Internal helper to record reconciliation results

    def check_rule(rule_name, metric_names, condition):

        values = {
            metric: record[metric]
            for metric in metric_names
        }

        # Unknown metrics cannot be reconciled

        if any(
            value is None
            for value in values.values()
        ):

            reconciliation_results.append({
                "rule": rule_name,
                "status": "NOT_EVALUATED",
                "metrics": values,
                "message": "One or more metrics are unknown."
            })

            return


        # Evaluate reconciliation condition

        passed = condition(values)

        reconciliation_results.append({
            "rule": rule_name,
            "status": "PASS" if passed else "FAIL",
            "metrics": values,
            "message": (
                "Metrics reconciled successfully."
                if passed
                else "Metric reconciliation failed."
            )
        })


    # Rule 1: Discovery reconciliation

    check_rule(
        "discovery_reconciliation",
        [
            "discovered_files",
            "planned_files",
            "planning_skipped_files"
        ],
        lambda m: (
            m["discovered_files"]
            == m["planned_files"]
            + m["planning_skipped_files"]
        )
    )


    # Rule 2: Execution reconciliation

    check_rule(
        "execution_reconciliation",
        [
            "planned_files",
            "processed_files",
            "unprocessed_files"
        ],
        lambda m: (
            m["planned_files"]
            == m["processed_files"]
            + m["unprocessed_files"]
        )
    )


    # Rule 3: Processing reconciliation

    check_rule(
        "processing_reconciliation",
        [
            "processed_files",
            "successful_files",
            "runtime_skipped_files",
            "failed_files"
        ],
        lambda m: (
            m["processed_files"]
            == m["successful_files"]
            + m["runtime_skipped_files"]
            + m["failed_files"]
        )
    )


    # Rule 4: Uncertain writes cannot exceed failures

    check_rule(
        "uncertain_write_reconciliation",
        [
            "uncertain_write_files",
            "failed_files"
        ],
        lambda m: (
            m["uncertain_write_files"]
            <= m["failed_files"]
        )
    )


    # Rule 5: Inserted records cannot exceed source records

    check_rule(
        "record_count_reconciliation",
        [
            "total_source_records",
            "total_inserted_records"
        ],
        lambda m: (
            m["total_inserted_records"]
            <= m["total_source_records"]
        )
    )


    # Rule 6: Successful Bronze ingestion
    # must preserve all processed source records

    if record["pipeline_status"] == "SUCCESS":

        check_rule(
            "successful_record_reconciliation",
            [
                "total_source_records",
                "total_inserted_records"
            ],
            lambda m: (
                m["total_source_records"]
                == m["total_inserted_records"]
            )
        )


    # Rule 7: No-new-files executions
    # must not process source records

    if record["pipeline_status"] == "NO_NEW_FILES":

        check_rule(
            "no_new_files_record_reconciliation",
            [
                "total_source_records",
                "total_inserted_records"
            ],
            lambda m: (
                m["total_source_records"] == 0
                and m["total_inserted_records"] == 0
            )
        )


    # Rule 8: Uncertain writes must not be
    # reported as confirmed complete insertions

    uncertain_writes = record[
        "uncertain_write_files"
    ]

    if uncertain_writes is not None and uncertain_writes > 0:

        passed = (
            record["pipeline_status"] == "FAILED"
            and record["total_inserted_records"] is None
        )

        reconciliation_results.append({
            "rule": "uncertain_write_record_protection",
            "status": "PASS" if passed else "FAIL",
            "metrics": {
                "uncertain_write_files": uncertain_writes,
                "total_inserted_records": record[
                    "total_inserted_records"
                ]
            },
            "message": (
                "Uncertain writes correctly represented."
                if passed
                else "Uncertain writes require FAILED status "
                     "and unknown total inserted records."
            )
        })


    # Generate reconciliation summary

    passed_checks = sum(
        result["status"] == "PASS"
        for result in reconciliation_results
    )

    failed_checks = sum(
        result["status"] == "FAIL"
        for result in reconciliation_results
    )

    unevaluated_checks = sum(
        result["status"] == "NOT_EVALUATED"
        for result in reconciliation_results
    )


    if failed_checks > 0:

        reconciliation_status = "FAILED"

    elif unevaluated_checks > 0:

        reconciliation_status = "PARTIAL"

    else:

        reconciliation_status = "SUCCESS"


    return {
        "pipeline_run_id": record["pipeline_run_id"],
        "pipeline_status": record["pipeline_status"],
        "total_checks": len(reconciliation_results),
        "passed_checks": passed_checks,
        "failed_checks": failed_checks,
        "unevaluated_checks": unevaluated_checks,
        "reconciliation_status": reconciliation_status,
        "results": reconciliation_results
    }

def enforce_pipeline_metric_reconciliation(record):

    report = reconcile_pipeline_metrics(record)

    failed_rules = [
        result["rule"]
        for result in report["results"]
        if result["status"] == "FAIL"
    ]

    if failed_rules:

        raise ValueError(
            f"Pipeline metric reconciliation failed: "
            f"{failed_rules}"
        )


    # Live successful executions require
    # complete reconciliation

    if (
        record["pipeline_status"] in {
            "SUCCESS",
            "NO_NEW_FILES"
        }
        and not record["is_backfilled"]
        and report["unevaluated_checks"] > 0
    ):

        raise ValueError(
            "Live successful execution requires "
            "complete metric reconciliation."
        )

    return report

def print_pipeline_reconciliation_report(report):

    print("=" * 75)
    print("PIPELINE METRIC RECONCILIATION REPORT")
    print("=" * 75)

    print(
        f"Pipeline Run ID: "
        f"{report['pipeline_run_id']}"
    )

    print(
        f"Pipeline Status: "
        f"{report['pipeline_status']}"
    )

    print("-" * 75)

    for result in report["results"]:

        print(
            f"[{result['status']}] "
            f"{result['rule']}"
        )

    print("-" * 75)

    print(f"Total Checks: {report['total_checks']}")
    print(f"Passed Checks: {report['passed_checks']}")
    print(f"Failed Checks: {report['failed_checks']}")

    print(
        f"Unevaluated Checks: "
        f"{report['unevaluated_checks']}"
    )

    print(
        f"Reconciliation Status: "
        f"{report['reconciliation_status']}"
    )

import re

from pathlib import PurePosixPath

VALID_FILE_STATUSES = {
    "PENDING",
    "RUNNING",
    "SUCCESS",
    "FAILED",
    "SKIPPED"
}

TERMINAL_FILE_STATUSES = {
    "SUCCESS",
    "FAILED",
    "SKIPPED"
}

VALID_FILE_TRANSITIONS = {
    "PENDING": {"RUNNING", "SKIPPED"},
    "RUNNING": {"SUCCESS", "FAILED", "SKIPPED"},
    "SUCCESS": set(),
    "FAILED": set(),
    "SKIPPED": set()
}

VALID_SKIP_STAGES = {
    "PLANNING",
    "RUNTIME"
}

FILE_SOURCE_CONFIG = {
    "customers": "csv",
    "products": "csv",
    "orders": "json",
    "order_items": "parquet",
    "payments": "json"
}

VALID_SOURCE_ENTITIES = set(
    FILE_SOURCE_CONFIG
)

VALID_FILE_FORMATS = set(
    FILE_SOURCE_CONFIG.values()
)

INGESTION_RECORD_COLUMNS = [
    column[0]
    for column in EXPECTED_INGESTION_SCHEMA
]

INGESTION_REQUIRED_COLUMNS = [
    column[0]
    for column in EXPECTED_INGESTION_SCHEMA
    if not column[2]
]

INGESTION_METRIC_COLUMNS = [
    "file_size_bytes",
    "source_records",
    "inserted_records",
    "delta_version"
]

def normalize_audit_source_path(source_file_path):

    source_file_path = validate_required_string(
        "source_file_path",
        source_file_path
    )

    if source_file_path.startswith("dbfs:/Volumes/"):

        source_file_path = source_file_path[
            len("dbfs:"):
        ]

    if "\\" in source_file_path:

        raise ValueError(
            "Source path must use forward slashes."
        )

    if any(
        part in {".", ".."}
        for part in source_file_path.split("/")
    ):

        raise ValueError(
            "Relative path components are not allowed."
        )

    normalized_path = str(
        PurePosixPath(source_file_path)
    )

    normalized_base = BASE_PATH.rstrip("/")

    if not normalized_path.startswith(
        normalized_base + "/"
    ):

        raise ValueError(
            "Source file must belong to the "
            "CommerceLake landing volume."
        )

    return normalized_path

def validate_source_entity(entity):

    entity = validate_required_string(
        "entity",
        entity
    )

    if entity not in VALID_SOURCE_ENTITIES:

        raise ValueError(
            f"Unsupported source entity: {entity}"
        )

    return entity

def validate_ingestion_batch_id(batch_id):

    batch_id = validate_required_string(
        "batch_id",
        batch_id
    )

    if not re.fullmatch(
        r"batch_[0-9]{3,}",
        batch_id
    ):

        raise ValueError(
            f"Invalid batch identifier: {batch_id}"
        )

    return batch_id

def validate_ingestion_file_format(
    entity,
    file_format
):

    entity = validate_source_entity(entity)

    file_format = validate_required_string(
        "file_format",
        file_format
    ).lower()

    expected_format = FILE_SOURCE_CONFIG[entity]

    if file_format != expected_format:

        raise ValueError(
            f"Expected {expected_format} for {entity}, "
            f"received {file_format}."
        )

    return file_format

def validate_attempt_number(attempt_number):

    if (
        isinstance(attempt_number, bool)
        or not isinstance(attempt_number, int)
    ):

        raise TypeError(
            "Attempt number must be an integer."
        )

    if not 1 <= attempt_number <= 2147483647:

        raise ValueError(
            "Attempt number must be a positive "
            "32-bit integer."
        )

    return attempt_number

def validate_execution_sequence(execution_sequence):

    if execution_sequence is None:

        return None

    if (
        isinstance(execution_sequence, bool)
        or not isinstance(execution_sequence, int)
    ):

        raise TypeError(
            "Execution sequence must be an integer."
        )

    if not 1 <= execution_sequence <= 2147483647:

        raise ValueError(
            "Execution sequence must be a positive "
            "32-bit integer."
        )

    return execution_sequence

def generate_ingestion_log_id(
    pipeline_run_id,
    source_file_path,
    attempt_number=1
):

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    source_file_path = normalize_audit_source_path(
        source_file_path
    )

    attempt_number = validate_attempt_number(
        attempt_number
    )

    identity_payload = json.dumps(
        [
            pipeline_run_id,
            source_file_path,
            attempt_number
        ],
        separators=(",", ":"),
        ensure_ascii=False
    )

    return hashlib.sha256(
        identity_payload.encode("utf-8")
    ).hexdigest()

def validate_file_transition(
    current_status,
    new_status
):

    if current_status not in VALID_FILE_STATUSES:

        raise ValueError(
            f"Invalid current status: {current_status}"
        )

    if new_status not in VALID_FILE_STATUSES:

        raise ValueError(
            f"Invalid requested status: {new_status}"
        )

    if new_status not in VALID_FILE_TRANSITIONS[
        current_status
    ]:

        raise ValueError(
            f"Invalid file status transition: "
            f"{current_status} -> {new_status}"
        )

    return True

def resolve_ingestion_target_table(entity):

    entity = validate_source_entity(entity)

    return (
        f"{CATALOG}.{BRONZE_SCHEMA}.raw_{entity}"
    )

def validate_source_path_consistency(
    source_file_path,
    entity,
    batch_id,
    file_format
):

    normalized_path = normalize_audit_source_path(
        source_file_path
    )

    expected_directory = (
        f"{BASE_PATH.rstrip('/')}/"
        f"{entity}/{batch_id}/"
    )

    if not normalized_path.startswith(
        expected_directory
    ):

        raise ValueError(
            "Source path does not match entity "
            "and batch identifier."
        )

    relative_filename = normalized_path[
        len(expected_directory):
    ]

    if not relative_filename or "/" in relative_filename:

        raise ValueError(
            "Expected a file directly inside "
            "the batch directory."
        )

    expected_extension = f".{file_format}"

    if not relative_filename.lower().endswith(
        expected_extension
    ):

        raise ValueError(
            f"Expected file extension: "
            f"{expected_extension}"
        )

    return normalized_path

def validate_ingestion_log_id(
    ingestion_log_id,
    pipeline_run_id,
    source_file_path,
    attempt_number
):

    ingestion_log_id = validate_required_string(
        "ingestion_log_id",
        ingestion_log_id
    )

    if not re.fullmatch(
        r"[a-f0-9]{64}",
        ingestion_log_id
    ):

        raise ValueError(
            "Ingestion log ID must be a "
            "64-character SHA-256 hash."
        )

    expected_id = generate_ingestion_log_id(
        pipeline_run_id=pipeline_run_id,
        source_file_path=source_file_path,
        attempt_number=attempt_number
    )

    if ingestion_log_id != expected_id:

        raise ValueError(
            "Ingestion log ID does not match "
            "the deterministic record identity."
        )

    return ingestion_log_id

def validate_ingestion_timestamps(record):

    for field_name in [
        "start_timestamp",
        "end_timestamp",
        "created_at",
        "updated_at"
    ]:

        record[field_name] = normalize_utc_timestamp(
            record[field_name]
        )

    start_timestamp = record["start_timestamp"]
    end_timestamp = record["end_timestamp"]

    if (
        start_timestamp is not None
        and end_timestamp is not None
        and end_timestamp < start_timestamp
    ):

        raise ValueError(
            "File execution end timestamp "
            "cannot precede start timestamp."
        )

    if record["updated_at"] < record["created_at"]:

        raise ValueError(
            "Updated timestamp cannot precede "
            "created timestamp."
        )

    record["duration_seconds"] = (
        validate_duration_seconds(
            record["duration_seconds"]
        )
    )

    if (
        not record["is_backfilled"]
        and start_timestamp is not None
        and end_timestamp is not None
        and record["duration_seconds"] is not None
    ):

        expected_duration = (
            end_timestamp - start_timestamp
        ).total_seconds()

        if abs(
            record["duration_seconds"]
            - expected_duration
        ) > 0.000001:

            raise ValueError(
                "File duration does not match "
                "execution timestamps."
            )

    return record

def validate_ingestion_metrics(record):

    for metric_name in INGESTION_METRIC_COLUMNS:

        record[metric_name] = (
            validate_non_negative_metric(
                metric_name,
                record[metric_name]
            )
        )

    source_records = record["source_records"]

    inserted_records = record["inserted_records"]

    if (
        source_records is not None
        and inserted_records is not None
        and inserted_records > source_records
    ):

        raise ValueError(
            "Inserted records cannot exceed "
            "source records."
        )

    return record

def validate_ingestion_status(record):

    file_status = validate_required_string(
        "file_status",
        record["file_status"]
    )

    if file_status not in VALID_FILE_STATUSES:

        raise ValueError(
            f"Invalid file status: {file_status}"
        )

    record["file_status"] = file_status

    skip_stage = record["skip_stage"]

    if file_status == "SKIPPED":

        skip_stage = validate_required_string(
            "skip_stage",
            skip_stage
        )

        if skip_stage not in VALID_SKIP_STAGES:

            raise ValueError(
                f"Invalid skip stage: {skip_stage}"
            )

    elif skip_stage is not None:

        raise ValueError(
            "Skip stage is only valid for "
            "SKIPPED records."
        )

    record["skip_stage"] = skip_stage

    return record

def validate_ingestion_outcome(record):

    status = record["file_status"]

    start_timestamp = record["start_timestamp"]

    end_timestamp = record["end_timestamp"]

    duration = record["duration_seconds"]

    source_records = record["source_records"]

    inserted_records = record["inserted_records"]

    delta_version = record["delta_version"]

    write_uncertain = record["write_uncertain"]

    is_backfilled = record["is_backfilled"]

    execution_sequence = record["execution_sequence"]

    message = record["message"]


    # ----------------------------------------------
    # Common uncertain write validation
    # ----------------------------------------------

    if write_uncertain:

        if status != "FAILED":

            raise ValueError(
                "Uncertain writes require FAILED status."
            )

        if inserted_records is not None:

            raise ValueError(
                "Uncertain inserted records must be NULL."
            )

        if delta_version is not None:

            raise ValueError(
                "Unverified Delta version must be NULL."
            )


    # ----------------------------------------------
    # PENDING and RUNNING
    # ----------------------------------------------

    if status in {"PENDING", "RUNNING"}:

        if is_backfilled:

            raise ValueError(
                "Backfilled records must be terminal."
            )

        if execution_sequence is None:

            raise ValueError(
                "Planned files require execution sequence."
            )

        if any(
            value is not None
            for value in [
                end_timestamp,
                duration,
                source_records,
                inserted_records,
                delta_version
            ]
        ):

            raise ValueError(
                "Nonterminal records cannot contain "
                "final execution results."
            )

        if status == "PENDING":

            if start_timestamp is not None:

                raise ValueError(
                    "PENDING records cannot have "
                    "a start timestamp."
                )

        elif start_timestamp is None:

            raise ValueError(
                "RUNNING records require "
                "a start timestamp."
            )


    # ----------------------------------------------
    # SUCCESS
    # ----------------------------------------------

    elif status == "SUCCESS":

        if (
            source_records is None
            or source_records <= 0
        ):

            raise ValueError(
                "SUCCESS requires positive source records."
            )

        if inserted_records != source_records:

            raise ValueError(
                "SUCCESS requires source and inserted "
                "record counts to match."
            )

        if delta_version is None:

            raise ValueError(
                "SUCCESS requires a verified Delta version."
            )


    # ----------------------------------------------
    # FAILED
    # ----------------------------------------------

    elif status == "FAILED":

        validate_required_string(
            "message",
            message
        )


    # ----------------------------------------------
    # SKIPPED
    # ----------------------------------------------

    elif status == "SKIPPED":

        if inserted_records != 0:

            raise ValueError(
                "SKIPPED files must have zero "
                "inserted records."
            )

        if delta_version is not None:

            raise ValueError(
                "SKIPPED files cannot produce "
                "a new Delta write version."
            )

        validate_required_string(
            "message",
            message
        )

        if record["skip_stage"] == "PLANNING":

            if any(
                value is not None
                for value in [
                    execution_sequence,
                    start_timestamp,
                    end_timestamp,
                    duration,
                    source_records
                ]
            ):

                raise ValueError(
                    "Planning skips cannot contain "
                    "file execution metadata."
                )


    # ----------------------------------------------
    # Live terminal execution requirements
    # ----------------------------------------------

    planning_skip = (
        status == "SKIPPED"
        and record["skip_stage"] == "PLANNING"
    )

    if (
        status in TERMINAL_FILE_STATUSES
        and not is_backfilled
        and not planning_skip
    ):

        if execution_sequence is None:

            raise ValueError(
                "Executed files require "
                "an execution sequence."
            )

        if (
            start_timestamp is None
            or end_timestamp is None
            or duration is None
        ):

            raise ValueError(
                "Live terminal execution requires "
                "start, end and duration values."
            )

    return record

def validate_ingestion_record(record):

    if not isinstance(record, dict):

        raise TypeError(
            "Ingestion record must be a dictionary."
        )

    record = record.copy()

    expected_columns = set(
        INGESTION_RECORD_COLUMNS
    )

    actual_columns = set(record)

    missing_columns = (
        expected_columns - actual_columns
    )

    unexpected_columns = (
        actual_columns - expected_columns
    )

    if missing_columns or unexpected_columns:

        raise ValueError(
            f"Missing columns: {sorted(missing_columns)}; "
            f"Unexpected columns: {sorted(unexpected_columns)}"
        )


    # Required fields

    for field_name in INGESTION_REQUIRED_COLUMNS:

        if record[field_name] is None:

            raise ValueError(
                f"Required field cannot be NULL: "
                f"{field_name}"
            )


    # Boolean fields

    for field_name in [
        "is_backfilled",
        "write_uncertain"
    ]:

        if not isinstance(
            record[field_name],
            bool
        ):

            raise TypeError(
                f"{field_name} must be a boolean."
            )


    # Pipeline identity

    record["pipeline_run_id"] = (
        validate_pipeline_run_id(
            record["pipeline_run_id"]
        )
    )


    # Source metadata

    record["entity"] = validate_source_entity(
        record["entity"]
    )

    record["batch_id"] = validate_ingestion_batch_id(
        record["batch_id"]
    )

    record["file_format"] = (
        validate_ingestion_file_format(
            record["entity"],
            record["file_format"]
        )
    )

    record["source_file_path"] = (
        validate_source_path_consistency(
            source_file_path=record["source_file_path"],
            entity=record["entity"],
            batch_id=record["batch_id"],
            file_format=record["file_format"]
        )
    )


    # Attempt and execution sequence

    record["attempt_number"] = (
        validate_attempt_number(
            record["attempt_number"]
        )
    )

    record["execution_sequence"] = (
        validate_execution_sequence(
            record["execution_sequence"]
        )
    )


    # Deterministic audit identity

    record["ingestion_log_id"] = (
        validate_ingestion_log_id(
            ingestion_log_id=record["ingestion_log_id"],
            pipeline_run_id=record["pipeline_run_id"],
            source_file_path=record["source_file_path"],
            attempt_number=record["attempt_number"]
        )
    )


    # Target table consistency

    record["target_table"] = validate_required_string(
        "target_table",
        record["target_table"]
    )

    expected_target = resolve_ingestion_target_table(
        record["entity"]
    )

    if record["target_table"] != expected_target:

        raise ValueError(
            f"Expected target table: {expected_target}"
        )


    # Optional message

    if record["message"] is not None:

        record["message"] = validate_required_string(
            "message",
            record["message"]
        )


    # Remaining validation layers

    record = validate_ingestion_timestamps(record)

    record = validate_ingestion_metrics(record)

    record = validate_ingestion_status(record)

    record = validate_ingestion_outcome(record)

    return record

INGESTION_VALIDATION_FUNCTIONS = [
    "validate_source_path_consistency",
    "validate_ingestion_log_id",
    "validate_ingestion_timestamps",
    "validate_ingestion_metrics",
    "validate_ingestion_status",
    "validate_ingestion_outcome",
    "validate_ingestion_record"
]

def get_ingestion_record(
    ingestion_log_id,
    required=True
):

    ingestion_log_id = validate_required_string(
        "ingestion_log_id",
        ingestion_log_id
    )

    if not re.fullmatch(
        r"[a-f0-9]{64}",
        ingestion_log_id
    ):

        raise ValueError(
            "Invalid ingestion log ID."
        )

    if not isinstance(required, bool):

        raise TypeError(
            "required must be a boolean."
        )

    matching_records = spark.table(
        INGESTION_LOG_TABLE
    ).filter(
        F.col("ingestion_log_id") == ingestion_log_id
    ).limit(2).collect()

    if len(matching_records) > 1:

        raise RuntimeError(
            "Duplicate ingestion audit records detected."
        )

    if not matching_records:

        if required:

            raise LookupError(
                f"Ingestion record not found: "
                f"{ingestion_log_id}"
            )

        return None

    record = matching_records[0].asDict()

    for field_name in [
        "start_timestamp",
        "end_timestamp",
        "created_at",
        "updated_at"
    ]:

        record[field_name] = (
            normalize_retrieved_timestamp(
                record[field_name]
            )
        )

    return validate_ingestion_record(record)

def ingestion_record_exists(ingestion_log_id):

    return get_ingestion_record(
        ingestion_log_id,
        required=False
    ) is not None

def get_ingestion_status(ingestion_log_id):

    record = get_ingestion_record(
        ingestion_log_id
    )

    return record["file_status"]

def is_ingestion_terminal(ingestion_log_id):

    return get_ingestion_status(
        ingestion_log_id
    ) in TERMINAL_FILE_STATUSES

def validate_ingestion_parent(
    pipeline_run_id,
    require_running=True
):

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    if not isinstance(require_running, bool):

        raise TypeError(
            "require_running must be a boolean."
        )

    parent_record = get_pipeline_run(
        pipeline_run_id
    )

    if require_running:

        if parent_record["is_backfilled"]:

            raise ValueError(
                "Live ingestion cannot be registered "
                "under a backfilled pipeline."
            )

        if parent_record["pipeline_status"] != "RUNNING":

            raise ValueError(
                "Parent pipeline must be RUNNING."
            )

    return parent_record

def build_pending_ingestion_record(
    pipeline_run_id,
    entity,
    batch_id,
    source_file_path,
    file_format,
    execution_sequence,
    file_size_bytes=None,
    attempt_number=1
):

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    entity = validate_source_entity(entity)

    batch_id = validate_ingestion_batch_id(
        batch_id
    )

    file_format = validate_ingestion_file_format(
        entity,
        file_format
    )

    source_file_path = (
        validate_source_path_consistency(
            source_file_path=source_file_path,
            entity=entity,
            batch_id=batch_id,
            file_format=file_format
        )
    )

    attempt_number = validate_attempt_number(
        attempt_number
    )

    execution_sequence = (
        validate_execution_sequence(
            execution_sequence
        )
    )

    file_size_bytes = validate_non_negative_metric(
        "file_size_bytes",
        file_size_bytes
    )

    ingestion_log_id = generate_ingestion_log_id(
        pipeline_run_id=pipeline_run_id,
        source_file_path=source_file_path,
        attempt_number=attempt_number
    )

    audit_timestamp = get_utc_timestamp()

    record = {
        column_name: None
        for column_name in INGESTION_RECORD_COLUMNS
    }

    record.update({

        "ingestion_log_id": ingestion_log_id,

        "pipeline_run_id": pipeline_run_id,

        "entity": entity,

        "batch_id": batch_id,

        "is_backfilled": False,

        "source_file_path": source_file_path,

        "file_format": file_format,

        "file_size_bytes": file_size_bytes,

        "target_table": resolve_ingestion_target_table(
            entity
        ),

        "execution_sequence": execution_sequence,

        "attempt_number": attempt_number,

        "write_uncertain": False,

        "file_status": "PENDING",

        "created_at": audit_timestamp,

        "updated_at": audit_timestamp

    })

    return validate_ingestion_record(record)

def register_ingestion_file(
    pipeline_run_id,
    entity,
    batch_id,
    source_file_path,
    file_format,
    execution_sequence,
    file_size_bytes=None,
    attempt_number=1
):

    # Validate parent pipeline before persistence.

    validate_ingestion_parent(
        pipeline_run_id,
        require_running=True
    )

    # Construct validated candidate record.

    candidate_record = (
        build_pending_ingestion_record(
            pipeline_run_id=pipeline_run_id,
            entity=entity,
            batch_id=batch_id,
            source_file_path=source_file_path,
            file_format=file_format,
            execution_sequence=execution_sequence,
            file_size_bytes=file_size_bytes,
            attempt_number=attempt_number
        )
    )

    ingestion_log_id = candidate_record[
        "ingestion_log_id"
    ]

    # Check whether the same file attempt
    # has already been registered.

    existing_record = get_ingestion_record(
        ingestion_log_id,
        required=False
    )

    if existing_record is not None:

        identity_fields = [
            "ingestion_log_id",
            "pipeline_run_id",
            "entity",
            "batch_id",
            "is_backfilled",
            "source_file_path",
            "file_format",
            "file_size_bytes",
            "target_table",
            "execution_sequence",
            "attempt_number"
        ]

        conflicting_fields = [

            field_name

            for field_name in identity_fields

            if existing_record[field_name]
            != candidate_record[field_name]

        ]

        if conflicting_fields:

            raise ValueError(
                "Conflicting ingestion registration: "
                f"{conflicting_fields}"
            )

        if existing_record["file_status"] != "PENDING":

            raise ValueError(
                "Cannot register an ingestion attempt "
                "that has already started or completed."
            )

        return {
            "ingestion_log_id": ingestion_log_id,
            "pipeline_run_id": pipeline_run_id,
            "file_status": "PENDING",
            "registration_action": "ALREADY_REGISTERED",
            "status": "SUCCESS"
        }

    # Insert new audit record.

    merge_result = merge_audit_record(
        table_name=INGESTION_LOG_TABLE,
        record=candidate_record,
        merge_mode="INSERT_ONLY"
    )

    if merge_result["action"] != "INSERTED":

        raise RuntimeError(
            "Unexpected ingestion registration action: "
            f"{merge_result['action']}"
        )

    # Verify persisted record.

    persisted_record = get_ingestion_record(
        ingestion_log_id
    )

    if persisted_record != candidate_record:

        raise RuntimeError(
            "Persisted ingestion record does not "
            "match the registered record."
        )

    return {
        "ingestion_log_id": ingestion_log_id,
        "pipeline_run_id": pipeline_run_id,
        "file_status": persisted_record["file_status"],
        "registration_action": "INSERTED",
        "status": "SUCCESS"
    }

FILE_REGISTRATION_FUNCTIONS = [
    "get_ingestion_record",
    "ingestion_record_exists",
    "get_ingestion_status",
    "is_ingestion_terminal",
    "validate_ingestion_parent",
    "build_pending_ingestion_record",
    "register_ingestion_file"
]

def build_running_ingestion_record(
    existing_record,
    start_timestamp=None
):

    existing_record = validate_ingestion_record(
        existing_record
    )

    if existing_record["is_backfilled"]:

        raise ValueError(
            "Backfilled ingestion records "
            "cannot be restarted."
        )

    validate_file_transition(
        existing_record["file_status"],
        "RUNNING"
    )

    if start_timestamp is None:

        start_timestamp = get_utc_timestamp()

    else:

        start_timestamp = normalize_utc_timestamp(
            start_timestamp
        )

    if start_timestamp < existing_record["created_at"]:

        raise ValueError(
            "Execution start cannot precede "
            "file registration."
        )

    audit_timestamp = get_utc_timestamp()

    if start_timestamp > audit_timestamp:

        raise ValueError(
            "Execution start cannot be in the future."
        )

    running_record = existing_record.copy()

    running_record.update({

        "file_status": "RUNNING",

        "start_timestamp": start_timestamp,

        "updated_at": audit_timestamp

    })

    return validate_ingestion_record(
        running_record
    )

def start_ingestion_file(
    ingestion_log_id,
    start_timestamp=None
):

    # Retrieve existing audit record.

    existing_record = get_ingestion_record(
        ingestion_log_id
    )

    pipeline_run_id = existing_record[
        "pipeline_run_id"
    ]

    # Validate parent pipeline.

    parent_record = validate_ingestion_parent(
        pipeline_run_id,
        require_running=True
    )

    if existing_record["is_backfilled"]:

        raise ValueError(
            "Backfilled ingestion records "
            "cannot be started."
        )

    if start_timestamp is not None:

        start_timestamp = normalize_utc_timestamp(
            start_timestamp
        )


    # ----------------------------------------------
    # Handle repeated start requests
    # ----------------------------------------------

    if existing_record["file_status"] == "RUNNING":

        if (
            start_timestamp is not None
            and start_timestamp
            != existing_record["start_timestamp"]
        ):

            raise ValueError(
                "Conflicting execution start timestamp."
            )

        return {

            "ingestion_log_id": ingestion_log_id,

            "pipeline_run_id": pipeline_run_id,

            "file_status": "RUNNING",

            "start_timestamp": existing_record[
                "start_timestamp"
            ],

            "start_action": "ALREADY_RUNNING",

            "status": "SUCCESS"

        }


    # ----------------------------------------------
    # Reject terminal file records
    # ----------------------------------------------

    if (
        existing_record["file_status"]
        in TERMINAL_FILE_STATUSES
    ):

        raise ValueError(
            "Cannot restart a terminal ingestion record."
        )


    # ----------------------------------------------
    # Construct validated RUNNING record
    # ----------------------------------------------

    running_record = build_running_ingestion_record(
        existing_record=existing_record,
        start_timestamp=start_timestamp
    )

    if (
        running_record["start_timestamp"]
        < parent_record["start_timestamp"]
    ):

        raise ValueError(
            "File execution cannot precede "
            "parent pipeline execution."
        )


    # ----------------------------------------------
    # Update existing audit record
    # ----------------------------------------------

    merge_result = merge_audit_record(
        table_name=INGESTION_LOG_TABLE,
        record=running_record,
        merge_mode="UPDATE_ONLY"
    )

    if merge_result["action"] != "UPDATED":

        raise RuntimeError(
            "Unexpected ingestion start MERGE action: "
            f"{merge_result['action']}"
        )


    # ----------------------------------------------
    # Verify persisted RUNNING record
    # ----------------------------------------------

    persisted_record = get_ingestion_record(
        ingestion_log_id
    )

    if persisted_record != running_record:

        raise RuntimeError(
            "Persisted RUNNING record does not "
            "match expected record."
        )

    return {

        "ingestion_log_id": ingestion_log_id,

        "pipeline_run_id": pipeline_run_id,

        "file_status": persisted_record[
            "file_status"
        ],

        "start_timestamp": persisted_record[
            "start_timestamp"
        ],

        "start_action": "UPDATED",

        "status": "SUCCESS"

    }

FILE_START_FUNCTIONS = [
    "build_running_ingestion_record",
    "start_ingestion_file"
]

def validate_file_finalization_parameters(
    final_status,
    source_records,
    inserted_records,
    delta_version,
    write_uncertain,
    message
):

    if final_status not in {"SUCCESS", "FAILED"}:

        raise ValueError(
            "Final status must be SUCCESS or FAILED."
        )

    source_records = validate_non_negative_metric(
        "source_records",
        source_records
    )

    inserted_records = validate_non_negative_metric(
        "inserted_records",
        inserted_records
    )

    delta_version = validate_non_negative_metric(
        "delta_version",
        delta_version
    )

    if not isinstance(write_uncertain, bool):

        raise TypeError(
            "write_uncertain must be a boolean."
        )

    if message is not None:

        message = validate_required_string(
            "message",
            message
        )


    # ----------------------------------------------
    # SUCCESS outcome
    # ----------------------------------------------

    if final_status == "SUCCESS":

        if write_uncertain:

            raise ValueError(
                "Successful writes cannot be uncertain."
            )

        if source_records is None or source_records <= 0:

            raise ValueError(
                "SUCCESS requires positive source records."
            )

        if inserted_records != source_records:

            raise ValueError(
                "Successful ingestion requires matching "
                "source and inserted record counts."
            )

        if delta_version is None:

            raise ValueError(
                "SUCCESS requires a verified Delta version."
            )


    # ----------------------------------------------
    # FAILED outcome
    # ----------------------------------------------

    else:

        message = validate_required_string(
            "message",
            message
        )

        if write_uncertain:

            if inserted_records is not None:

                raise ValueError(
                    "Uncertain inserted records must be NULL."
                )

            if delta_version is not None:

                raise ValueError(
                    "Uncertain Delta version must be NULL."
                )

        else:

            if inserted_records != 0:

                raise ValueError(
                    "Confirmed no-write failure requires "
                    "zero inserted records."
                )

            if delta_version is not None:

                raise ValueError(
                    "Confirmed no-write failure cannot "
                    "have a Delta write version."
                )

    return {

        "file_status": final_status,

        "source_records": source_records,

        "inserted_records": inserted_records,

        "delta_version": delta_version,

        "write_uncertain": write_uncertain,

        "message": message

    }

def build_finalized_ingestion_record(
    existing_record,
    final_status,
    source_records,
    inserted_records,
    delta_version=None,
    write_uncertain=False,
    message=None,
    end_timestamp=None
):

    existing_record = validate_ingestion_record(
        existing_record
    )

    if existing_record["is_backfilled"]:

        raise ValueError(
            "Backfilled ingestion records "
            "cannot be finalized again."
        )

    if existing_record["file_status"] != "RUNNING":

        raise ValueError(
            "Only RUNNING files can be finalized."
        )

    outcome = validate_file_finalization_parameters(
        final_status=final_status,
        source_records=source_records,
        inserted_records=inserted_records,
        delta_version=delta_version,
        write_uncertain=write_uncertain,
        message=message
    )

    validate_file_transition(
        existing_record["file_status"],
        final_status
    )

    if end_timestamp is None:

        end_timestamp = get_utc_timestamp()

    else:

        end_timestamp = normalize_utc_timestamp(
            end_timestamp
        )

    start_timestamp = existing_record[
        "start_timestamp"
    ]

    audit_timestamp = get_utc_timestamp()

    if end_timestamp < start_timestamp:

        raise ValueError(
            "Execution end cannot precede "
            "execution start."
        )

    if end_timestamp > audit_timestamp:

        raise ValueError(
            "Execution end cannot be in the future."
        )

    duration_seconds = calculate_pipeline_duration(
        start_timestamp,
        end_timestamp
    )

    finalized_record = existing_record.copy()

    finalized_record.update(outcome)

    finalized_record.update({

        "end_timestamp": end_timestamp,

        "duration_seconds": duration_seconds,

        "skip_stage": None,

        "updated_at": audit_timestamp

    })

    return validate_ingestion_record(
        finalized_record
    )

def finalize_ingestion_file(
    ingestion_log_id,
    final_status,
    source_records,
    inserted_records,
    delta_version=None,
    write_uncertain=False,
    message=None,
    end_timestamp=None
):

    # Validate requested outcome.

    requested_outcome = (
        validate_file_finalization_parameters(
            final_status=final_status,
            source_records=source_records,
            inserted_records=inserted_records,
            delta_version=delta_version,
            write_uncertain=write_uncertain,
            message=message
        )
    )

    # Retrieve persisted record.

    existing_record = get_ingestion_record(
        ingestion_log_id
    )

    pipeline_run_id = existing_record[
        "pipeline_run_id"
    ]

    if existing_record["is_backfilled"]:

        raise ValueError(
            "Backfilled records cannot be finalized."
        )

    if end_timestamp is not None:

        end_timestamp = normalize_utc_timestamp(
            end_timestamp
        )


    # ----------------------------------------------
    # Handle repeated terminal finalization
    # ----------------------------------------------

    if (
        existing_record["file_status"]
        in TERMINAL_FILE_STATUSES
    ):

        conflicting_fields = [

            field_name

            for field_name, requested_value
            in requested_outcome.items()

            if existing_record[field_name]
            != requested_value

        ]

        if (
            end_timestamp is not None
            and end_timestamp
            != existing_record["end_timestamp"]
        ):

            conflicting_fields.append(
                "end_timestamp"
            )

        if conflicting_fields:

            raise ValueError(
                "Conflicting terminal finalization: "
                f"{conflicting_fields}"
            )

        return {

            "ingestion_log_id": ingestion_log_id,

            "pipeline_run_id": pipeline_run_id,

            "file_status": existing_record[
                "file_status"
            ],

            "finalization_action": "ALREADY_FINALIZED",

            "duration_seconds": existing_record[
                "duration_seconds"
            ],

            "inserted_records": existing_record[
                "inserted_records"
            ],

            "delta_version": existing_record[
                "delta_version"
            ],

            "write_uncertain": existing_record[
                "write_uncertain"
            ],

            "status": "SUCCESS"

        }


    # ----------------------------------------------
    # Validate parent pipeline for new updates
    # ----------------------------------------------

    validate_ingestion_parent(
        pipeline_run_id,
        require_running=True
    )


    # ----------------------------------------------
    # Construct validated terminal record
    # ----------------------------------------------

    finalized_record = (
        build_finalized_ingestion_record(
            existing_record=existing_record,
            final_status=final_status,
            source_records=source_records,
            inserted_records=inserted_records,
            delta_version=delta_version,
            write_uncertain=write_uncertain,
            message=message,
            end_timestamp=end_timestamp
        )
    )


    # ----------------------------------------------
    # Update existing Delta audit record
    # ----------------------------------------------

    merge_result = merge_audit_record(
        table_name=INGESTION_LOG_TABLE,
        record=finalized_record,
        merge_mode="UPDATE_ONLY"
    )

    if merge_result["action"] != "UPDATED":

        raise RuntimeError(
            "Unexpected ingestion finalization action: "
            f"{merge_result['action']}"
        )


    # ----------------------------------------------
    # Verify persisted terminal record
    # ----------------------------------------------

    persisted_record = get_ingestion_record(
        ingestion_log_id
    )

    if persisted_record != finalized_record:

        raise RuntimeError(
            "Persisted finalized ingestion record "
            "does not match expected record."
        )

    return {

        "ingestion_log_id": ingestion_log_id,

        "pipeline_run_id": pipeline_run_id,

        "file_status": persisted_record[
            "file_status"
        ],

        "finalization_action": "UPDATED",

        "duration_seconds": persisted_record[
            "duration_seconds"
        ],

        "inserted_records": persisted_record[
            "inserted_records"
        ],

        "delta_version": persisted_record[
            "delta_version"
        ],

        "write_uncertain": persisted_record[
            "write_uncertain"
        ],

        "status": "SUCCESS"

    }

def finalize_successful_ingestion(
    ingestion_log_id,
    source_records,
    inserted_records,
    delta_version,
    message=None,
    end_timestamp=None
):

    return finalize_ingestion_file(
        ingestion_log_id=ingestion_log_id,
        final_status="SUCCESS",
        source_records=source_records,
        inserted_records=inserted_records,
        delta_version=delta_version,
        write_uncertain=False,
        message=message,
        end_timestamp=end_timestamp
    )

def finalize_failed_ingestion(
    ingestion_log_id,
    message,
    source_records=None,
    write_uncertain=False,
    end_timestamp=None
):

    inserted_records = (
        None if write_uncertain else 0
    )

    return finalize_ingestion_file(
        ingestion_log_id=ingestion_log_id,
        final_status="FAILED",
        source_records=source_records,
        inserted_records=inserted_records,
        delta_version=None,
        write_uncertain=write_uncertain,
        message=message,
        end_timestamp=end_timestamp
    )

FILE_FINALIZATION_FUNCTIONS = [

    "validate_file_finalization_parameters",

    "build_finalized_ingestion_record",

    "finalize_ingestion_file",

    "finalize_successful_ingestion",

    "finalize_failed_ingestion"

]

def build_planning_skip_record(
    pipeline_run_id,
    entity,
    batch_id,
    source_file_path,
    file_format,
    file_size_bytes=None,
    message="Source file already ingested.",
    attempt_number=1
):

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    entity = validate_source_entity(entity)

    batch_id = validate_ingestion_batch_id(
        batch_id
    )

    file_format = validate_ingestion_file_format(
        entity,
        file_format
    )

    source_file_path = validate_source_path_consistency(
        source_file_path=source_file_path,
        entity=entity,
        batch_id=batch_id,
        file_format=file_format
    )

    attempt_number = validate_attempt_number(
        attempt_number
    )

    file_size_bytes = validate_non_negative_metric(
        "file_size_bytes",
        file_size_bytes
    )

    message = validate_required_string(
        "message",
        message
    )

    ingestion_log_id = generate_ingestion_log_id(
        pipeline_run_id=pipeline_run_id,
        source_file_path=source_file_path,
        attempt_number=attempt_number
    )

    audit_timestamp = get_utc_timestamp()

    record = {
        column_name: None
        for column_name in INGESTION_RECORD_COLUMNS
    }

    record.update({

        "ingestion_log_id": ingestion_log_id,

        "pipeline_run_id": pipeline_run_id,

        "entity": entity,

        "batch_id": batch_id,

        "is_backfilled": False,

        "source_file_path": source_file_path,

        "file_format": file_format,

        "file_size_bytes": file_size_bytes,

        "target_table": resolve_ingestion_target_table(
            entity
        ),

        "attempt_number": attempt_number,

        "inserted_records": 0,

        "write_uncertain": False,

        "file_status": "SKIPPED",

        "skip_stage": "PLANNING",

        "message": message,

        "created_at": audit_timestamp,

        "updated_at": audit_timestamp

    })

    return validate_ingestion_record(record)

def log_planning_skip(
    pipeline_run_id,
    entity,
    batch_id,
    source_file_path,
    file_format,
    file_size_bytes=None,
    message="Source file already ingested.",
    attempt_number=1
):

    candidate_record = build_planning_skip_record(
        pipeline_run_id=pipeline_run_id,
        entity=entity,
        batch_id=batch_id,
        source_file_path=source_file_path,
        file_format=file_format,
        file_size_bytes=file_size_bytes,
        message=message,
        attempt_number=attempt_number
    )

    ingestion_log_id = candidate_record[
        "ingestion_log_id"
    ]

    existing_record = get_ingestion_record(
        ingestion_log_id,
        required=False
    )


    # ----------------------------------------------
    # Handle repeated planning skip requests
    # ----------------------------------------------

    if existing_record is not None:

        comparison_fields = [
            column_name

            for column_name in INGESTION_RECORD_COLUMNS

            if column_name not in {
                "created_at",
                "updated_at"
            }
        ]

        conflicting_fields = [

            field_name

            for field_name in comparison_fields

            if existing_record[field_name]
            != candidate_record[field_name]

        ]

        if conflicting_fields:

            raise ValueError(
                "Conflicting planning skip record: "
                f"{conflicting_fields}"
            )

        return {

            "ingestion_log_id": ingestion_log_id,

            "pipeline_run_id": pipeline_run_id,

            "file_status": "SKIPPED",

            "skip_stage": "PLANNING",

            "skip_action": "ALREADY_SKIPPED",

            "inserted_records": 0,

            "status": "SUCCESS"

        }


    # ----------------------------------------------
    # Validate parent before inserting new record
    # ----------------------------------------------

    validate_ingestion_parent(
        pipeline_run_id,
        require_running=True
    )


    # ----------------------------------------------
    # Insert planning skip audit record
    # ----------------------------------------------

    merge_result = merge_audit_record(
        table_name=INGESTION_LOG_TABLE,
        record=candidate_record,
        merge_mode="INSERT_ONLY"
    )

    if merge_result["action"] != "INSERTED":

        raise RuntimeError(
            "Unexpected planning skip MERGE action: "
            f"{merge_result['action']}"
        )


    # ----------------------------------------------
    # Verify persisted record
    # ----------------------------------------------

    persisted_record = get_ingestion_record(
        ingestion_log_id
    )

    if persisted_record != candidate_record:

        raise RuntimeError(
            "Persisted planning skip record "
            "does not match expected record."
        )

    return {

        "ingestion_log_id": ingestion_log_id,

        "pipeline_run_id": pipeline_run_id,

        "file_status": "SKIPPED",

        "skip_stage": "PLANNING",

        "skip_action": "INSERTED",

        "inserted_records": 0,

        "status": "SUCCESS"

    }

def build_runtime_skip_record(
    existing_record,
    message="Runtime ingestion guard skipped file.",
    source_records=None,
    end_timestamp=None
):

    existing_record = validate_ingestion_record(
        existing_record
    )

    if existing_record["is_backfilled"]:

        raise ValueError(
            "Backfilled records cannot be modified."
        )

    if existing_record["file_status"] != "RUNNING":

        raise ValueError(
            "Runtime skip requires RUNNING status."
        )

    validate_file_transition(
        existing_record["file_status"],
        "SKIPPED"
    )

    message = validate_required_string(
        "message",
        message
    )

    source_records = validate_non_negative_metric(
        "source_records",
        source_records
    )

    if end_timestamp is None:

        end_timestamp = get_utc_timestamp()

    else:

        end_timestamp = normalize_utc_timestamp(
            end_timestamp
        )

    start_timestamp = existing_record[
        "start_timestamp"
    ]

    audit_timestamp = get_utc_timestamp()

    if end_timestamp < start_timestamp:

        raise ValueError(
            "Runtime skip end cannot precede start."
        )

    if end_timestamp > audit_timestamp:

        raise ValueError(
            "Runtime skip end cannot be in the future."
        )

    duration_seconds = calculate_pipeline_duration(
        start_timestamp,
        end_timestamp
    )

    skipped_record = existing_record.copy()

    skipped_record.update({

        "file_status": "SKIPPED",

        "skip_stage": "RUNTIME",

        "end_timestamp": end_timestamp,

        "duration_seconds": duration_seconds,

        "source_records": source_records,

        "inserted_records": 0,

        "delta_version": None,

        "write_uncertain": False,

        "message": message,

        "updated_at": audit_timestamp

    })

    return validate_ingestion_record(
        skipped_record
    )

def log_runtime_skip(
    ingestion_log_id,
    message="Runtime ingestion guard skipped file.",
    source_records=None,
    end_timestamp=None
):

    message = validate_required_string(
        "message",
        message
    )

    source_records = validate_non_negative_metric(
        "source_records",
        source_records
    )

    if end_timestamp is not None:

        end_timestamp = normalize_utc_timestamp(
            end_timestamp
        )

    existing_record = get_ingestion_record(
        ingestion_log_id
    )

    pipeline_run_id = existing_record[
        "pipeline_run_id"
    ]

    if existing_record["is_backfilled"]:

        raise ValueError(
            "Backfilled records cannot be modified."
        )


    # ----------------------------------------------
    # Handle repeated runtime skip requests
    # ----------------------------------------------

    if existing_record["file_status"] == "SKIPPED":

        if existing_record["skip_stage"] != "RUNTIME":

            raise ValueError(
                "Planning skip cannot be converted "
                "into a runtime skip."
            )

        if existing_record["message"] != message:

            raise ValueError(
                "Conflicting runtime skip message."
            )

        if (
            existing_record["source_records"]
            != source_records
        ):

            raise ValueError(
                "Conflicting runtime skip source count."
            )

        if (
            end_timestamp is not None
            and end_timestamp
            != existing_record["end_timestamp"]
        ):

            raise ValueError(
                "Conflicting runtime skip end timestamp."
            )

        return {

            "ingestion_log_id": ingestion_log_id,

            "pipeline_run_id": pipeline_run_id,

            "file_status": "SKIPPED",

            "skip_stage": "RUNTIME",

            "skip_action": "ALREADY_SKIPPED",

            "inserted_records": 0,

            "duration_seconds": existing_record[
                "duration_seconds"
            ],

            "status": "SUCCESS"

        }


    # ----------------------------------------------
    # Validate parent pipeline
    # ----------------------------------------------

    validate_ingestion_parent(
        pipeline_run_id,
        require_running=True
    )


    # ----------------------------------------------
    # Construct runtime skip record
    # ----------------------------------------------

    skipped_record = build_runtime_skip_record(
        existing_record=existing_record,
        message=message,
        source_records=source_records,
        end_timestamp=end_timestamp
    )


    # ----------------------------------------------
    # Update existing ingestion audit record
    # ----------------------------------------------

    merge_result = merge_audit_record(
        table_name=INGESTION_LOG_TABLE,
        record=skipped_record,
        merge_mode="UPDATE_ONLY"
    )

    if merge_result["action"] != "UPDATED":

        raise RuntimeError(
            "Unexpected runtime skip MERGE action: "
            f"{merge_result['action']}"
        )


    # ----------------------------------------------
    # Verify persisted runtime skip
    # ----------------------------------------------

    persisted_record = get_ingestion_record(
        ingestion_log_id
    )

    if persisted_record != skipped_record:

        raise RuntimeError(
            "Persisted runtime skip record "
            "does not match expected record."
        )

    return {

        "ingestion_log_id": ingestion_log_id,

        "pipeline_run_id": pipeline_run_id,

        "file_status": "SKIPPED",

        "skip_stage": "RUNTIME",

        "skip_action": "UPDATED",

        "inserted_records": 0,

        "duration_seconds": persisted_record[
            "duration_seconds"
        ],

        "status": "SUCCESS"

    }

FILE_SKIP_FUNCTIONS = [

    "build_planning_skip_record",

    "log_planning_skip",

    "build_runtime_skip_record",

    "log_runtime_skip"

]

def get_pipeline_ingestion_records(pipeline_run_id):

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    get_pipeline_run(pipeline_run_id)

    rows = spark.table(
        INGESTION_LOG_TABLE
    ).filter(
        F.col("pipeline_run_id") == pipeline_run_id
    ).collect()

    records = []

    seen_ids = set()

    for row in rows:

        record = row.asDict()

        for field_name in [
            "start_timestamp",
            "end_timestamp",
            "created_at",
            "updated_at"
        ]:

            record[field_name] = (
                normalize_retrieved_timestamp(
                    record[field_name]
                )
            )

        record = validate_ingestion_record(record)

        ingestion_log_id = record["ingestion_log_id"]

        if ingestion_log_id in seen_ids:

            raise RuntimeError(
                "Duplicate ingestion audit ID detected: "
                f"{ingestion_log_id}"
            )

        seen_ids.add(ingestion_log_id)

        records.append(record)

    return sorted(
        records,
        key=lambda record: (
            record["source_file_path"],
            record["attempt_number"]
        )
    )

def calculate_file_level_metrics(
    pipeline_run_id,
    ingestion_records
):

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    if not isinstance(ingestion_records, list):

        raise TypeError(
            "Ingestion records must be a list."
        )

    records = []

    seen_ids = set()

    seen_paths = set()

    seen_sequences = set()

    for raw_record in ingestion_records:

        record = validate_ingestion_record(
            raw_record
        )

        if record["pipeline_run_id"] != pipeline_run_id:

            raise ValueError(
                "Ingestion record belongs to "
                "a different pipeline run."
            )

        ingestion_log_id = record["ingestion_log_id"]

        source_path = record["source_file_path"]

        execution_sequence = record[
            "execution_sequence"
        ]

        if ingestion_log_id in seen_ids:

            raise ValueError(
                "Duplicate ingestion audit ID."
            )

        if source_path in seen_paths:

            raise ValueError(
                "Multiple attempts detected for one "
                "source file. Retry-aware reconciliation "
                "is not supported by this function."
            )

        if execution_sequence is not None:

            if execution_sequence in seen_sequences:

                raise ValueError(
                    "Duplicate execution sequence."
                )

            seen_sequences.add(execution_sequence)

        seen_ids.add(ingestion_log_id)

        seen_paths.add(source_path)

        records.append(record)


    # ----------------------------------------------
    # Classify file execution outcomes
    # ----------------------------------------------

    successful_files = [

        record for record in records

        if record["file_status"] == "SUCCESS"
    ]

    failed_files = [

        record for record in records

        if record["file_status"] == "FAILED"
    ]

    planning_skipped_files = [

        record for record in records

        if record["file_status"] == "SKIPPED"
        and record["skip_stage"] == "PLANNING"
    ]

    runtime_skipped_files = [

        record for record in records

        if record["file_status"] == "SKIPPED"
        and record["skip_stage"] == "RUNTIME"
    ]

    pending_files = [

        record for record in records

        if record["file_status"] == "PENDING"
    ]

    running_files = [

        record for record in records

        if record["file_status"] == "RUNNING"
    ]

    uncertain_write_files = [

        record for record in records

        if record["write_uncertain"]
    ]

    processed_files = (
        successful_files
        + failed_files
        + runtime_skipped_files
    )

    unprocessed_files = (
        pending_files
        + running_files
    )


    # ----------------------------------------------
    # Calculate source record totals
    # ----------------------------------------------

    # Runtime skips may occur before a file is read.
    # Unknown source counts remain unknown.

    unknown_source_counts = [

        record for record in processed_files

        if record["source_records"] is None
    ]

    known_source_records = sum(

        record["source_records"]

        for record in processed_files

        if record["source_records"] is not None
    )

    total_source_records = (

        None

        if unknown_source_counts

        else known_source_records
    )


    # ----------------------------------------------
    # Calculate inserted record totals
    # ----------------------------------------------

    unknown_inserted_counts = [

        record for record in processed_files

        if record["inserted_records"] is None
    ]

    known_inserted_records = sum(

        record["inserted_records"]

        for record in processed_files

        if record["inserted_records"] is not None
    )

    total_inserted_records = (

        None

        if unknown_inserted_counts

        else known_inserted_records
    )


    # ----------------------------------------------
    # Construct pipeline-compatible metrics
    # ----------------------------------------------

    metrics = {

        "discovered_files": len(records),

        "planned_files": (
            len(records)
            - len(planning_skipped_files)
        ),

        "processed_files": len(processed_files),

        "successful_files": len(successful_files),

        "planning_skipped_files": len(
            planning_skipped_files
        ),

        "runtime_skipped_files": len(
            runtime_skipped_files
        ),

        "failed_files": len(failed_files),

        "unprocessed_files": len(unprocessed_files),

        "uncertain_write_files": len(
            uncertain_write_files
        ),

        "total_source_records": total_source_records,

        "total_inserted_records": total_inserted_records

    }

    for metric_name, metric_value in metrics.items():

        validate_non_negative_metric(
            metric_name,
            metric_value
        )


    # ----------------------------------------------
    # Return metrics and diagnostic information
    # ----------------------------------------------

    return {

        "pipeline_run_id": pipeline_run_id,

        "audit_record_count": len(records),

        "metrics": metrics,

        "diagnostics": {

            "pending_files": len(pending_files),

            "running_files": len(running_files),

            "known_source_records": known_source_records,

            "known_inserted_records": (
                known_inserted_records
            ),

            "unknown_source_count_files": len(
                unknown_source_counts
            ),

            "unknown_inserted_count_files": len(
                unknown_inserted_counts
            )

        }

    }

def reconcile_file_level_metrics(pipeline_run_id):

    pipeline_record = get_pipeline_run(
        pipeline_run_id
    )

    ingestion_records = (
        get_pipeline_ingestion_records(
            pipeline_run_id
        )
    )

    calculated_report = calculate_file_level_metrics(
        pipeline_run_id=pipeline_run_id,
        ingestion_records=ingestion_records
    )

    calculated_metrics = calculated_report["metrics"]

    reconciliation_results = []

    for metric_name in PIPELINE_METRIC_COLUMNS:

        reported_value = pipeline_record[metric_name]

        calculated_value = calculated_metrics[
            metric_name
        ]

        if (
            reported_value is None
            or calculated_value is None
        ):

            if (
                reported_value is None
                and calculated_value is None
            ):

                status = "NOT_EVALUATED"

                message = (
                    "Both metric values are unknown."
                )

            elif (
                reported_value is not None
                and calculated_value is None
            ):

                status = "FAIL"

                message = (
                    "Pipeline reports a confirmed value "
                    "but file-level evidence is incomplete."
                )

            else:

                status = "NOT_EVALUATED"

                message = (
                    "Pipeline metric is unavailable."
                )

        elif reported_value == calculated_value:

            status = "PASS"

            message = "Metric values match."

        else:

            status = "FAIL"

            message = "Metric values do not match."

        reconciliation_results.append({

            "metric_name": metric_name,

            "reported_value": reported_value,

            "calculated_value": calculated_value,

            "status": status,

            "message": message

        })


    # ----------------------------------------------
    # Summarize reconciliation outcome
    # ----------------------------------------------

    passed_checks = sum(

        result["status"] == "PASS"

        for result in reconciliation_results
    )

    failed_checks = sum(

        result["status"] == "FAIL"

        for result in reconciliation_results
    )

    unevaluated_checks = sum(

        result["status"] == "NOT_EVALUATED"

        for result in reconciliation_results
    )

    if failed_checks > 0:

        reconciliation_status = "FAILED"

    elif unevaluated_checks > 0:

        reconciliation_status = "PARTIAL"

    else:

        reconciliation_status = "SUCCESS"

    return {

        "pipeline_run_id": pipeline_run_id,

        "pipeline_status": pipeline_record[
            "pipeline_status"
        ],

        "audit_record_count": calculated_report[
            "audit_record_count"
        ],

        "total_checks": len(reconciliation_results),

        "passed_checks": passed_checks,

        "failed_checks": failed_checks,

        "unevaluated_checks": unevaluated_checks,

        "reconciliation_status": reconciliation_status,

        "calculated_metrics": calculated_metrics,

        "diagnostics": calculated_report["diagnostics"],

        "results": reconciliation_results

    }

def enforce_file_level_metric_reconciliation(
    pipeline_run_id,
    require_complete=False
):

    if not isinstance(require_complete, bool):

        raise TypeError(
            "require_complete must be a boolean."
        )

    report = reconcile_file_level_metrics(
        pipeline_run_id
    )

    if report["failed_checks"] > 0:

        failed_metrics = [

            result["metric_name"]

            for result in report["results"]

            if result["status"] == "FAIL"
        ]

        raise ValueError(
            "File-level metric reconciliation failed: "
            f"{failed_metrics}"
        )

    if (
        require_complete
        and report["unevaluated_checks"] > 0
    ):

        raise ValueError(
            "Complete reconciliation required, "
            "but some metrics remain unknown."
        )

    return report

def print_file_level_reconciliation_report(report):

    print("=" * 75)
    print("FILE-LEVEL RECONCILIATION REPORT")
    print("=" * 75)

    print(
        f"Pipeline Run ID: "
        f"{report['pipeline_run_id']}"
    )

    print(
        f"Pipeline Status: "
        f"{report['pipeline_status']}"
    )

    print(
        f"File Audit Records: "
        f"{report['audit_record_count']}"
    )

    print("\nMetric Reconciliation")
    print("-" * 75)

    for result in report["results"]:

        print(
            f"[{result['status']}] "
            f"{result['metric_name']}: "
            f"reported={result['reported_value']}, "
            f"calculated={result['calculated_value']}"
        )

    print("\nExecution Diagnostics")
    print("-" * 75)

    for name, value in report["diagnostics"].items():

        print(f"{name}: {value}")

    print("\nReconciliation Summary")
    print("-" * 75)

    print(f"Total Checks: {report['total_checks']}")

    print(f"Passed Checks: {report['passed_checks']}")

    print(f"Failed Checks: {report['failed_checks']}")

    print(
        f"Unevaluated Checks: "
        f"{report['unevaluated_checks']}"
    )

    print(
        f"Reconciliation Status: "
        f"{report['reconciliation_status']}"
    )

FILE_RECONCILIATION_FUNCTIONS = [

    "get_pipeline_ingestion_records",

    "calculate_file_level_metrics",

    "reconcile_file_level_metrics",

    "enforce_file_level_metric_reconciliation",

    "print_file_level_reconciliation_report"

]

VALID_ERROR_STAGES = {

    "DISCOVERY",
    "PLANNING",
    "READING",
    "SCHEMA_VALIDATION",
    "METADATA_ENRICHMENT",
    "INGESTION_GUARD",
    "WRITING",
    "VERIFICATION",
    "AUDIT_LOGGING"

}

VALID_ERROR_SEVERITIES = {

    "WARNING",
    "ERROR",
    "CRITICAL"

}

ERROR_RECORD_COLUMNS = [

    column[0]

    for column in EXPECTED_ERROR_SCHEMA

]

ERROR_REQUIRED_COLUMNS = [

    column[0]

    for column in EXPECTED_ERROR_SCHEMA

    if not column[2]

]

ERROR_NULLABLE_COLUMNS = [

    column[0]

    for column in EXPECTED_ERROR_SCHEMA

    if column[2]

]

MAX_ERROR_MESSAGE_LENGTH = 4000

MAX_ERROR_TYPE_LENGTH = 256

def generate_error_id():

    """
    Generate a unique UUID for an error event.

    Reuse this ID when retrying persistence
    of the same error event.
    """

    return str(uuid4())

def validate_error_id(error_id):

    """
    Validate a canonical UUID error identifier.
    """

    error_id = validate_required_string(

        "error_id",

        error_id

    )

    try:

        parsed_id = UUID(error_id)

    except (ValueError, AttributeError) as error:

        raise ValueError(

            "error_id must be a valid UUID."

        ) from error

    if str(parsed_id) != error_id:

        raise ValueError(

            "error_id must use canonical UUID format."

        )

    return error_id

def validate_error_stage(error_stage):

    """
    Validate the pipeline stage where an error occurred.
    """

    error_stage = validate_required_string(

        "error_stage",

        error_stage

    )

    if error_stage not in VALID_ERROR_STAGES:

        raise ValueError(

            f"Unsupported error stage: {error_stage}"

        )

    return error_stage

def validate_error_severity(severity):

    """
    Validate the severity assigned to an error event.
    """

    severity = validate_required_string(

        "severity",

        severity

    )

    if severity not in VALID_ERROR_SEVERITIES:

        raise ValueError(

            f"Unsupported error severity: {severity}"

        )

    return severity

def validate_error_retryability(is_retryable):

    """
    Preserve three retryability states:

    True  -> Potentially retryable
    False -> Not retryable
    None  -> Retryability unknown
    """

    if is_retryable is None:

        return None

    if not isinstance(is_retryable, bool):

        raise TypeError(

            "is_retryable must be True, False or None."

        )

    return is_retryable

def validate_error_type(error_type):

    """
    Validate the exception or error classification.
    """

    error_type = validate_required_string(

        "error_type",

        error_type

    )

    if len(error_type) > MAX_ERROR_TYPE_LENGTH:

        raise ValueError(

            "error_type exceeds the maximum allowed length."

        )

    return error_type

def validate_error_ingestion_reference(
    ingestion_log_id
):

    """
    Validate the optional file audit reference.

    Pipeline-level errors may have no file reference.
    """

    if ingestion_log_id is None:

        return None

    ingestion_log_id = validate_required_string(

        "ingestion_log_id",

        ingestion_log_id

    )

    if not re.fullmatch(

        r"[a-f0-9]{64}",

        ingestion_log_id

    ):

        raise ValueError(

            "ingestion_log_id must be a valid "
            "64-character SHA-256 identifier."

        )

    return ingestion_log_id

def validate_error_timestamp(error_timestamp):

    """
    Normalize an error event timestamp to UTC.
    """

    if error_timestamp is None:

        return get_utc_timestamp()

    normalized_timestamp = normalize_utc_timestamp(

        error_timestamp

    )

    if normalized_timestamp > get_utc_timestamp():

        raise ValueError(

            "Error timestamp cannot be in the future."

        )

    return normalized_timestamp

ERROR_UTILITY_FUNCTIONS = [

    generate_error_id,
    validate_error_id,
    validate_error_stage,
    validate_error_severity,
    validate_error_retryability,
    validate_error_type,
    validate_error_ingestion_reference,
    validate_error_timestamp

]

REDACTION_PLACEHOLDER = "[REDACTED]"

EMPTY_ERROR_MESSAGE = (
    "No error details available."
)

ERROR_TRUNCATION_SUFFIX = " ...[TRUNCATED]"

SENSITIVE_ERROR_PATTERNS = [

    # Database connection credentials
    (
        "connection_credentials",

        re.compile(
            r"([a-z][a-z0-9+.-]*://)"
            r"([^/\s@]+)@",
            re.IGNORECASE
        ),

        r"\1[REDACTED]@"
    ),

    # Authorization bearer tokens
    (
        "bearer_tokens",

        re.compile(
            r"\b(Bearer\s+)[A-Za-z0-9._~+/=-]+",
            re.IGNORECASE
        ),

        r"\1[REDACTED]"
    ),

    # Basic authentication credentials
    (
        "basic_authentication",

        re.compile(
            r"\b(Basic\s+)[A-Za-z0-9+/=]+",
            re.IGNORECASE
        ),

        r"\1[REDACTED]"
    ),

    # Passwords, API keys, secrets and tokens
    (
        "credential_assignments",

        re.compile(
            r"""(["']?\b(?:password|passwd|pwd|"""
            r"""api[_-]?key|access[_-]?token|"""
            r"""refresh[_-]?token|client[_-]?secret|"""
            r"""secret[_-]?key|secret|token|"""
            r"""aws[_-]?secret[_-]?access[_-]?key|"""
            r"""aws[_-]?access[_-]?key[_-]?id|"""
            r"""aws[_-]?session[_-]?token|"""
            r"""x-amz-signature|signature)"""
            r"""\b["']?\s*[:=]\s*)"""
            r"""(?:"[^"]*"|'[^']*'|"""
            r"""\[REDACTED\]|[^\s,;&}\]]+)""",

            re.IGNORECASE
        ),

        r"\1[REDACTED]"
    ),

    # JWT tokens
    (
        "jwt_tokens",

        re.compile(
            r"\beyJ[A-Za-z0-9_-]+\."
            r"[A-Za-z0-9_-]+\."
            r"[A-Za-z0-9_-]+\b"
        ),

        "[REDACTED_JWT]"
    ),

    # AWS access key identifiers
    (
        "aws_access_keys",

        re.compile(
            r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"
        ),

        "[REDACTED_AWS_KEY]"
    ),

    # Private key blocks
    (
        "private_keys",

        re.compile(
            r"-----BEGIN [A-Z ]*PRIVATE KEY-----"
            r".*?"
            r"-----END [A-Z ]*PRIVATE KEY-----",

            re.DOTALL
        ),

        "[REDACTED_PRIVATE_KEY]"
    ),

    # Email addresses
    (
        "email_addresses",

        re.compile(
            r"\b[A-Za-z0-9._%+-]+@"
            r"[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"
        ),

        "[REDACTED_EMAIL]"
    )

]

def normalize_error_message(error_message):

    """
    Convert an exception or string into a
    non-empty error message.
    """

    if error_message is None:

        return EMPTY_ERROR_MESSAGE

    if isinstance(error_message, BaseException):

        error_message = str(error_message)

    elif not isinstance(error_message, str):

        raise TypeError(
            "Error message must be a string, "
            "exception or None."
        )

    error_message = error_message.strip()

    if not error_message:

        return EMPTY_ERROR_MESSAGE

    return error_message

def redact_sensitive_information(error_message):

    """
    Apply configured sensitive information
    redaction patterns.
    """

    error_message = normalize_error_message(
        error_message
    )

    for pattern_name, pattern, replacement in (
        SENSITIVE_ERROR_PATTERNS
    ):

        error_message = pattern.sub(
            replacement,
            error_message
        )

    return error_message

def normalize_error_whitespace(error_message):

    """
    Remove control characters and normalize
    multiline error messages into readable text.
    """

    error_message = re.sub(
        r"[\x00-\x1f\x7f-\x9f]",
        " ",
        error_message
    )

    error_message = re.sub(
        r"\s+",
        " ",
        error_message
    ).strip()

    return error_message or EMPTY_ERROR_MESSAGE

def truncate_error_message(error_message):

    """
    Restrict the final sanitized message to
    MAX_ERROR_MESSAGE_LENGTH characters.
    """

    if len(error_message) <= MAX_ERROR_MESSAGE_LENGTH:

        return error_message

    available_length = (

        MAX_ERROR_MESSAGE_LENGTH

        - len(ERROR_TRUNCATION_SUFFIX)

    )

    return (

        error_message[:available_length]

        + ERROR_TRUNCATION_SUFFIX

    )

def sanitize_error_message(error_message):

    """
    Prepare an error message for audit persistence.

    Processing order:
        1. Normalize input
        2. Redact sensitive information
        3. Normalize whitespace
        4. Apply redaction again
        5. Enforce maximum length
    """

    normalized_message = normalize_error_message(
        error_message
    )

    redacted_message = redact_sensitive_information(
        normalized_message
    )

    cleaned_message = normalize_error_whitespace(
        redacted_message
    )

    cleaned_message = redact_sensitive_information(
        cleaned_message
    )

    sanitized_message = truncate_error_message(
        cleaned_message
    )

    if not sanitized_message.strip():

        sanitized_message = EMPTY_ERROR_MESSAGE

    return sanitized_message

def extract_sanitized_exception_details(exception):

    """
    Extract the exception class and sanitized
    message without persisting a raw traceback.
    """

    if not isinstance(exception, BaseException):

        raise TypeError(
            "Expected an exception object."
        )

    error_type = validate_error_type(
        type(exception).__name__
    )

    error_message = sanitize_error_message(
        exception
    )

    return {

        "error_type": error_type,

        "error_message": error_message

    }

ERROR_SANITIZATION_FUNCTIONS = [

    normalize_error_message,

    redact_sensitive_information,

    normalize_error_whitespace,

    truncate_error_message,

    sanitize_error_message,

    extract_sanitized_exception_details

]

def validate_optional_error_string(field_name, value):

    """
    Validate an optional string without converting
    unknown values into empty strings.
    """

    if value is None:

        return None

    return validate_required_string(
        field_name,
        value
    )

def validate_error_context(record):

    """
    Validate optional entity, batch, source file
    and target table information.
    """

    entity = record["entity"]

    if entity is not None:

        record["entity"] = validate_source_entity(
            entity
        )

    batch_id = record["batch_id"]

    if batch_id is not None:

        record["batch_id"] = (
            validate_ingestion_batch_id(batch_id)
        )

    record["source_file_path"] = (
        validate_optional_error_string(
            "source_file_path",
            record["source_file_path"]
        )
    )

    record["target_table"] = (
        validate_optional_error_string(
            "target_table",
            record["target_table"]
        )
    )

    # Error paths may be invalid because the path
    # itself could have caused the failure.
    # Do not require a valid landing path here.

    for field_name in [
        "source_file_path",
        "target_table"
    ]:

        if record[field_name] is not None:

            record[field_name] = sanitize_error_message(
                record[field_name]
            )

    return record

def validate_error_record_timestamps(record):

    """
    Validate UTC timestamps and chronological order.
    """

    record["error_timestamp"] = (
        normalize_utc_timestamp(
            record["error_timestamp"]
        )
    )

    record["created_at"] = (
        normalize_utc_timestamp(
            record["created_at"]
        )
    )

    if record["error_timestamp"] is None:

        raise ValueError(
            "error_timestamp cannot be NULL."
        )

    if record["created_at"] is None:

        raise ValueError(
            "created_at cannot be NULL."
        )

    if (
        record["created_at"]
        < record["error_timestamp"]
    ):

        raise ValueError(
            "created_at cannot precede "
            "error_timestamp."
        )

    current_timestamp = get_utc_timestamp()

    if record["error_timestamp"] > current_timestamp:

        raise ValueError(
            "error_timestamp cannot be in the future."
        )

    if record["created_at"] > current_timestamp:

        raise ValueError(
            "created_at cannot be in the future."
        )

    return record

def validate_error_classification(record):

    """
    Validate error stage, type, severity
    and retryability.
    """

    record["error_stage"] = validate_error_stage(
        record["error_stage"]
    )

    record["error_type"] = validate_error_type(
        record["error_type"]
    )

    record["severity"] = validate_error_severity(
        record["severity"]
    )

    record["is_retryable"] = (
        validate_error_retryability(
            record["is_retryable"]
        )
    )

    return record

def validate_error_record_message(error_message):

    """
    Validate the required message and sanitize
    it before persistence.
    """

    error_message = validate_required_string(
        "error_message",
        error_message
    )

    sanitized_message = sanitize_error_message(
        error_message
    )

    if not sanitized_message.strip():

        raise ValueError(
            "Sanitized error message cannot be empty."
        )

    if (
        len(sanitized_message)
        > MAX_ERROR_MESSAGE_LENGTH
    ):

        raise ValueError(
            "Error message exceeds maximum length."
        )

    return sanitized_message

def validate_error_record(record):

    """
    Validate and normalize a complete error record
    before persistence into the monitoring table.

    This function performs application-level
    validation only. It does not modify Delta tables.
    """

    if not isinstance(record, dict):

        raise TypeError(
            "Error record must be a dictionary."
        )

    validated_record = record.copy()


    # ----------------------------------------------
    # Validate exact schema
    # ----------------------------------------------

    expected_columns = set(ERROR_RECORD_COLUMNS)

    actual_columns = set(validated_record)

    missing_columns = (
        expected_columns - actual_columns
    )

    unexpected_columns = (
        actual_columns - expected_columns
    )

    if missing_columns or unexpected_columns:

        raise ValueError(

            "Invalid error record schema. "

            f"Missing columns: {sorted(missing_columns)}. "

            f"Unexpected columns: "
            f"{sorted(unexpected_columns)}."

        )


    # ----------------------------------------------
    # Validate required fields
    # ----------------------------------------------

    for field_name in ERROR_REQUIRED_COLUMNS:

        if validated_record[field_name] is None:

            raise ValueError(

                f"Required field cannot be NULL: "
                f"{field_name}"

            )


    # ----------------------------------------------
    # Validate identifiers
    # ----------------------------------------------

    validated_record["error_id"] = validate_error_id(

        validated_record["error_id"]

    )

    validated_record["pipeline_run_id"] = (
        validate_pipeline_run_id(

            validated_record["pipeline_run_id"]

        )
    )

    validated_record["ingestion_log_id"] = (
        validate_error_ingestion_reference(

            validated_record["ingestion_log_id"]

        )
    )


    # ----------------------------------------------
    # Validate backfill flag
    # ----------------------------------------------

    if not isinstance(

        validated_record["is_backfilled"],

        bool

    ):

        raise TypeError(

            "is_backfilled must be a boolean."

        )


    # ----------------------------------------------
    # Validate optional error context
    # ----------------------------------------------

    validated_record = validate_error_context(
        validated_record
    )


    # ----------------------------------------------
    # Validate timestamps
    # ----------------------------------------------

    validated_record = (
        validate_error_record_timestamps(
            validated_record
        )
    )


    # ----------------------------------------------
    # Validate classification
    # ----------------------------------------------

    validated_record = validate_error_classification(
        validated_record
    )


    # ----------------------------------------------
    # Sanitize and validate error message
    # ----------------------------------------------

    validated_record["error_message"] = (
        validate_error_record_message(

            validated_record["error_message"]

        )
    )


    # ----------------------------------------------
    # Return normalized record
    # ----------------------------------------------

    return {

        column_name: validated_record[column_name]

        for column_name in ERROR_RECORD_COLUMNS

    }

ERROR_VALIDATION_FUNCTIONS = [

    validate_optional_error_string,

    validate_error_context,

    validate_error_record_timestamps,

    validate_error_classification,

    validate_error_record_message,

    validate_error_record

]

def validate_error_parent_reference(
    pipeline_run_id
):

    """
    Ensure that the referenced pipeline exists.

    Errors may be recorded for running or terminal
    pipelines, including failures detected after
    pipeline finalization.
    """

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    parent_record = get_pipeline_run(
        pipeline_run_id,
        required=True
    )

    return parent_record

def validate_error_file_reference(
    pipeline_run_id,
    ingestion_log_id=None
):

    """
    Ensure that the referenced file audit exists
    and belongs to the specified pipeline.
    """

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    ingestion_log_id = (
        validate_error_ingestion_reference(
            ingestion_log_id
        )
    )

    if ingestion_log_id is None:

        return None

    ingestion_record = get_ingestion_record(
        ingestion_log_id,
        required=True
    )

    if (
        ingestion_record["pipeline_run_id"]
        != pipeline_run_id
    ):

        raise ValueError(
            "Referenced ingestion record belongs "
            "to a different pipeline run."
        )

    return ingestion_record

def resolve_error_record_context(
    ingestion_record=None,
    entity=None,
    batch_id=None,
    source_file_path=None,
    target_table=None
):

    """
    Resolve optional error context.

    For file-level errors, inherit context from
    the persisted ingestion audit record.

    Explicit conflicting values are rejected.
    """

    context = {

        "entity": entity,

        "batch_id": batch_id,

        "source_file_path": source_file_path,

        "target_table": target_table

    }

    if ingestion_record is None:

        return validate_error_context(context)

    for field_name in context:

        supplied_value = context[field_name]

        persisted_value = ingestion_record[
            field_name
        ]

        if supplied_value is not None:

            if field_name == "source_file_path":

                supplied_value = (
                    normalize_audit_source_path(
                        supplied_value
                    )
                )

            elif field_name == "entity":

                supplied_value = (
                    validate_source_entity(
                        supplied_value
                    )
                )

            elif field_name == "batch_id":

                supplied_value = (
                    validate_ingestion_batch_id(
                        supplied_value
                    )
                )

            else:

                supplied_value = (
                    validate_required_string(
                        field_name,
                        supplied_value
                    )
                )

            if supplied_value != persisted_value:

                raise ValueError(

                    f"Conflicting error context: "
                    f"{field_name} does not match "
                    f"the referenced ingestion record."

                )

        context[field_name] = persisted_value

    return validate_error_context(context)

def build_error_record(
    pipeline_run_id,
    error_stage,
    error_type,
    error_message,
    severity="ERROR",
    is_retryable=None,
    ingestion_log_id=None,
    entity=None,
    batch_id=None,
    source_file_path=None,
    target_table=None,
    error_id=None,
    error_timestamp=None
):

    """
    Construct a complete live error audit record.

    This function validates database references
    but does not insert or update any records.
    """


    # ----------------------------------------------
    # Validate parent pipeline
    # ----------------------------------------------

    parent_record = validate_error_parent_reference(
        pipeline_run_id
    )

    pipeline_run_id = parent_record[
        "pipeline_run_id"
    ]

    if parent_record["is_backfilled"]:

        raise ValueError(
            "Live error events cannot be attached "
            "to backfilled pipeline runs."
        )


    # ----------------------------------------------
    # Validate optional file reference
    # ----------------------------------------------

    ingestion_record = validate_error_file_reference(

        pipeline_run_id,

        ingestion_log_id

    )

    if ingestion_record is not None:

        if ingestion_record["is_backfilled"]:

            raise ValueError(
                "Live error events cannot reference "
                "backfilled ingestion records."
            )

        ingestion_log_id = ingestion_record[
            "ingestion_log_id"
        ]


    # ----------------------------------------------
    # Resolve error context
    # ----------------------------------------------

    context = resolve_error_record_context(

        ingestion_record=ingestion_record,

        entity=entity,

        batch_id=batch_id,

        source_file_path=source_file_path,

        target_table=target_table

    )


    # ----------------------------------------------
    # Generate or validate error identifier
    # ----------------------------------------------

    if error_id is None:

        error_id = generate_error_id()

    else:

        error_id = validate_error_id(error_id)


    # ----------------------------------------------
    # Configure timestamps
    # ----------------------------------------------

    error_timestamp = validate_error_timestamp(
        error_timestamp
    )

    if (
        error_timestamp
        < parent_record["start_timestamp"]
    ):

        raise ValueError(
            "Error timestamp cannot precede "
            "the parent pipeline start."
        )

    if ingestion_record is not None:

        if (
            error_timestamp
            < ingestion_record["created_at"]
        ):

            raise ValueError(
                "Error timestamp cannot precede "
                "the file audit registration."
            )

    created_at = get_utc_timestamp()


    # ----------------------------------------------
    # Validate classification and sanitize message
    # ----------------------------------------------

    error_stage = validate_error_stage(
        error_stage
    )

    error_type = validate_error_type(
        error_type
    )

    severity = validate_error_severity(
        severity
    )

    is_retryable = validate_error_retryability(
        is_retryable
    )

    error_message = sanitize_error_message(
        error_message
    )


    # ----------------------------------------------
    # Initialize complete record
    # ----------------------------------------------

    record = {

        column_name: None

        for column_name in ERROR_RECORD_COLUMNS

    }

    record.update({

        "error_id": error_id,

        "pipeline_run_id": pipeline_run_id,

        "ingestion_log_id": ingestion_log_id,

        "is_backfilled": False,

        "entity": context["entity"],

        "batch_id": context["batch_id"],

        "source_file_path": context[
            "source_file_path"
        ],

        "target_table": context["target_table"],

        "error_timestamp": error_timestamp,

        "error_stage": error_stage,

        "error_type": error_type,

        "error_message": error_message,

        "severity": severity,

        "is_retryable": is_retryable,

        "created_at": created_at

    })


    # ----------------------------------------------
    # Validate complete record
    # ----------------------------------------------

    return validate_error_record(record)

def build_pipeline_error_record(
    pipeline_run_id,
    error_stage,
    error_type,
    error_message,
    severity="ERROR",
    is_retryable=None,
    entity=None,
    batch_id=None,
    source_file_path=None,
    target_table=None,
    error_id=None,
    error_timestamp=None
):

    """
    Construct an error without a file audit reference.
    """

    return build_error_record(

        pipeline_run_id=pipeline_run_id,

        error_stage=error_stage,

        error_type=error_type,

        error_message=error_message,

        severity=severity,

        is_retryable=is_retryable,

        ingestion_log_id=None,

        entity=entity,

        batch_id=batch_id,

        source_file_path=source_file_path,

        target_table=target_table,

        error_id=error_id,

        error_timestamp=error_timestamp

    )

def build_file_error_record(
    pipeline_run_id,
    ingestion_log_id,
    error_stage,
    error_type,
    error_message,
    severity="ERROR",
    is_retryable=None,
    error_id=None,
    error_timestamp=None
):

    """
    Construct a file-specific error event.

    Entity, batch, source path and target table
    are inherited from the referenced file audit.
    """

    if ingestion_log_id is None:

        raise ValueError(
            "File-level errors require "
            "an ingestion_log_id."
        )

    return build_error_record(

        pipeline_run_id=pipeline_run_id,

        ingestion_log_id=ingestion_log_id,

        error_stage=error_stage,

        error_type=error_type,

        error_message=error_message,

        severity=severity,

        is_retryable=is_retryable,

        error_id=error_id,

        error_timestamp=error_timestamp

    )

ERROR_CONSTRUCTION_FUNCTIONS = [

    validate_error_parent_reference,

    validate_error_file_reference,

    resolve_error_record_context,

    build_error_record,

    build_pipeline_error_record,

    build_file_error_record

]

def get_error_record(
    error_id,
    required=True
):

    """
    Retrieve a persisted error event by its UUID.
    """

    error_id = validate_error_id(error_id)

    if not isinstance(required, bool):

        raise TypeError(
            "required must be a boolean."
        )

    records = (

        spark.table(ERROR_LOG_TABLE)

        .filter(
            F.col("error_id") == error_id
        )

        .limit(2)

        .collect()

    )

    if len(records) > 1:

        raise RuntimeError(
            "Duplicate error IDs detected."
        )

    if not records:

        if required:

            raise LookupError(
                f"Error record not found: {error_id}"
            )

        return None

    record = records[0].asDict()

    for field_name in [
        "error_timestamp",
        "created_at"
    ]:

        record[field_name] = (
            normalize_retrieved_timestamp(
                record[field_name]
            )
        )

    validated_record = validate_error_record(
        record
    )

    if validated_record != record:

        raise RuntimeError(
            "Persisted error record failed "
            "normalization integrity validation."
        )

    return validated_record

def error_record_exists(error_id):

    """
    Check whether an error event already exists.
    """

    return get_error_record(

        error_id,

        required=False

    ) is not None

def validate_error_persistence_references(record):

    """
    Verify logical referential integrity before
    inserting an error event.
    """

    record = validate_error_record(record)

    parent_record = validate_error_parent_reference(

        record["pipeline_run_id"]

    )

    if (
        record["is_backfilled"]
        != parent_record["is_backfilled"]
    ):

        raise ValueError(
            "Error and parent backfill flags "
            "do not match."
        )

    if (
        record["error_timestamp"]
        < parent_record["start_timestamp"]
    ):

        raise ValueError(
            "Error timestamp precedes "
            "parent pipeline start."
        )

    ingestion_record = validate_error_file_reference(

        record["pipeline_run_id"],

        record["ingestion_log_id"]

    )

    if ingestion_record is not None:

        if (
            record["is_backfilled"]
            != ingestion_record["is_backfilled"]
        ):

            raise ValueError(
                "Error and ingestion backfill "
                "flags do not match."
            )

        if (
            not record["is_backfilled"]

            and record["error_timestamp"]
            < ingestion_record["created_at"]
        ):

            raise ValueError(
                "Error timestamp precedes "
                "file audit registration."
            )

        expected_context = validate_error_context({

            "entity": ingestion_record["entity"],

            "batch_id": ingestion_record["batch_id"],

            "source_file_path": ingestion_record[
                "source_file_path"
            ],

            "target_table": ingestion_record[
                "target_table"
            ]

        })

        for field_name, expected_value in (
            expected_context.items()
        ):

            if record[field_name] != expected_value:

                raise ValueError(

                    f"Error context mismatch: "
                    f"{field_name}"

                )

    return True

def persist_error_record(record):

    """
    Insert a validated error event into Delta.

    Identical existing record:
        ALREADY_LOGGED

    New record:
        INSERTED

    Conflicting existing record:
        ValueError

    Existing error records are never updated.
    """

    record = validate_error_record(record)

    error_id = record["error_id"]

    validate_error_persistence_references(record)

    existing_record = get_error_record(

        error_id,

        required=False

    )


    # ----------------------------------------------
    # Idempotent retry protection
    # ----------------------------------------------

    if existing_record is not None:

        if existing_record != record:

            conflicting_fields = [

                field_name

                for field_name in ERROR_RECORD_COLUMNS

                if existing_record[field_name]
                != record[field_name]

            ]

            raise ValueError(

                "Conflicting immutable error record. "

                f"Fields: {conflicting_fields}"

            )

        return {

            "error_id": error_id,

            "pipeline_run_id": record[
                "pipeline_run_id"
            ],

            "ingestion_log_id": record[
                "ingestion_log_id"
            ],

            "error_stage": record["error_stage"],

            "severity": record["severity"],

            "persistence_action": "ALREADY_LOGGED",

            "status": "SUCCESS"

        }


    # ----------------------------------------------
    # Insert-only Delta MERGE
    # ----------------------------------------------

    merge_result = merge_audit_record(

        table_name=ERROR_LOG_TABLE,

        record=record,

        merge_mode="INSERT_ONLY"

    )

    if merge_result["status"] != "SUCCESS":

        raise RuntimeError(
            "Error audit persistence failed."
        )


    # ----------------------------------------------
    # Verify persisted record
    # ----------------------------------------------

    persisted_record = get_error_record(error_id)

    if persisted_record != record:

        raise RuntimeError(
            "Persisted error record does not "
            "match the validated source record."
        )

    merge_action = merge_result["action"]

    if merge_action not in {
        "INSERTED",
        "SKIPPED"
    }:

        raise RuntimeError(
            "Unexpected error persistence action."
        )

    persistence_action = (

        "INSERTED"

        if merge_action == "INSERTED"

        else "ALREADY_LOGGED"

    )

    return {

        "error_id": error_id,

        "pipeline_run_id": record[
            "pipeline_run_id"
        ],

        "ingestion_log_id": record[
            "ingestion_log_id"
        ],

        "error_stage": record["error_stage"],

        "severity": record["severity"],

        "persistence_action": persistence_action,

        "status": "SUCCESS"

    }

def get_pipeline_error_records(
    pipeline_run_id
):

    """
    Retrieve all error events associated with
    a specific pipeline run.
    """

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    validate_error_parent_reference(
        pipeline_run_id
    )

    rows = (

        spark.table(ERROR_LOG_TABLE)

        .filter(

            F.col("pipeline_run_id")
            == pipeline_run_id

        )

        .orderBy(

            "error_timestamp",

            "error_id"

        )

        .collect()

    )

    error_records = []

    seen_error_ids = set()

    for row in rows:

        record = row.asDict()

        for field_name in [
            "error_timestamp",
            "created_at"
        ]:

            record[field_name] = (
                normalize_retrieved_timestamp(
                    record[field_name]
                )
            )

        validated_record = validate_error_record(
            record
        )

        if validated_record != record:

            raise RuntimeError(
                "Persisted error normalization "
                "integrity validation failed."
            )

        error_id = validated_record["error_id"]

        if error_id in seen_error_ids:

            raise RuntimeError(
                "Duplicate error audit ID detected."
            )

        seen_error_ids.add(error_id)

        error_records.append(validated_record)

    return error_records

def get_file_error_records(
    ingestion_log_id
):

    """
    Retrieve error events associated with a
    specific ingestion audit record.
    """

    ingestion_log_id = (
        validate_error_ingestion_reference(
            ingestion_log_id
        )
    )

    if ingestion_log_id is None:

        raise ValueError(
            "ingestion_log_id is required."
        )

    ingestion_record = get_ingestion_record(

        ingestion_log_id,

        required=True

    )

    pipeline_error_records = (
        get_pipeline_error_records(

            ingestion_record["pipeline_run_id"]

        )
    )

    return [

        record

        for record in pipeline_error_records

        if record["ingestion_log_id"]
        == ingestion_log_id

    ]

ERROR_PERSISTENCE_FUNCTIONS = [

    get_error_record,

    error_record_exists,

    validate_error_persistence_references,

    persist_error_record,

    get_pipeline_error_records,

    get_file_error_records

]

EXCEPTION_CLASSIFICATION_RULES = [

    (MemoryError, "CRITICAL", False),

    (AssertionError, "CRITICAL", False),

    (TimeoutError, "ERROR", True),

    (ConnectionError, "ERROR", True),

    (FileNotFoundError, "ERROR", False),

    (PermissionError, "ERROR", False),

    (ValueError, "ERROR", False),

    (TypeError, "ERROR", False),

    (KeyError, "ERROR", False),

    (RuntimeError, "ERROR", None)

]

DEFAULT_EXCEPTION_SEVERITY = "ERROR"

DEFAULT_EXCEPTION_RETRYABILITY = None

CRITICAL_ERROR_STAGES = {

    "VERIFICATION",
    "AUDIT_LOGGING"

}

WRITE_SENSITIVE_ERROR_STAGES = {

    "WRITING",
    "VERIFICATION"

}

def classify_exception(
    exception,
    error_stage
):

    """
    Classify an exception using its Python type
    and the pipeline stage where it occurred.

    Retryability:
        True  -> Potentially retryable
        False -> Not automatically retryable
        None  -> Unknown
    """

    if not isinstance(exception, Exception):

        raise TypeError(
            "Expected an Exception object."
        )

    error_stage = validate_error_stage(
        error_stage
    )

    error_type = validate_error_type(
        type(exception).__name__
    )

    severity = DEFAULT_EXCEPTION_SEVERITY

    is_retryable = DEFAULT_EXCEPTION_RETRYABILITY

    matched_rule = "DEFAULT"


    # ----------------------------------------------
    # Apply exception type classification
    # ----------------------------------------------

    for (
        exception_class,
        rule_severity,
        rule_retryability
    ) in EXCEPTION_CLASSIFICATION_RULES:

        if isinstance(
            exception,
            exception_class
        ):

            severity = rule_severity

            is_retryable = rule_retryability

            matched_rule = exception_class.__name__

            break


    # ----------------------------------------------
    # Apply stage-specific severity
    # ----------------------------------------------

    if error_stage in CRITICAL_ERROR_STAGES:

        severity = "CRITICAL"


    # ----------------------------------------------
    # Prevent unsafe automatic write retries
    # ----------------------------------------------

    if error_stage in WRITE_SENSITIVE_ERROR_STAGES:

        if is_retryable is True:

            is_retryable = None


    # ----------------------------------------------
    # Return classification
    # ----------------------------------------------

    return {

        "error_type": error_type,

        "error_stage": error_stage,

        "severity": validate_error_severity(
            severity
        ),

        "is_retryable": validate_error_retryability(
            is_retryable
        ),

        "matched_rule": matched_rule

    }

def prepare_exception_details(
    exception,
    error_stage,
    severity_override=None,
    retryability_override=None
):

    """
    Combine exception classification with
    sanitized exception details.

    Explicit overrides may be supplied when
    additional operational context is available.
    """

    classification = classify_exception(

        exception=exception,

        error_stage=error_stage

    )

    error_stage = classification["error_stage"]

    sanitized_details = (
        extract_sanitized_exception_details(
            exception
        )
    )

    severity = classification["severity"]

    is_retryable = classification["is_retryable"]


    # ----------------------------------------------
    # Apply optional severity override
    # ----------------------------------------------

    if severity_override is not None:

        severity = validate_error_severity(
            severity_override
        )


    # ----------------------------------------------
    # Apply optional retryability override
    # ----------------------------------------------

    if retryability_override is not None:

        is_retryable = (
            validate_error_retryability(
                retryability_override
            )
        )


    # ----------------------------------------------
    # Preserve write safety
    # ----------------------------------------------

    if (

        error_stage in WRITE_SENSITIVE_ERROR_STAGES

        and is_retryable is True

    ):

        raise ValueError(

            "Automatic retry cannot be authorized "

            "for a write-sensitive error before "

            "the write outcome is reconciled."

        )


    return {

        "error_type": sanitized_details[
            "error_type"
        ],

        "error_message": sanitized_details[
            "error_message"
        ],

        "error_stage": classification[
            "error_stage"
        ],

        "severity": severity,

        "is_retryable": is_retryable,

        "matched_rule": classification[
            "matched_rule"
        ]

    }

def build_exception_error_record(
    pipeline_run_id,
    exception,
    error_stage,
    ingestion_log_id=None,
    entity=None,
    batch_id=None,
    source_file_path=None,
    target_table=None,
    severity_override=None,
    retryability_override=None,
    error_id=None,
    error_timestamp=None
):

    """
    Convert an exception into a complete,
    validated and sanitized error audit record.

    No database records are modified.
    """

    exception_details = prepare_exception_details(

        exception=exception,

        error_stage=error_stage,

        severity_override=severity_override,

        retryability_override=retryability_override

    )

    return build_error_record(

        pipeline_run_id=pipeline_run_id,

        ingestion_log_id=ingestion_log_id,

        error_stage=exception_details[
            "error_stage"
        ],

        error_type=exception_details[
            "error_type"
        ],

        error_message=exception_details[
            "error_message"
        ],

        severity=exception_details[
            "severity"
        ],

        is_retryable=exception_details[
            "is_retryable"
        ],

        entity=entity,

        batch_id=batch_id,

        source_file_path=source_file_path,

        target_table=target_table,

        error_id=error_id,

        error_timestamp=error_timestamp

    )

def log_exception(
    pipeline_run_id,
    exception,
    error_stage,
    ingestion_log_id=None,
    entity=None,
    batch_id=None,
    source_file_path=None,
    target_table=None,
    severity_override=None,
    retryability_override=None,
    error_id=None,
    error_timestamp=None
):

    """
    Construct and persist a new exception event.

    Return both the complete error record and
    the persistence result.

    For persistence retries, reuse the original
    record with persist_error_record().
    """

    error_record = build_exception_error_record(

        pipeline_run_id=pipeline_run_id,

        exception=exception,

        error_stage=error_stage,

        ingestion_log_id=ingestion_log_id,

        entity=entity,

        batch_id=batch_id,

        source_file_path=source_file_path,

        target_table=target_table,

        severity_override=severity_override,

        retryability_override=retryability_override,

        error_id=error_id,

        error_timestamp=error_timestamp

    )

    persistence_result = persist_error_record(
        error_record
    )

    return {

        "error_record": error_record,

        "persistence_result": persistence_result

    }

def log_pipeline_exception(
    pipeline_run_id,
    exception,
    error_stage,
    severity_override=None,
    retryability_override=None,
    entity=None,
    batch_id=None,
    source_file_path=None,
    target_table=None,
    error_id=None,
    error_timestamp=None
):

    """
    Log an exception associated with a pipeline,
    without requiring a file audit reference.
    """

    return log_exception(

        pipeline_run_id=pipeline_run_id,

        exception=exception,

        error_stage=error_stage,

        ingestion_log_id=None,

        severity_override=severity_override,

        retryability_override=retryability_override,

        entity=entity,

        batch_id=batch_id,

        source_file_path=source_file_path,

        target_table=target_table,

        error_id=error_id,

        error_timestamp=error_timestamp

    )

def log_file_exception(
    pipeline_run_id,
    ingestion_log_id,
    exception,
    error_stage,
    severity_override=None,
    retryability_override=None,
    error_id=None,
    error_timestamp=None
):

    """
    Log an exception associated with a specific
    ingestion audit record.

    File context is inherited automatically.
    """

    if ingestion_log_id is None:

        raise ValueError(

            "File exception logging requires "

            "an ingestion_log_id."

        )

    return log_exception(

        pipeline_run_id=pipeline_run_id,

        ingestion_log_id=ingestion_log_id,

        exception=exception,

        error_stage=error_stage,

        severity_override=severity_override,

        retryability_override=retryability_override,

        error_id=error_id,

        error_timestamp=error_timestamp

    )

EXCEPTION_LOGGING_FUNCTIONS = [

    classify_exception,

    prepare_exception_details,

    build_exception_error_record,

    log_exception,

    log_pipeline_exception,

    log_file_exception

]

from collections import Counter

def calculate_error_metrics(
    pipeline_run_id,
    error_records
):

    """
    Calculate error event statistics for a pipeline.

    Unknown retryability is preserved separately.
    """

    pipeline_run_id = validate_pipeline_run_id(
        pipeline_run_id
    )

    if not isinstance(error_records, list):

        raise TypeError(
            "error_records must be a list."
        )

    validated_records = []

    seen_error_ids = set()

    for record in error_records:

        record = validate_error_record(record)

        if record["pipeline_run_id"] != pipeline_run_id:

            raise ValueError(
                "Cross-pipeline error record detected."
            )

        error_id = record["error_id"]

        if error_id in seen_error_ids:

            raise ValueError(
                "Duplicate error ID detected."
            )

        seen_error_ids.add(error_id)

        validated_records.append(record)


    # ----------------------------------------------
    # Aggregate classifications
    # ----------------------------------------------

    severity_counts = Counter(

        record["severity"]

        for record in validated_records

    )

    stage_counts = Counter(

        record["error_stage"]

        for record in validated_records

    )

    error_type_counts = Counter(

        record["error_type"]

        for record in validated_records

    )

    affected_file_ids = {

        record["ingestion_log_id"]

        for record in validated_records

        if record["ingestion_log_id"] is not None

    }


    # ----------------------------------------------
    # Calculate summary metrics
    # ----------------------------------------------

    metrics = {

        "total_errors": len(validated_records),

        "pipeline_level_errors": sum(

            record["ingestion_log_id"] is None

            for record in validated_records

        ),

        "file_level_errors": sum(

            record["ingestion_log_id"] is not None

            for record in validated_records

        ),

        "warning_errors": severity_counts["WARNING"],

        "error_severity_events": severity_counts["ERROR"],

        "critical_errors": severity_counts["CRITICAL"],

        "retryable_errors": sum(

            record["is_retryable"] is True

            for record in validated_records

        ),

        "non_retryable_errors": sum(

            record["is_retryable"] is False

            for record in validated_records

        ),

        "unknown_retryability_errors": sum(

            record["is_retryable"] is None

            for record in validated_records

        ),

        "affected_files": len(affected_file_ids),

        "write_sensitive_errors": sum(

            record["error_stage"]
            in WRITE_SENSITIVE_ERROR_STAGES

            for record in validated_records

        )

    }

    return {

        "pipeline_run_id": pipeline_run_id,

        "metrics": metrics,

        "severity_distribution": {

            severity: severity_counts[severity]

            for severity in sorted(
                VALID_ERROR_SEVERITIES
            )

        },

        "stage_distribution": {

            stage: stage_counts[stage]

            for stage in sorted(
                VALID_ERROR_STAGES
            )

        },

        "error_type_distribution": dict(

            sorted(error_type_counts.items())

        ),

        "affected_file_ids": sorted(
            affected_file_ids
        )

    }

def reconcile_error_records(
    pipeline_run_id
):

    """
    Reconcile error events against pipeline and
    file audit records.

    PASS:
        Validation requirement satisfied.

    FAIL:
        Integrity violation detected.

    NOT_EVALUATED:
        Failure coverage is incomplete or
        the pipeline is still running.
    """

    parent_record = get_pipeline_run(
        pipeline_run_id
    )

    ingestion_records = (
        get_pipeline_ingestion_records(
            pipeline_run_id
        )
    )

    error_records = get_pipeline_error_records(
        pipeline_run_id
    )

    error_summary = calculate_error_metrics(

        pipeline_run_id,

        error_records

    )

    metrics = error_summary["metrics"]

    reconciliation_results = []


    def add_check(
        check_name,
        status,
        message
    ):

        reconciliation_results.append({

            "check_name": check_name,

            "status": status,

            "message": message

        })


    def check_condition(
        check_name,
        condition,
        success_message,
        failure_message
    ):

        add_check(

            check_name,

            "PASS" if condition else "FAIL",

            success_message
            if condition
            else failure_message

        )


    # ----------------------------------------------
    # Validate error identifiers
    # ----------------------------------------------

    error_ids = [

        record["error_id"]

        for record in error_records

    ]

    check_condition(

        "unique_error_ids",

        len(error_ids) == len(set(error_ids)),

        "All error IDs are unique.",

        "Duplicate error IDs detected."

    )


    # ----------------------------------------------
    # Validate pipeline ownership
    # ----------------------------------------------

    check_condition(

        "pipeline_ownership",

        all(

            record["pipeline_run_id"]
            == pipeline_run_id

            for record in error_records

        ),

        "All errors belong to the specified pipeline.",

        "Cross-pipeline error references detected."

    )


    # ----------------------------------------------
    # Build ingestion record lookup
    # ----------------------------------------------

    ingestion_lookup = {

        record["ingestion_log_id"]: record

        for record in ingestion_records

    }

    failed_file_ids = {

        record["ingestion_log_id"]

        for record in ingestion_records

        if record["file_status"] == "FAILED"

    }

    uncertain_file_ids = {

        record["ingestion_log_id"]

        for record in ingestion_records

        if record["write_uncertain"]

    }


    # ----------------------------------------------
    # Validate error references and context
    # ----------------------------------------------

    reference_violations = []

    for record in error_records:

        try:

            validate_error_persistence_references(
                record
            )

        except (ValueError, LookupError):

            reference_violations.append(
                record["error_id"]
            )

    check_condition(

        "error_reference_integrity",

        len(reference_violations) == 0,

        "All error references and contexts are valid.",

        f"Invalid error references: "
        f"{reference_violations}"

    )


    # ----------------------------------------------
    # Validate file error ownership
    # ----------------------------------------------

    orphan_file_errors = [

        record["error_id"]

        for record in error_records

        if (

            record["ingestion_log_id"] is not None

            and record["ingestion_log_id"]
            not in ingestion_lookup

        )

    ]

    check_condition(

        "file_reference_integrity",

        len(orphan_file_errors) == 0,

        "No orphan file-level errors detected.",

        f"Orphan file-level errors: "
        f"{orphan_file_errors}"

    )


    # ----------------------------------------------
    # Validate metric reconciliation
    # ----------------------------------------------

    check_condition(

        "error_scope_reconciliation",

        metrics["total_errors"]

        == (

            metrics["pipeline_level_errors"]

            + metrics["file_level_errors"]

        ),

        "Pipeline and file error counts reconcile.",

        "Error scope counts do not reconcile."

    )

    check_condition(

        "severity_reconciliation",

        metrics["total_errors"]

        == (

            metrics["warning_errors"]

            + metrics["error_severity_events"]

            + metrics["critical_errors"]

        ),

        "Severity counts reconcile.",

        "Severity counts do not reconcile."

    )

    check_condition(

        "retryability_reconciliation",

        metrics["total_errors"]

        == (

            metrics["retryable_errors"]

            + metrics["non_retryable_errors"]

            + metrics["unknown_retryability_errors"]

        ),

        "Retryability counts reconcile.",

        "Retryability counts do not reconcile."

    )

    check_condition(

        "stage_reconciliation",

        metrics["total_errors"]

        == sum(

            error_summary[
                "stage_distribution"
            ].values()

        ),

        "Error stage counts reconcile.",

        "Error stage counts do not reconcile."

    )


    # ----------------------------------------------
    # Validate failed file error coverage
    # ----------------------------------------------

    files_with_failure_errors = {

        record["ingestion_log_id"]

        for record in error_records

        if (

            record["ingestion_log_id"] is not None

            and record["severity"]
            in {"ERROR", "CRITICAL"}

        )

    }

    missing_failed_file_errors = sorted(

        failed_file_ids

        - files_with_failure_errors

    )

    if missing_failed_file_errors:

        add_check(

            "failed_file_error_coverage",

            "NOT_EVALUATED",

            f"{len(missing_failed_file_errors)} "
            "failed files have no corresponding "
            "ERROR or CRITICAL event."

        )

    else:

        add_check(

            "failed_file_error_coverage",

            "PASS",

            "All failed files have error coverage."

        )


    # ----------------------------------------------
    # Validate failed pipeline error coverage
    # ----------------------------------------------

    has_failure_error = any(

        record["severity"]
        in {"ERROR", "CRITICAL"}

        for record in error_records

    )

    if (

        parent_record["pipeline_status"] == "FAILED"

        and not has_failure_error

    ):

        add_check(

            "failed_pipeline_error_coverage",

            "NOT_EVALUATED",

            "Failed pipeline has no ERROR "
            "or CRITICAL event."

        )

    else:

        add_check(

            "failed_pipeline_error_coverage",

            "PASS",

            "Pipeline error coverage is consistent."

        )


    # ----------------------------------------------
    # Validate write-sensitive retry safety
    # ----------------------------------------------

    unsafe_retry_errors = [

        record["error_id"]

        for record in error_records

        if (

            record["is_retryable"] is True

            and (

                record["error_stage"]
                in WRITE_SENSITIVE_ERROR_STAGES

                or record["ingestion_log_id"]
                in uncertain_file_ids

            )

        )

    ]

    check_condition(

        "unsafe_write_retry_protection",

        len(unsafe_retry_errors) == 0,

        "No unsafe write retry classifications.",

        f"Unsafe retry classifications: "
        f"{unsafe_retry_errors}"

    )


    # ----------------------------------------------
    # Validate uncertain write error coverage
    # ----------------------------------------------

    files_with_uncertain_write_errors = {

        record["ingestion_log_id"]

        for record in error_records

        if (

            record["error_stage"]
            in WRITE_SENSITIVE_ERROR_STAGES

            and record["severity"]
            in {"ERROR", "CRITICAL"}

            and record["is_retryable"] is not True

        )

    }

    missing_uncertain_write_errors = sorted(

        uncertain_file_ids

        - files_with_uncertain_write_errors

    )

    if missing_uncertain_write_errors:

        add_check(

            "uncertain_write_error_coverage",

            "NOT_EVALUATED",

            f"{len(missing_uncertain_write_errors)} "
            "uncertain writes lack corresponding "
            "write-sensitive error events."

        )

    else:

        add_check(

            "uncertain_write_error_coverage",

            "PASS",

            "All uncertain writes have error coverage."

        )


    # ----------------------------------------------
    # Validate pipeline lifecycle
    # ----------------------------------------------

    if parent_record["pipeline_status"] == "RUNNING":

        add_check(

            "pipeline_lifecycle",

            "NOT_EVALUATED",

            "Pipeline is still running."

        )

    else:

        add_check(

            "pipeline_lifecycle",

            "PASS",

            "Pipeline has reached a terminal status."

        )


    # ----------------------------------------------
    # Calculate reconciliation status
    # ----------------------------------------------

    passed_checks = sum(

        result["status"] == "PASS"

        for result in reconciliation_results

    )

    failed_checks = sum(

        result["status"] == "FAIL"

        for result in reconciliation_results

    )

    unevaluated_checks = sum(

        result["status"] == "NOT_EVALUATED"

        for result in reconciliation_results

    )

    if failed_checks:

        reconciliation_status = "FAILED"

    elif unevaluated_checks:

        reconciliation_status = "PARTIAL"

    else:

        reconciliation_status = "SUCCESS"


    return {

        "pipeline_run_id": pipeline_run_id,

        "pipeline_status": parent_record[
            "pipeline_status"
        ],

        "total_checks": len(
            reconciliation_results
        ),

        "passed_checks": passed_checks,

        "failed_checks": failed_checks,

        "unevaluated_checks": unevaluated_checks,

        "reconciliation_status": reconciliation_status,

        "error_metrics": metrics,

        "failed_file_count": len(
            failed_file_ids
        ),

        "uncertain_write_file_count": len(
            uncertain_file_ids
        ),

        "missing_failed_file_errors":
            missing_failed_file_errors,

        "missing_uncertain_write_errors":
            missing_uncertain_write_errors,

        "reference_violations":
            reference_violations,

        "unsafe_retry_errors":
            unsafe_retry_errors,

        "results": reconciliation_results

    }

def enforce_error_reconciliation(
    pipeline_run_id,
    require_complete=False
):

    """
    Reject integrity violations.

    Optionally require complete error coverage
    and a terminal pipeline state.
    """

    if not isinstance(require_complete, bool):

        raise TypeError(
            "require_complete must be a boolean."
        )

    report = reconcile_error_records(
        pipeline_run_id
    )

    if report["failed_checks"]:

        failed_rules = [

            result["check_name"]

            for result in report["results"]

            if result["status"] == "FAIL"

        ]

        raise ValueError(

            "Error reconciliation failed. "

            f"Failed rules: {failed_rules}"

        )

    if (

        require_complete

        and report["unevaluated_checks"]

    ):

        incomplete_rules = [

            result["check_name"]

            for result in report["results"]

            if result["status"] == "NOT_EVALUATED"

        ]

        raise ValueError(

            "Complete error reconciliation required. "

            f"Incomplete rules: {incomplete_rules}"

        )

    return report

def generate_pipeline_error_report(
    pipeline_run_id
):

    """
    Generate a consolidated pipeline, ingestion
    and error reconciliation report.
    """

    parent_record = get_pipeline_run(
        pipeline_run_id
    )

    ingestion_records = (
        get_pipeline_ingestion_records(
            pipeline_run_id
        )
    )

    error_records = get_pipeline_error_records(
        pipeline_run_id
    )

    error_summary = calculate_error_metrics(

        pipeline_run_id,

        error_records

    )

    reconciliation_report = (
        reconcile_error_records(
            pipeline_run_id
        )
    )

    file_status_counts = Counter(

        record["file_status"]

        for record in ingestion_records

    )

    return {

        "pipeline_run_id": pipeline_run_id,

        "pipeline_name": parent_record[
            "pipeline_name"
        ],

        "pipeline_status": parent_record[
            "pipeline_status"
        ],

        "execution_type": parent_record[
            "execution_type"
        ],

        "is_test_run": parent_record[
            "is_test_run"
        ],

        "is_backfilled": parent_record[
            "is_backfilled"
        ],

        "file_audit_count": len(
            ingestion_records
        ),

        "file_status_distribution": {

            status: file_status_counts[status]

            for status in sorted(
                VALID_FILE_STATUSES
            )

        },

        "error_summary": error_summary,

        "error_reconciliation":
            reconciliation_report,

        "report_generated_at":
            get_utc_timestamp()

    }

def print_error_reconciliation_report(report):

    """
    Display reconciliation results without
    printing raw exception messages.
    """

    print("=" * 75)
    print("ERROR RECONCILIATION REPORT")
    print("=" * 75)

    print(

        f"Pipeline Run ID: "
        f"{report['pipeline_run_id']}"

    )

    print(

        f"Pipeline Status: "
        f"{report['pipeline_status']}"

    )

    print("\nError Metrics")
    print("-" * 75)

    for metric_name, metric_value in (

        report["error_metrics"].items()

    ):

        print(f"{metric_name}: {metric_value}")

    print("\nReconciliation Checks")
    print("-" * 75)

    for result in report["results"]:

        print(

            f"[{result['status']}] "

            f"{result['check_name']}: "

            f"{result['message']}"

        )

    print("\nFailure Coverage")
    print("-" * 75)

    print(

        f"Failed Files: "
        f"{report['failed_file_count']}"

    )

    print(

        f"Uncertain Write Files: "
        f"{report['uncertain_write_file_count']}"

    )

    print(

        f"Failed Files Missing Errors: "
        f"{len(report['missing_failed_file_errors'])}"

    )

    print(

        f"Uncertain Writes Missing Errors: "
        f"{len(report['missing_uncertain_write_errors'])}"

    )

    print("\nReconciliation Summary")
    print("-" * 75)

    print(f"Total Checks: {report['total_checks']}")

    print(f"Passed Checks: {report['passed_checks']}")

    print(f"Failed Checks: {report['failed_checks']}")

    print(

        f"Unevaluated Checks: "
        f"{report['unevaluated_checks']}"

    )

    print(

        f"Reconciliation Status: "
        f"{report['reconciliation_status']}"

    )

ERROR_RECONCILIATION_FUNCTIONS = [

    calculate_error_metrics,

    reconcile_error_records,

    enforce_error_reconciliation,

    generate_pipeline_error_report,

    print_error_reconciliation_report

]

_recovered_names = ['build_error_record', 'build_exception_error_record', 'build_file_error_record', 'build_finalized_ingestion_record', 'build_finalized_pipeline_record', 'build_pending_ingestion_record', 'build_pipeline_error_record', 'build_pipeline_run_record', 'build_planning_skip_record', 'build_running_ingestion_record', 'build_runtime_skip_record', 'calculate_error_metrics', 'calculate_file_level_metrics', 'calculate_pipeline_duration', 'classify_exception', 'create_audit_dataframe', 'enforce_error_reconciliation', 'enforce_file_level_metric_reconciliation', 'enforce_pipeline_metric_reconciliation', 'error_record_exists', 'extract_sanitized_exception_details', 'finalize_failed_ingestion', 'finalize_ingestion_file', 'finalize_pipeline_run', 'finalize_successful_ingestion', 'generate_error_id', 'generate_ingestion_log_id', 'generate_pipeline_error_report', 'generate_pipeline_run_id', 'get_error_record', 'get_file_error_records', 'get_ingestion_record', 'get_ingestion_status', 'get_pipeline_error_records', 'get_pipeline_ingestion_records', 'get_pipeline_run', 'get_pipeline_run_status', 'get_utc_timestamp', 'ingestion_record_exists', 'is_ingestion_terminal', 'is_pipeline_run_terminal', 'log_exception', 'log_file_exception', 'log_pipeline_exception', 'log_planning_skip', 'log_runtime_skip', 'merge_audit_record', 'normalize_audit_source_path', 'normalize_error_message', 'normalize_error_whitespace', 'normalize_retrieved_timestamp', 'normalize_utc_timestamp', 'persist_error_record', 'pipeline_run_exists', 'prepare_exception_details', 'print_error_reconciliation_report', 'print_file_level_reconciliation_report', 'print_pipeline_reconciliation_report', 'reconcile_error_records', 'reconcile_file_level_metrics', 'reconcile_pipeline_metrics', 'redact_sensitive_information', 'register_ingestion_file', 'register_pipeline_run', 'resolve_error_record_context', 'resolve_ingestion_target_table', 'sanitize_error_message', 'start_ingestion_file', 'truncate_error_message', 'validate_attempt_number', 'validate_duration_seconds', 'validate_error_classification', 'validate_error_context', 'validate_error_file_reference', 'validate_error_id', 'validate_error_ingestion_reference', 'validate_error_parent_reference', 'validate_error_persistence_references', 'validate_error_record', 'validate_error_record_message', 'validate_error_record_timestamps', 'validate_error_retryability', 'validate_error_severity', 'validate_error_stage', 'validate_error_timestamp', 'validate_error_type', 'validate_execution_sequence', 'validate_file_finalization_parameters', 'validate_file_transition', 'validate_ingestion_batch_id', 'validate_ingestion_file_format', 'validate_ingestion_log_id', 'validate_ingestion_metrics', 'validate_ingestion_outcome', 'validate_ingestion_parent', 'validate_ingestion_record', 'validate_ingestion_status', 'validate_ingestion_timestamps', 'validate_non_negative_metric', 'validate_optional_error_string', 'validate_pipeline_record', 'validate_pipeline_run_id', 'validate_pipeline_transition', 'validate_required_string', 'validate_source_entity', 'validate_source_path_consistency']

def configure_runtime(spark_session, dbutils_instance=None):
    """Bind runtime dependencies before storage operations."""

    if spark_session is None:
        raise ValueError("A Spark session is required.")

    global spark, dbutils

    spark = spark_session
    dbutils = dbutils_instance
