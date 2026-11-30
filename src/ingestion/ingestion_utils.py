"""CommerceLake Bronze ingestion utilities.

Extracted from validated Databricks notebooks.
Requires a configured Databricks/Spark runtime for storage operations.
"""

CATALOG = "commercelake"

BRONZE_SCHEMA = "bronze"

BASE_PATH = "/Volumes/commercelake/landing/source_data"

PIPELINE_NAME = "commercelake_bronze_incremental_ingestion"

BATCH_PREFIX = "batch_"

SOURCE_CONFIG = {
    "customers": {
        "format": "csv",
        "extension": ".csv",
        "target_table": "raw_customers",
        "primary_key": "customer_id"
    },
    "products": {
        "format": "csv",
        "extension": ".csv",
        "target_table": "raw_products",
        "primary_key": "product_id"
    },
    "orders": {
        "format": "json",
        "extension": ".json",
        "target_table": "raw_orders",
        "primary_key": "order_id"
    },
    "order_items": {
        "format": "parquet",
        "extension": ".parquet",
        "target_table": "raw_order_items",
        "primary_key": "order_item_id"
    },
    "payments": {
        "format": "json",
        "extension": ".json",
        "target_table": "raw_payments",
        "primary_key": "payment_id"
    }
}

for entity, config in SOURCE_CONFIG.items():

    config["source_directory"] = (
        f"{BASE_PATH}/{entity}"
    )

    config["target_path"] = (
        f"{CATALOG}.{BRONZE_SCHEMA}."
        f"{config['target_table']}"
    )

import re

def normalize_file_path(file_path: str) -> str:
    """
    Normalize Databricks file paths to match
    existing Bronze source file metadata.
    """

    if file_path.startswith("dbfs:/"):
        return file_path[len("dbfs:"):]

    return file_path

def discover_source_files(
    entity: str,
    config: dict
) -> list:
    """
    Discover source files across all valid batch
    directories for a configured entity.
    """

    discovered_files = []

    source_directory = config["source_directory"]

    directory_entries = dbutils.fs.ls(
        source_directory
    )

    batch_pattern = (
        rf"{re.escape(BATCH_PREFIX)}\d+"
    )

    for entry in directory_entries:

        batch_id = entry.name.rstrip("/")

        # Process only valid batch directories
        if not entry.isDir():
            continue

        if not re.fullmatch(batch_pattern, batch_id):
            continue

        batch_files = dbutils.fs.ls(entry.path)

        for file in batch_files:

            # Ignore nested directories
            if file.isDir():
                continue

            # Ignore hidden and temporary files
            if file.name.startswith((".", "_")):
                continue

            # Process only expected file formats
            if not file.name.lower().endswith(
                config["extension"]
            ):
                continue

            # Reject empty source files
            if file.size <= 0:
                raise ValueError(
                    f"Empty source file: {file.path}"
                )

            discovered_files.append({
                "entity": entity,
                "batch_id": batch_id,
                "file_name": file.name,
                "file_path": normalize_file_path(
                    file.path
                ),
                "file_format": config["format"],
                "file_size_bytes": file.size,
                "target_table": config["target_path"]
            })

    # Ensure deterministic processing order
    discovered_files.sort(
        key=lambda file: (
            int(file["batch_id"][len(BATCH_PREFIX):]),
            file["file_path"]
        )
    )

    return discovered_files

from pyspark.sql import functions as F

def get_ingested_file_paths(
    target_table: str
) -> set:
    """
    Retrieve distinct source file paths
    from an existing Bronze Delta table.
    """

    if not spark.catalog.tableExists(target_table):
        raise RuntimeError(
            f"Target table does not exist: {target_table}"
        )

    bronze_df = spark.table(target_table)

    if "_source_file" not in bronze_df.columns:
        raise RuntimeError(
            f"Missing _source_file metadata: {target_table}"
        )

    # Reject invalid source metadata

    invalid_metadata_count = bronze_df.filter(
        F.col("_source_file").isNull()
        | (F.trim(F.col("_source_file")) == "")
    ).count()

    if invalid_metadata_count > 0:
        raise RuntimeError(
            f"Invalid source metadata in {target_table}: "
            f"{invalid_metadata_count} records"
        )

    # Retrieve distinct source paths

    source_files = (
        bronze_df
        .select("_source_file")
        .collect()
    )

    return {
        normalize_file_path(row["_source_file"])
        for row in source_files
    }

def classify_source_files(
    discovered_files: list,
    ingested_files: dict
) -> list:
    """
    Classify discovered source files as new
    or previously ingested using Bronze metadata.
    """

    classified_files = []

    for file in discovered_files:

        entity = file["entity"]

        file_path = normalize_file_path(
            file["file_path"]
        )

        if entity not in ingested_files:
            raise RuntimeError(
                f"Missing ingestion registry: {entity}"
            )

        already_ingested = (
            file_path in ingested_files[entity]
        )

        classified_file = {
            **file,
            "already_ingested": already_ingested,
            "ingestion_status": (
                "ALREADY_INGESTED"
                if already_ingested
                else "NEW_FILE"
            ),
            "planned_action": (
                "SKIP"
                if already_ingested
                else "INGEST"
            )
        }

        classified_files.append(classified_file)

    return classified_files

import uuid

from datetime import datetime, timezone

ENTITY_PROCESSING_ORDER = {
    "customers": 1,
    "products": 2,
    "orders": 3,
    "order_items": 4,
    "payments": 5
}

def generate_ingestion_plan(
    new_files: list,
    pipeline_run_id: str
) -> list:
    """
    Generate a deterministic execution plan
    containing only unprocessed source files.
    """

    sorted_files = sorted(
        new_files,
        key=lambda file: (
            int(file["batch_id"][len(BATCH_PREFIX):]),
            ENTITY_PROCESSING_ORDER[file["entity"]],
            file["file_path"]
        )
    )

    ingestion_plan = []

    for sequence, file in enumerate(
        sorted_files, start=1
    ):

        ingestion_plan.append({
            **file,
            "execution_sequence": sequence,
            "pipeline_run_id": pipeline_run_id,
            "execution_status": "PENDING"
        })

    return ingestion_plan

from pyspark.sql import DataFrame

def read_source_data(
    file_path: str,
    file_format: str
) -> DataFrame:
    """
    Read a source file into a Spark DataFrame
    while preserving Bronze source data types.

    Supported formats:
        - CSV
        - JSON Lines
        - Parquet
    """

    file_path = normalize_file_path(file_path)

    file_format = file_format.strip().lower()

    if not file_path.startswith(f"{BASE_PATH}/"):
        raise ValueError(
            f"Invalid source file path: {file_path}"
        )

    # Read CSV source

    if file_format == "csv":

        df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "false")
            .option("mode", "FAILFAST")
            .load(file_path)
        )

    # Read JSON Lines source

    elif file_format == "json":

        df = (
            spark.read
            .format("json")
            .option("multiLine", "false")
            .option("mode", "FAILFAST")
            .load(file_path)
        )

    # Read Parquet source

    elif file_format == "parquet":

        df = (
            spark.read
            .format("parquet")
            .load(file_path)
        )

    else:

        raise ValueError(
            f"Unsupported source format: {file_format}"
        )

    if not df.columns:

        raise RuntimeError(
            f"No columns found in source: {file_path}"
        )

    return df

METADATA_COLUMNS = [
    "_ingestion_timestamp",
    "_source_file",
    "_batch_id",
    "_pipeline_run_id",
    "_record_hash"
]

def validate_schema_compatibility(
    source_df: DataFrame,
    target_table: str
) -> dict:
    """
    Compare incoming source schema against the
    existing Bronze business-column schema.

    Reject missing columns, unexpected columns,
    duplicate column names and incompatible types.
    """

    if not spark.catalog.tableExists(target_table):
        raise RuntimeError(
            f"Target table does not exist: {target_table}"
        )

    target_df = spark.table(target_table)

    # Validate required Bronze metadata columns

    missing_metadata = [
        column for column in METADATA_COLUMNS
        if column not in target_df.columns
    ]

    if missing_metadata:
        raise RuntimeError(
            f"Missing Bronze metadata columns: "
            f"{missing_metadata}"
        )

    # Reject duplicate source column names

    if len(source_df.columns) != len(set(source_df.columns)):
        raise ValueError(
            "Duplicate column names in source schema."
        )

    # Extract incoming source schema

    source_schema = {
        field.name: field.dataType.simpleString()
        for field in source_df.schema.fields
    }

    # Extract target business schema
    # Exclude ingestion metadata columns

    target_schema = {
        field.name: field.dataType.simpleString()
        for field in target_df.schema.fields
        if field.name not in METADATA_COLUMNS
    }

    # Identify missing columns

    missing_columns = sorted(
        set(target_schema) - set(source_schema)
    )

    # Identify unexpected columns

    unexpected_columns = sorted(
        set(source_schema) - set(target_schema)
    )

    # Identify incompatible data types

    common_columns = (
        set(source_schema) & set(target_schema)
    )

    type_mismatches = []

    for column in sorted(common_columns):

        source_type = source_schema[column]

        target_type = target_schema[column]

        if source_type != target_type:

            type_mismatches.append({
                "column": column,
                "source_type": source_type,
                "target_type": target_type
            })

    # Determine compatibility

    schema_compatible = (
        not missing_columns
        and not unexpected_columns
        and not type_mismatches
    )

    validation_result = {
        "target_table": target_table,
        "source_column_count": len(source_schema),
        "target_business_column_count": len(target_schema),
        "missing_columns": missing_columns,
        "unexpected_columns": unexpected_columns,
        "type_mismatches": type_mismatches,
        "schema_compatible": schema_compatible,
        "status": (
            "PASS" if schema_compatible else "FAIL"
        )
    }

    if not schema_compatible:

        raise ValueError(
            f"Schema compatibility failed for {target_table}. "
            f"Missing columns: {missing_columns}. "
            f"Unexpected columns: {unexpected_columns}. "
            f"Type mismatches: {type_mismatches}."
        )

    return validation_result

def add_ingestion_metadata(
    df: DataFrame,
    source_path: str,
    batch_id: str,
    pipeline_run_id: str,
    ingestion_timestamp: datetime
) -> DataFrame:
    """
    Enrich incoming source records with
    standardized Bronze ingestion metadata.
    """

    source_path = normalize_file_path(source_path)

    # Prevent metadata column collisions

    conflicting_columns = sorted(
        set(df.columns) & set(METADATA_COLUMNS)
    )

    if conflicting_columns:
        raise ValueError(
            f"Source contains reserved metadata columns: "
            f"{conflicting_columns}"
        )

    # Sort source columns for deterministic hashing

    source_columns = sorted(df.columns)

    # Generate SHA-256 hash using business columns only

    record_hash = F.sha2(
        F.to_json(
            F.struct(
                *[
                    F.col(column)
                    for column in source_columns
                ]
            ),
            options={
                "ignoreNullFields": "false"
            }
        ),
        256
    )

    # Add standardized ingestion metadata

    enriched_df = (
        df
        .withColumn(
            "_ingestion_timestamp",
            F.lit(ingestion_timestamp).cast("timestamp")
        )
        .withColumn(
            "_source_file",
            F.lit(source_path)
        )
        .withColumn(
            "_batch_id",
            F.lit(batch_id)
        )
        .withColumn(
            "_pipeline_run_id",
            F.lit(pipeline_run_id)
        )
        .withColumn(
            "_record_hash",
            record_hash
        )
    )

    return enriched_df

def check_file_already_ingested(
    target_table: str,
    source_path: str
) -> bool:
    """
    Check the current Bronze table to determine
    whether a source file has already been ingested.
    """

    source_path = normalize_file_path(source_path)

    if not spark.catalog.tableExists(target_table):
        raise RuntimeError(
            f"Target table does not exist: {target_table}"
        )

    bronze_df = spark.table(target_table)

    if "_source_file" not in bronze_df.columns:
        raise RuntimeError(
            f"Missing _source_file metadata: {target_table}"
        )

    # Normalize existing Bronze source paths

    normalized_source_column = F.regexp_replace(
        F.col("_source_file"),
        r"^dbfs:",
        ""
    )

    # Check whether the source file already exists

    matching_records = (
        bronze_df
        .filter(
            normalized_source_column == source_path
        )
        .limit(1)
        .count()
    )

    return matching_records > 0

def validate_ingestion_guard(
    target_table: str,
    source_path: str
) -> dict:
    """
    Return a file-level ingestion decision based
    on the current state of the Bronze table.
    """

    source_path = normalize_file_path(source_path)

    already_ingested = check_file_already_ingested(
        target_table=target_table,
        source_path=source_path
    )

    return {
        "target_table": target_table,
        "source_path": source_path,
        "already_ingested": already_ingested,
        "ingestion_allowed": not already_ingested,
        "action": (
            "SKIP" if already_ingested else "INGEST"
        ),
        "reason": (
            "Source file already exists in Bronze"
            if already_ingested
            else "Source file not found in Bronze"
        )
    }

_ingestion_required_functions = ['normalize_file_path', 'discover_source_files', 'get_ingested_file_paths', 'classify_source_files', 'generate_ingestion_plan', 'read_source_data', 'validate_schema_compatibility', 'add_ingestion_metadata', 'check_file_already_ingested', 'validate_ingestion_guard']

def configure_runtime(spark_session, dbutils_instance=None):
    """Bind runtime dependencies before storage operations."""

    if spark_session is None:
        raise ValueError("A Spark session is required.")

    global spark, dbutils

    spark = spark_session
    dbutils = dbutils_instance
