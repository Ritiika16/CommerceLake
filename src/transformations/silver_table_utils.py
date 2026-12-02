"""CommerceLake silver_table_utils."""


from .deduplication_utils import get_deduplication_contract
from .deduplication_utils import get_deduplication_metadata_columns
from .deduplication_utils import get_deduplication_primary_key
from .deduplication_utils import get_deduplication_version_column
from .merge_registry import CATALOG
from .merge_registry import CLEANING_RULE_VERSION
from .merge_registry import DEDUPLICATION_RULE_VERSION
from .merge_registry import MERGE_POLICY_VERSION
from .merge_registry import SCHEMA_CONTRACT_VERSION
from .merge_registry import SILVER_ENTITY_DESCRIPTIONS
from .merge_registry import SILVER_SCHEMA
from .merge_registry import SILVER_TABLES
from .merge_registry import SILVER_TABLE_DESIGN_VERSION
from .schema_registry import get_silver_schema
from pyspark.sql import functions as F
from pyspark.sql import types as T


spark = None

def configure_runtime(spark_value):
    """Supply required runtime dependencies."""
    global spark
    if spark_value is None:
        raise ValueError('spark must be configured')
    spark = spark_value


def build_silver_table_specification(entity):

    contract = get_deduplication_contract(entity)

    target_schema = get_silver_schema(entity)

    primary_key = get_deduplication_primary_key(entity)

    version_column = (
        get_deduplication_version_column(entity)
    )

    metadata_columns = (
        get_deduplication_metadata_columns(entity)
    )

    columns = [

        {

            "name": field.name,

            "data_type": field.dataType.simpleString(),

            "sql_type": spark_type_to_sql(
                field.dataType
            ),

            "nullable": field.nullable,

            "is_primary_key":
                field.name == primary_key,

            "is_version_column":
                field.name == version_column,

            "is_metadata":
                field.name in metadata_columns

        }

        for field in target_schema.fields

    ]

    properties = {

        "commercelake.layer": "silver",

        "commercelake.entity": entity,

        "commercelake.table_design_version":
            SILVER_TABLE_DESIGN_VERSION,

        "commercelake.schema_contract_version":
            SCHEMA_CONTRACT_VERSION,

        "commercelake.cleaning_rule_version":
            CLEANING_RULE_VERSION,

        "commercelake.deduplication_rule_version":
            DEDUPLICATION_RULE_VERSION,

        "commercelake.merge_policy_version":
            MERGE_POLICY_VERSION,

        "commercelake.primary_key":
            primary_key,

        "commercelake.version_column":
            version_column,

        "commercelake.write_strategy":
            "MERGE"

    }

    return {

        "entity": entity,

        "table_name": contract["target_table"],

        "description":
            SILVER_ENTITY_DESCRIPTIONS[entity],

        "storage_format": "delta",

        "table_type": "MANAGED",

        "primary_key": primary_key,

        "version_column": version_column,

        "partition_columns": [],

        "columns": columns,

        "column_count": len(columns),

        "required_column_count": sum(

            not column["nullable"]

            for column in columns

        ),

        "optional_column_count": sum(

            column["nullable"]

            for column in columns

        ),

        "metadata_column_count": sum(

            column["is_metadata"]

            for column in columns

        ),

        "properties": properties

    }


def capture_silver_storage_state(entity):

    details = get_silver_delta_table_details(entity)

    return {

        "entity": entity,

        "table_name": details["table_name"],

        "table_id": details["table_id"],

        "delta_version": details["delta_version"],

        "record_count": details["record_count"],

        "active_data_files": details["active_data_files"],

        "size_in_bytes": details["size_in_bytes"],

        "latest_operation": details["latest_operation"],

        "storage_format": details["storage_format"],

        "partition_columns": details["partition_columns"]

    }


def compare_silver_column_definitions(entity):

    expected_schema = get_silver_schema(entity)

    actual_schema = get_physical_silver_schema(entity)

    actual_fields = {

        field.name: field

        for field in actual_schema.fields

    }

    results = []

    for position, expected_field in enumerate(
        expected_schema.fields,
        start=1
    ):

        actual_field = actual_fields.get(
            expected_field.name
        )

        column_exists = actual_field is not None

        type_matches = (

            column_exists

            and actual_field.dataType
                == expected_field.dataType

        )

        nullability_matches = (

            column_exists

            and actual_field.nullable
                == expected_field.nullable

        )

        position_matches = (

            position <= len(actual_schema.fields)

            and actual_schema.fields[
                position - 1
            ].name == expected_field.name

        )

        results.append({

            "entity": entity,

            "column": expected_field.name,

            "expected_position": position,

            "expected_type":
                expected_field.dataType.simpleString(),

            "actual_type":

                actual_field.dataType.simpleString()

                if column_exists else None,

            "expected_nullable":
                expected_field.nullable,

            "actual_nullable":

                actual_field.nullable

                if column_exists else None,

            "column_exists": column_exists,

            "type_matches": type_matches,

            "nullability_matches":
                nullability_matches,

            "position_matches": position_matches,

            "status":

                "PASS"

                if all([

                    column_exists,

                    type_matches,

                    nullability_matches,

                    position_matches

                ])

                else "FAIL"

        })

    return results


def generate_silver_table_ddl(specification):

    table_name = quote_qualified_table_name(

        specification["table_name"]

    )

    column_definitions = []

    for column in specification["columns"]:

        definition = (

            "    "

            + quote_sql_identifier(column["name"])

            + " "

            + column["sql_type"]

        )

        if not column["nullable"]:

            definition += " NOT NULL"

        column_definitions.append(definition)

    column_sql = ",\n".join(column_definitions)

    property_definitions = [

        "    "

        + quote_sql_string(key)

        + " = "

        + quote_sql_string(value)

        for key, value in
        specification["properties"].items()

    ]

    property_sql = ",\n".join(property_definitions)

    description = quote_sql_string(

        specification["description"]

    )

    return (

        f"CREATE TABLE {table_name} (\n"

        f"{column_sql}\n"

        f")\n"

        f"USING DELTA\n"

        f"COMMENT {description}\n"

        f"TBLPROPERTIES (\n"

        f"{property_sql}\n"

        f");"

    )


def get_existing_silver_tables():

    rows = spark.sql(

        f"SHOW TABLES IN {CATALOG}.{SILVER_SCHEMA}"

    ).collect()

    return sorted(

        row["tableName"]

        for row in rows

        if not row["isTemporary"]

    )


def get_physical_silver_schema(entity):

    table_name = SILVER_TABLES[entity]

    return spark.table(table_name).schema


def get_silver_catalog_metadata(entity):

    table_name = SILVER_TABLES[entity]

    catalog_table = spark.catalog.getTable(
        table_name
    )

    details = get_silver_delta_table_details(
        entity
    )

    return {

        "entity": entity,

        "table_name": table_name,

        "catalog": catalog_table.catalog,

        "namespace": list(
            catalog_table.namespace or []
        ),

        "table_type": catalog_table.tableType,

        "is_temporary": catalog_table.isTemporary,

        "description": catalog_table.description,

        **details

    }


def get_silver_delta_table_details(entity):

    table_name = SILVER_TABLES[entity]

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

    table_df = spark.table(table_name)

    return {

        "entity": entity,

        "table_name": table_name,

        "table_id": detail["id"],

        "storage_format": detail["format"],

        "partition_columns": detail["partitionColumns"],

        "active_data_files": detail["numFiles"],

        "size_in_bytes": detail["sizeInBytes"],

        "column_count": len(table_df.columns),

        "record_count": table_df.count(),

        "delta_version": history["version"],

        "latest_operation": history["operation"],

        "properties": detail.get("properties", {})

    }


def quote_qualified_table_name(table_name):

    parts = table_name.split(".")

    if len(parts) != 3:

        raise ValueError(
            "Expected catalog.schema.table"
        )

    return ".".join(

        quote_sql_identifier(part)

        for part in parts

    )


def quote_sql_identifier(identifier):

    if not isinstance(identifier, str):

        raise TypeError(
            "SQL identifier must be a string"
        )

    if not identifier.strip():

        raise ValueError(
            "SQL identifier cannot be empty"
        )

    return "`" + identifier.replace("`", "``") + "`"


def quote_sql_string(value):

    if not isinstance(value, str):

        raise TypeError(
            "SQL literal must be a string"
        )

    return (

        "'"

        + value.replace("\\", "\\\\").replace("'", "\\'")

        + "'"

    )


def spark_type_to_sql(data_type):

    if isinstance(data_type, T.StringType):

        return "STRING"

    if isinstance(data_type, T.BooleanType):

        return "BOOLEAN"

    if isinstance(data_type, T.IntegerType):

        return "INT"

    if isinstance(data_type, T.LongType):

        return "BIGINT"

    if isinstance(data_type, T.TimestampType):

        return "TIMESTAMP"

    if isinstance(data_type, T.DateType):

        return "DATE"

    if isinstance(data_type, T.DecimalType):

        return (

            f"DECIMAL("

            f"{data_type.precision},"

            f"{data_type.scale})"

        )

    raise TypeError(

        f"Unsupported Silver data type: "

        f"{data_type.simpleString()}"

    )
