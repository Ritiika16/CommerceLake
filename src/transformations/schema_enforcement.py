"""
CommerceLake - Reusable Schema Enforcement Engine.

Provides strict Bronze-to-Silver schema validation,
type conversion, required-field enforcement,
structured rejection handling and reconciliation.

Source:
    notebooks/silver/07_silver_schema_enforcement.ipynb

Schema contract version:
    1.0.0

Importing this module does not execute Spark jobs
or write data.

Calling enforcement functions may execute Spark
actions for validation and reconciliation.
"""

from collections import Counter
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.transformations.schema_registry import (
    METADATA_COLUMNS,
    generate_schema_fingerprint,
    get_conversion_columns,
    get_schema_contract,
    get_silver_schema,
)

from src.transformations.type_conversions import (
    build_conversion_result_struct,
    dispatch_entity_conversion,
)


# =========================================================
# ENGINE CONFIGURATION
# =========================================================


PROJECT_NAME = "CommerceLake"


ENVIRONMENT = "development"


SCHEMA_ERROR_TYPE = T.StructType([
    T.StructField("column_name", T.StringType(), False),
    T.StructField("error_category", T.StringType(), False),
    T.StructField("error_code", T.StringType(), False),
    T.StructField("error_message", T.StringType(), False),
    T.StructField("is_metadata", T.BooleanType(), False)
])


SCHEMA_ENFORCEMENT_ENGINE_VERSION = "1.0.0"


# =========================================================
# EXCEPTION CLASSES
# =========================================================


class InputSchemaValidationError(ValueError):

    def __init__(self, report):

        self.report = report

        super().__init__(
            f"Input schema validation failed for "
            f"{report['entity']}: "
            f"{report['errors']}"
        )


class TargetSchemaValidationError(ValueError):

    def __init__(self, report):

        self.report = report

        error_codes = [
            error["error_code"]
            for error in report["errors"]
        ]

        super().__init__(
            f"Target schema validation failed for "
            f"{report['entity']}: {error_codes}"
        )


class SchemaEnforcementExecutionError(RuntimeError):

    def __init__(
        self,
        entity,
        execution_id,
        stage,
        original_error
    ):

        self.entity = entity

        self.execution_id = execution_id

        self.stage = stage

        self.original_error_type = type(
            original_error
        ).__name__

        self.report = {
            "entity": entity,
            "execution_id": execution_id,
            "failed_stage": stage,
            "error_type": self.original_error_type,
            "execution_status": "FAILED"
        }

        super().__init__(
            f"Schema enforcement failed for "
            f"'{entity}' during '{stage}': "
            f"{self.original_error_type}"
        )


# =========================================================
# REUSABLE ENFORCEMENT FUNCTIONS
# =========================================================


def validate_input_schema(source_df, entity):

    contract = get_schema_contract(entity)

    expected_schema = contract["bronze_schema"]

    actual_schema = source_df.schema

    expected_columns = expected_schema.fieldNames()

    actual_columns = actual_schema.fieldNames()

    expected_column_set = set(expected_columns)

    actual_column_set = set(actual_columns)

    column_counts = Counter(actual_columns)

    duplicate_columns = sorted([

        name

        for name, count in column_counts.items()

        if count > 1
    ])

    # Protect against ambiguous column resolution
    # in case-insensitive Spark sessions.

    case_counts = Counter(

        name.casefold()

        for name in actual_columns
    )

    case_collisions = sorted([

        name

        for name, count in case_counts.items()

        if count > 1
    ])

    missing_columns = sorted(

        expected_column_set - actual_column_set
    )

    unexpected_columns = sorted(

        actual_column_set - expected_column_set
    )

    missing_metadata = sorted(

        set(METADATA_COLUMNS) - actual_column_set
    )

    expected_types = {

        field.name: field.dataType

        for field in expected_schema.fields
    }

    type_mismatches = []

    for field in actual_schema.fields:

        if field.name not in expected_types:

            continue

        expected_type = expected_types[field.name]

        if field.dataType != expected_type:

            type_mismatches.append({

                "column": field.name,

                "expected_type":
                    expected_type.simpleString(),

                "actual_type":
                    field.dataType.simpleString()
            })

    errors = []

    if missing_columns:

        errors.append({
            "code": "MISSING_COLUMNS",
            "columns": missing_columns
        })

    if unexpected_columns:

        errors.append({
            "code": "UNEXPECTED_COLUMNS",
            "columns": unexpected_columns
        })

    if duplicate_columns:

        errors.append({
            "code": "DUPLICATE_COLUMNS",
            "columns": duplicate_columns
        })

    if case_collisions:

        errors.append({
            "code": "CASE_INSENSITIVE_COLLISION",
            "columns": case_collisions
        })

    if missing_metadata:

        errors.append({
            "code": "MISSING_METADATA_COLUMNS",
            "columns": missing_metadata
        })

    if type_mismatches:

        errors.append({
            "code": "SOURCE_TYPE_MISMATCH",
            "details": type_mismatches
        })

    return {

        "entity": entity,

        "contract_version":
            contract["contract_version"],

        "expected_column_count":
            len(expected_columns),

        "actual_column_count":
            len(actual_columns),

        "missing_columns": missing_columns,

        "unexpected_columns": unexpected_columns,

        "duplicate_columns": duplicate_columns,

        "case_insensitive_collisions":
            case_collisions,

        "missing_metadata_columns":
            missing_metadata,

        "type_mismatches": type_mismatches,

        "column_order_matches":
            actual_columns == expected_columns,

        "expected_schema_fingerprint":
            generate_schema_fingerprint(
                expected_schema
            ),

        "actual_schema_fingerprint":
            generate_schema_fingerprint(
                actual_schema
            ),

        "errors": errors,

        "is_valid": len(errors) == 0,

        "validation_status":
            "SUCCESS" if not errors else "FAILED"
    }


def enforce_input_schema(source_df, entity):

    report = validate_input_schema(

        source_df,

        entity
    )

    if not report["is_valid"]:

        raise InputSchemaValidationError(
            report
        )

    return report


def build_typed_conversion_projection(
    source_df,
    entity
):

    # Reject structurally incompatible input.

    enforce_input_schema(
        source_df,
        entity
    )

    contract = get_schema_contract(entity)

    target_schema = contract["target_schema"]

    conversion_columns = contract[
        "conversion_columns"
    ]


    # -----------------------------------------------------
    # Preserve the original Bronze record.
    # -----------------------------------------------------

    raw_record_expression = F.struct(*[

        F.col(column_name).alias(column_name)

        for column_name in source_df.columns

    ]).alias("_raw_record")


    # -----------------------------------------------------
    # Build registered conversion results.
    # -----------------------------------------------------

    conversion_expressions = []

    for column_name in conversion_columns:

        result = dispatch_entity_conversion(
            entity,
            column_name
        )

        conversion_expressions.append(

            build_conversion_result_struct(
                result
            ).alias(column_name)
        )


    # -----------------------------------------------------
    # Evaluate conversions against original source fields.
    # -----------------------------------------------------

    intermediate_df = source_df.select(

        raw_record_expression,

        F.struct(
            *conversion_expressions
        ).alias("_conversion")
    )


    # -----------------------------------------------------
    # Construct the typed record in Silver schema order.
    # -----------------------------------------------------

    typed_expressions = []

    for field in target_schema.fields:

        column_name = field.name

        if column_name in conversion_columns:

            expression = F.col(
                f"_conversion.{column_name}.value"
            )

        else:

            # Preserve fields that require no conversion.

            expression = F.col(
                f"_raw_record.{column_name}"
            )

        typed_expressions.append(

            expression.alias(column_name)
        )


    # -----------------------------------------------------
    # Return one structured record per Bronze record.
    # -----------------------------------------------------

    return intermediate_df.select(

        F.col("_raw_record"),

        F.struct(
            *typed_expressions
        ).alias("_typed_record"),

        F.col("_conversion")
    )


def extract_typed_records(projected_df):

    return projected_df.select(
        "_typed_record.*"
    )


def extract_raw_records(projected_df):

    return projected_df.select(
        "_raw_record.*"
    )


def get_required_target_fields(entity):

    target_schema = get_silver_schema(entity)

    return [

        field.name

        for field in target_schema.fields

        if not field.nullable
    ]


def get_optional_target_fields(entity):

    target_schema = get_silver_schema(entity)

    return [

        field.name

        for field in target_schema.fields

        if field.nullable
    ]


def build_required_field_violations(entity):

    required_fields = get_required_target_fields(
        entity
    )

    violation_expressions = []

    for column_name in required_fields:

        violation = F.when(

            F.col(
                f"_typed_record.{column_name}"
            ).isNull(),

            F.struct(

                F.lit(column_name).alias(
                    "column_name"
                ),

                F.lit(
                    "REQUIRED_FIELD_NULL"
                ).alias("error_code"),

                F.lit(

                    f"Required field "
                    f"'{column_name}' cannot be NULL"

                ).alias("error_message"),

                F.lit(

                    column_name in METADATA_COLUMNS

                ).alias("is_metadata")
            )
        )

        violation_expressions.append(
            violation
        )

    return F.filter(

        F.array(*violation_expressions),

        lambda violation: violation.isNotNull()
    )


def add_required_field_validation(
    projected_df,
    entity
):

    if "_required_validation" in projected_df.columns:

        raise ValueError(
            "Required field validation already exists"
        )

    violations = build_required_field_violations(
        entity
    )

    return projected_df.withColumn(

        "_required_validation",

        F.struct(

            (
                F.size(violations) == 0
            ).alias("is_valid"),

            F.size(
                violations
            ).alias("violation_count"),

            violations.alias("violations")
        )
    )


def build_schema_error(
    column_name,
    error_category,
    error_code,
    error_message,
    is_metadata=False
):

    return F.struct(
        column_name.alias("column_name"),
        error_category.alias("error_category"),
        error_code.alias("error_code"),
        error_message.alias("error_message"),
        is_metadata.alias("is_metadata")
        if not isinstance(is_metadata, bool)
        else F.lit(is_metadata).alias("is_metadata")
    )


def build_conversion_errors(entity):

    conversion_columns = get_conversion_columns(entity)

    expressions = []

    for column_name in conversion_columns:

        invalid_flag = F.col(
            f"_conversion.{column_name}.is_invalid"
        )

        error_code = F.coalesce(
            F.col(
                f"_conversion.{column_name}.error_code"
            ),
            F.lit("UNKNOWN_CONVERSION_ERROR")
        )

        expressions.append(
            F.when(
                invalid_flag,
                build_schema_error(
                    F.lit(column_name),
                    F.lit("CONVERSION"),
                    error_code,
                    F.concat(
                        F.lit(
                            f"Conversion failed for "
                            f"'{column_name}': "
                        ),
                        error_code
                    ),
                    False
                )
            )
        )

    if not expressions:

        return F.array().cast(
            T.ArrayType(SCHEMA_ERROR_TYPE)
        )

    return F.filter(
        F.array(*expressions),
        lambda error: error.isNotNull()
    )


def build_required_field_errors(
    conversion_errors
):

    required_violations = F.col(
        "_required_validation.violations"
    )

    conversion_error_columns = F.transform(
        conversion_errors,
        lambda error: error["column_name"]
    )

    # Suppress required NULL errors caused by
    # an already identified conversion failure.

    independent_violations = F.filter(
        required_violations,
        lambda violation: ~F.array_contains(
            conversion_error_columns,
            violation["column_name"]
        )
    )

    return F.transform(
        independent_violations,
        lambda violation: build_schema_error(
            violation["column_name"],
            F.lit("REQUIRED_FIELD"),
            violation["error_code"],
            violation["error_message"],
            violation["is_metadata"]
        )
    )


def add_structured_error_collection(
    validated_df,
    entity
):

    required_components = {
        "_raw_record",
        "_typed_record",
        "_conversion",
        "_required_validation"
    }

    missing_components = (
        required_components
        - set(validated_df.columns)
    )

    if missing_components:

        raise ValueError(
            "Missing validation components: "
            f"{sorted(missing_components)}"
        )

    if "_schema_validation" in validated_df.columns:

        raise ValueError(
            "Schema validation already exists"
        )

    conversion_errors = build_conversion_errors(
        entity
    )

    required_errors = build_required_field_errors(
        conversion_errors
    )

    all_errors = F.concat(
        conversion_errors,
        required_errors
    )

    return validated_df.withColumn(
        "_schema_validation",
        F.struct(
            (F.size(all_errors) == 0).alias(
                "is_valid"
            ),
            F.size(all_errors).alias(
                "error_count"
            ),
            F.size(conversion_errors).alias(
                "conversion_error_count"
            ),
            F.size(required_errors).alias(
                "required_field_error_count"
            ),
            all_errors.alias("errors")
        )
    )


def build_error_annotated_projection(
    source_df,
    entity
):

    projected_df = build_typed_conversion_projection(
        source_df,
        entity
    )

    required_validated_df = (
        add_required_field_validation(
            projected_df,
            entity
        )
    )

    return add_structured_error_collection(
        required_validated_df,
        entity
    )


def separate_schema_records(
    annotated_df,
    entity
):

    target_schema = get_silver_schema(entity)

    required_components = {
        "_raw_record",
        "_typed_record",
        "_conversion",
        "_required_validation",
        "_schema_validation"
    }

    missing_components = (
        required_components
        - set(annotated_df.columns)
    )

    if missing_components:

        raise ValueError(
            "Missing separation components: "
            f"{sorted(missing_components)}"
        )

    validation_status = F.col(
        "_schema_validation.is_valid"
    )

    # Fail fast if validation status is missing.

    if annotated_df.filter(
        validation_status.isNull()
    ).limit(1).count() > 0:

        raise ValueError(
            "NULL schema validation status detected"
        )

    # Preserve annotated valid records for reconciliation.

    valid_annotated_df = annotated_df.filter(
        validation_status == True
    )

    # Extract only the typed Silver columns.

    valid_df = valid_annotated_df.select(
        *[
            F.col(
                f"_typed_record.{field.name}"
            ).alias(field.name)

            for field in target_schema.fields
        ]
    )

    # Preserve complete rejection diagnostics.

    rejected_df = annotated_df.filter(
        validation_status == False
    )

    return {
        "entity": entity,
        "valid_df": valid_df,
        "rejected_df": rejected_df,
        "valid_annotated_df": valid_annotated_df
    }


def build_separated_schema_projection(
    source_df,
    entity
):

    annotated_df = build_error_annotated_projection(
        source_df,
        entity
    )

    result = separate_schema_records(
        annotated_df,
        entity
    )

    result["annotated_df"] = annotated_df

    return result


def reconcile_separated_records(
    annotated_df,
    valid_annotated_df,
    rejected_df
):

    reconstructed_df = (
        valid_annotated_df.unionByName(
            rejected_df
        )
    )

    missing_records = annotated_df.exceptAll(
        reconstructed_df
    ).count()

    additional_records = reconstructed_df.exceptAll(
        annotated_df
    ).count()

    return {
        "missing_records": missing_records,
        "additional_records": additional_records,
        "records_preserved": (
            missing_records == 0
            and additional_records == 0
        )
    }


def validate_target_schema(
    target_df,
    entity
):

    contract = get_schema_contract(entity)

    expected_schema = contract["target_schema"]

    expected_columns = expected_schema.fieldNames()

    actual_columns = target_df.columns

    expected_column_set = set(expected_columns)

    actual_column_set = set(actual_columns)

    errors = []


    # -----------------------------------------------------
    # Missing and unexpected columns
    # -----------------------------------------------------

    missing_columns = sorted(
        expected_column_set - actual_column_set
    )

    unexpected_columns = sorted(
        actual_column_set - expected_column_set
    )

    if missing_columns:

        errors.append({
            "error_code": "MISSING_TARGET_COLUMNS",
            "columns": missing_columns
        })

    if unexpected_columns:

        errors.append({
            "error_code": "UNEXPECTED_TARGET_COLUMNS",
            "columns": unexpected_columns
        })


    # -----------------------------------------------------
    # Duplicate columns
    # -----------------------------------------------------

    duplicate_columns = sorted([
        column_name

        for column_name, count in
        Counter(actual_columns).items()

        if count > 1
    ])

    if duplicate_columns:

        errors.append({
            "error_code": "DUPLICATE_TARGET_COLUMNS",
            "columns": duplicate_columns
        })


    # -----------------------------------------------------
    # Case-insensitive collisions
    # -----------------------------------------------------

    case_groups = {}

    for column_name in actual_columns:

        case_groups.setdefault(
            column_name.casefold(),
            []
        ).append(column_name)

    case_collisions = sorted([
        sorted(set(columns))

        for columns in case_groups.values()

        if len(set(columns)) > 1
    ])

    if case_collisions:

        errors.append({
            "error_code": "TARGET_CASE_COLLISION",
            "columns": case_collisions
        })


    # -----------------------------------------------------
    # Metadata presence
    # -----------------------------------------------------

    missing_metadata_columns = sorted(
        set(METADATA_COLUMNS)
        - actual_column_set
    )

    if missing_metadata_columns:

        errors.append({
            "error_code": "MISSING_TARGET_METADATA",
            "columns": missing_metadata_columns
        })


    # -----------------------------------------------------
    # Target column ordering
    # -----------------------------------------------------

    column_order_matches = (
        actual_columns == expected_columns
    )

    if not column_order_matches:

        errors.append({
            "error_code": "TARGET_COLUMN_ORDER_MISMATCH",
            "expected_columns": expected_columns,
            "actual_columns": actual_columns
        })


    # -----------------------------------------------------
    # Exact target data types
    # -----------------------------------------------------

    type_mismatches = []

    physical_nullability_differences = []

    actual_fields = {
        field.name: field

        for field in target_df.schema.fields
    }

    for expected_field in expected_schema.fields:

        column_name = expected_field.name

        if column_name not in actual_fields:

            continue

        actual_field = actual_fields[column_name]

        if actual_field.dataType != expected_field.dataType:

            type_mismatches.append({
                "column_name": column_name,

                "expected_type":
                    expected_field.dataType.simpleString(),

                "actual_type":
                    actual_field.dataType.simpleString()
            })

        if actual_field.nullable != expected_field.nullable:

            physical_nullability_differences.append({
                "column_name": column_name,

                "expected_nullable":
                    expected_field.nullable,

                "actual_nullable":
                    actual_field.nullable
            })

    if type_mismatches:

        errors.append({
            "error_code": "TARGET_TYPE_MISMATCH",
            "details": type_mismatches
        })


    # -----------------------------------------------------
    # Record-level nullability validation
    #
    # Execute only when structural validation succeeds.
    # -----------------------------------------------------

    structural_validation_passed = len(errors) == 0

    record_count = None

    required_null_counts = {}

    optional_null_counts = {}

    required_null_violations = None

    records_with_required_nulls = None

    required_values_validated = None

    optional_values_validated = None

    value_validation_executed = False

    required_fields = get_required_target_fields(entity)

    optional_fields = get_optional_target_fields(entity)

    if structural_validation_passed:

        required_null_condition = F.lit(False)

        for column_name in required_fields:

            required_null_condition = (
                required_null_condition
                | F.col(column_name).isNull()
            )

        aggregation_expressions = [

            F.count("*").alias("_record_count"),

            F.count(
                F.when(required_null_condition, 1)
            ).alias("_records_with_required_nulls")
        ]

        for field in expected_schema.fields:

            aggregation_expressions.append(

                F.count(
                    F.when(
                        F.col(field.name).isNull(),
                        1
                    )
                ).alias(field.name)
            )

        metrics = target_df.agg(
            *aggregation_expressions
        ).first().asDict()

        record_count = metrics["_record_count"]

        records_with_required_nulls = metrics[
            "_records_with_required_nulls"
        ]

        required_null_counts = {
            column_name: metrics[column_name]

            for column_name in required_fields
        }

        optional_null_counts = {
            column_name: metrics[column_name]

            for column_name in optional_fields
        }

        required_null_violations = sum(
            required_null_counts.values()
        )

        required_values_validated = (
            record_count * len(required_fields)
        )

        optional_values_validated = (
            record_count * len(optional_fields)
        )

        value_validation_executed = True

        if required_null_violations > 0:

            errors.append({
                "error_code": "TARGET_REQUIRED_FIELD_NULL",

                "column_null_counts": {
                    column_name: count

                    for column_name, count in
                    required_null_counts.items()

                    if count > 0
                },

                "total_violations":
                    required_null_violations,

                "affected_records":
                    records_with_required_nulls
            })


    # -----------------------------------------------------
    # Final validation report
    # -----------------------------------------------------

    is_valid = len(errors) == 0

    return {
        "entity": entity,

        "contract_version":
            contract["contract_version"],

        "target_table":
            contract["target_table"],

        "expected_column_count":
            len(expected_columns),

        "actual_column_count":
            len(actual_columns),

        "missing_columns":
            missing_columns,

        "unexpected_columns":
            unexpected_columns,

        "duplicate_columns":
            duplicate_columns,

        "case_insensitive_collisions":
            case_collisions,

        "missing_metadata_columns":
            missing_metadata_columns,

        "column_order_matches":
            column_order_matches,

        "type_mismatches":
            type_mismatches,

        "physical_nullability_differences":
            physical_nullability_differences,

        "structural_validation_passed":
            structural_validation_passed,

        "value_validation_executed":
            value_validation_executed,

        "record_count":
            record_count,

        "required_field_count":
            len(required_fields),

        "optional_field_count":
            len(optional_fields),

        "required_null_counts":
            required_null_counts,

        "optional_null_counts":
            optional_null_counts,

        "required_null_violations":
            required_null_violations,

        "records_with_required_nulls":
            records_with_required_nulls,

        "required_values_validated":
            required_values_validated,

        "optional_values_validated":
            optional_values_validated,

        "expected_schema_fingerprint":
            generate_schema_fingerprint(
                expected_schema
            ),

        "actual_schema_fingerprint":
            generate_schema_fingerprint(
                target_df.schema
            ),

        "errors": errors,

        "is_valid": is_valid,

        "validation_status":
            "SUCCESS" if is_valid else "FAILED"
    }


def enforce_target_schema(
    target_df,
    entity
):

    report = validate_target_schema(
        target_df,
        entity
    )

    if not report["is_valid"]:

        raise TargetSchemaValidationError(
            report
        )

    return report


def calculate_schema_enforcement_metrics(
    annotated_df
):

    validation = F.col("_schema_validation")

    metrics = annotated_df.agg(

        F.count("*").alias(
            "input_records"
        ),

        F.count(
            F.when(
                validation["is_valid"] == True,
                1
            )
        ).alias("valid_records"),

        F.count(
            F.when(
                validation["is_valid"] == False,
                1
            )
        ).alias("rejected_records"),

        F.count(
            F.when(
                validation["is_valid"].isNull(),
                1
            )
        ).alias("unknown_status_records"),

        F.coalesce(
            F.sum(validation["error_count"]),
            F.lit(0)
        ).alias("total_errors"),

        F.coalesce(
            F.sum(
                validation["conversion_error_count"]
            ),
            F.lit(0)
        ).alias("conversion_errors"),

        F.coalesce(
            F.sum(
                validation["required_field_error_count"]
            ),
            F.lit(0)
        ).alias("required_field_errors")

    ).first().asDict()

    input_records = metrics["input_records"]

    metrics["acceptance_rate"] = (

        round(
            metrics["valid_records"]
            / input_records * 100,
            4
        )

        if input_records > 0

        else None
    )

    metrics["rejection_rate"] = (

        round(
            metrics["rejected_records"]
            / input_records * 100,
            4
        )

        if input_records > 0

        else None
    )

    return metrics


def reconcile_schema_enforcement_metrics(
    metrics,
    target_report,
    rejected_count
):

    checks = {

        "record_counts_reconciled": (

            metrics["input_records"]

            == metrics["valid_records"]

            + metrics["rejected_records"]
        ),

        "no_unknown_validation_status": (

            metrics["unknown_status_records"] == 0
        ),

        "error_categories_reconciled": (

            metrics["total_errors"]

            == metrics["conversion_errors"]

            + metrics["required_field_errors"]
        ),

        "target_records_reconciled": (

            target_report["record_count"]

            == metrics["valid_records"]
        ),

        "rejected_records_reconciled": (

            rejected_count

            == metrics["rejected_records"]
        ),

        "rejected_records_have_errors": (

            metrics["total_errors"]

            >= metrics["rejected_records"]
        ),

        "target_schema_valid": (

            target_report["is_valid"] is True
        )
    }

    failed_checks = [

        name

        for name, passed in checks.items()

        if not passed
    ]

    return {
        "checks": checks,
        "total_checks": len(checks),
        "passed_checks": sum(checks.values()),
        "failed_checks": failed_checks,
        "is_reconciled": not failed_checks
    }


def determine_schema_enforcement_status(
    metrics
):

    if metrics["input_records"] == 0:

        return "EMPTY_INPUT"

    if metrics["rejected_records"] == 0:

        return "SUCCESS"

    if metrics["valid_records"] == 0:

        return "ALL_RECORDS_REJECTED"

    return "SUCCESS_WITH_REJECTIONS"


def summarize_schema_rejection_errors(
    rejected_df
):

    error_df = rejected_df.select(

        F.explode(
            "_schema_validation.errors"
        ).alias("error")
    )

    summary_df = error_df.select(

        F.col(
            "error.column_name"
        ).alias("column_name"),

        F.col(
            "error.error_category"
        ).alias("error_category"),

        F.col(
            "error.error_code"
        ).alias("error_code"),

        F.col(
            "error.is_metadata"
        ).alias("is_metadata")

    ).groupBy(

        "column_name",
        "error_category",
        "error_code",
        "is_metadata"

    ).agg(

        F.count("*").alias("error_count")

    ).orderBy(

        F.desc("error_count"),
        "column_name",
        "error_category",
        "error_code"
    )

    return [
        row.asDict()
        for row in summary_df.collect()
    ]


def enforce_silver_schema(
    source_df,
    entity
):

    execution_id = str(uuid4())

    started_at = datetime.now(
        timezone.utc
    )

    started_counter = perf_counter()

    current_stage = "CONTRACT_LOOKUP"

    completed_stages = []

    try:

        # -------------------------------------------------
        # 1. Retrieve the registered contract.
        # -------------------------------------------------

        contract = get_schema_contract(entity)

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # 2. Validate input structure.
        # -------------------------------------------------

        current_stage = "INPUT_SCHEMA_VALIDATION"

        input_report = enforce_input_schema(
            source_df,
            entity
        )

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # 3. Apply registered type conversions.
        # -------------------------------------------------

        current_stage = "TYPE_CONVERSION"

        projected_df = (
            build_typed_conversion_projection(
                source_df,
                entity
            )
        )

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # 4. Validate required field values.
        # -------------------------------------------------

        current_stage = "REQUIRED_FIELD_VALIDATION"

        required_validated_df = (
            add_required_field_validation(
                projected_df,
                entity
            )
        )

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # 5. Collect all independent schema errors.
        # -------------------------------------------------

        current_stage = "ERROR_COLLECTION"

        annotated_df = (
            add_structured_error_collection(
                required_validated_df,
                entity
            )
        )

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # 6. Separate valid and rejected records.
        # -------------------------------------------------

        current_stage = "RECORD_SEPARATION"

        separation_result = separate_schema_records(
            annotated_df,
            entity
        )

        valid_df = separation_result["valid_df"]

        rejected_df = separation_result[
            "rejected_df"
        ]

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # 7. Validate the final target schema.
        # -------------------------------------------------

        current_stage = "TARGET_SCHEMA_VALIDATION"

        target_report = enforce_target_schema(
            valid_df,
            entity
        )

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # 8. Calculate execution metrics.
        # -------------------------------------------------

        current_stage = "METRICS_CALCULATION"

        metrics = calculate_schema_enforcement_metrics(
            annotated_df
        )

        rejected_count = rejected_df.count()

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # 9. Reconcile all record counts.
        # -------------------------------------------------

        current_stage = "RECONCILIATION"

        reconciliation = (
            reconcile_schema_enforcement_metrics(
                metrics,
                target_report,
                rejected_count
            )
        )

        if not reconciliation["is_reconciled"]:

            raise RuntimeError(
                "Schema enforcement reconciliation "
                f"failed: "
                f"{reconciliation['failed_checks']}"
            )

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # 10. Summarize rejection errors.
        # -------------------------------------------------

        current_stage = "ERROR_SUMMARY"

        error_summary = (

            summarize_schema_rejection_errors(
                rejected_df
            )

            if rejected_count > 0

            else []
        )

        summarized_error_count = sum(

            item["error_count"]

            for item in error_summary
        )

        if summarized_error_count != metrics["total_errors"]:

            raise RuntimeError(
                "Rejection error summary mismatch"
            )

        completed_stages.append(
            current_stage
        )


        # -------------------------------------------------
        # Final execution status.
        # -------------------------------------------------

        execution_status = (
            determine_schema_enforcement_status(
                metrics
            )
        )

        completed_at = datetime.now(
            timezone.utc
        )

        duration_seconds = round(

            perf_counter() - started_counter,

            4
        )


        # -------------------------------------------------
        # Generate serializable execution report.
        # -------------------------------------------------

        execution_report = {

            "execution_id": execution_id,

            "engine_version":
                SCHEMA_ENFORCEMENT_ENGINE_VERSION,

            "project": PROJECT_NAME,

            "environment": ENVIRONMENT,

            "entity": entity,

            "contract_version":
                contract["contract_version"],

            "source_table":
                contract["source_table"],

            "target_table":
                contract["target_table"],

            "quarantine_table":
                contract["quarantine_table"],

            "started_at":
                started_at.isoformat(),

            "completed_at":
                completed_at.isoformat(),

            "duration_seconds":
                duration_seconds,

            "execution_status":
                execution_status,

            "completed_stages":
                completed_stages,

            "metrics":
                metrics,

            "input_schema_report":
                input_report,

            "target_schema_report":
                target_report,

            "reconciliation":
                reconciliation,

            "error_summary":
                error_summary,

            "physical_data_writes": 0
        }


        # -------------------------------------------------
        # Return DataFrames separately from report.
        # -------------------------------------------------

        return {

            "entity": entity,

            "execution_id": execution_id,

            "execution_status":
                execution_status,

            "valid_df":
                valid_df,

            "rejected_df":
                rejected_df,

            "annotated_df":
                annotated_df,

            "valid_annotated_df":
                separation_result[
                    "valid_annotated_df"
                ],

            "report":
                execution_report
        }


    # -----------------------------------------------------
    # Preserve existing structured validation exceptions.
    # -----------------------------------------------------

    except (
        InputSchemaValidationError,
        TargetSchemaValidationError
    ):

        raise


    # -----------------------------------------------------
    # Wrap unexpected execution failures with stage context.
    # -----------------------------------------------------

    except Exception as error:

        raise SchemaEnforcementExecutionError(
            entity,
            execution_id,
            current_stage,
            error
        ) from error
