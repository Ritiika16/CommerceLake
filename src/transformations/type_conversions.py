"""
CommerceLake - Reusable Type Conversion Utilities.

Provides strict, precision-safe schema conversions for
Bronze-to-Silver data processing.

Source:
    notebooks/silver/07_silver_schema_enforcement.ipynb

Schema contract version:
    1.0.0

This module does not execute Spark jobs or write data
during import.
"""

from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.transformations.schema_registry import (
    METADATA_COLUMNS,
    get_schema_contract,
)


# =========================================================
# CONVERSION POLICIES AND PATTERNS
# =========================================================


BOOLEAN_CONVERSION_POLICY = {

    "true_values": ["true", "1"],

    "false_values": ["false", "0"],

    "case_sensitive": False,

    "trim_whitespace": True,

    "preserve_null": True,

    "reject_unknown_values": True
}


INTEGER_CONVERSION_POLICY = {

    "minimum_value": -2147483648,

    "maximum_value": 2147483647,

    "accepted_pattern": r"^[+-]?[0-9]+$",

    "trim_whitespace": True,

    "allow_fractional_values": False,

    "allow_scientific_notation": False,

    "preserve_null": True,

    "reject_overflow": True
}


DECIMAL_CONVERSION_POLICY = {
    "supported_types": [(18, 2), (5, 2)],
    "accepted_pattern": r"\A[+-]?[0-9]+(?:\.[0-9]+)?\z",
    "trim_whitespace": True,
    "allow_trailing_fractional_zeros": True,
    "allow_scientific_notation": False,
    "allow_thousands_separator": False,
    "allow_silent_rounding": False,
    "reject_overflow": True,
    "preserve_null": True
}


ISO_TIMESTAMP_PATTERN = (
    r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}"
    r"T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:Z|[+-][0-9]{2}:[0-9]{2})\z"
)


SPACE_TIMESTAMP_PATTERN = (
    r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}"
    r" [0-9]{2}:[0-9]{2}:[0-9]{2}\z"
)


TIMESTAMP_CONVERSION_POLICY = {
    "timezone": "UTC",
    "iso_format": "yyyy-MM-dd'T'HH:mm:ssXXX",
    "space_format": "yyyy-MM-dd HH:mm:ss",
    "allow_iso_timezone": True,
    "allow_space_separator": True,
    "timezone_free_assumption": "UTC",
    "preserve_null": True,
    "reject_invalid_calendar_dates": True,
    "allow_fractional_seconds": False,
    "allow_date_only": False,
    "refund_missing_token": "NaN",
    "refund_missing_statuses": [
        "Completed",
        "Failed",
        "Pending"
    ]
}


# =========================================================
# REUSABLE CONVERSION FUNCTIONS
# =========================================================


def build_conversion_result(
    value,
    is_invalid,
    error_code
):

    return {

        "value": value,

        "is_invalid": is_invalid,

        "error_code": error_code
    }


def safe_boolean_conversion(column):

    normalized_value = F.lower(
        F.trim(column.cast("string"))
    )

    is_true = normalized_value.isin(
        *BOOLEAN_CONVERSION_POLICY["true_values"]
    )

    is_false = normalized_value.isin(
        *BOOLEAN_CONVERSION_POLICY["false_values"]
    )

    is_valid = F.coalesce(
        is_true | is_false,
        F.lit(False)
    )

    converted_value = (

        F.when(
            column.isNull(),
            F.lit(None).cast("boolean")
        )

        .when(
            is_true,
            F.lit(True)
        )

        .when(
            is_false,
            F.lit(False)
        )

        .otherwise(
            F.lit(None).cast("boolean")
        )
    )

    is_invalid = (

        column.isNotNull()

        & ~is_valid
    )

    error_code = (

        F.when(
            column.isNull(),
            F.lit(None).cast("string")
        )

        .when(
            normalized_value == "",
            F.lit("BLANK_BOOLEAN_VALUE")
        )

        .when(
            is_invalid,
            F.lit("INVALID_BOOLEAN_VALUE")
        )

        .otherwise(
            F.lit(None).cast("string")
        )
    )

    return build_conversion_result(

        converted_value,

        is_invalid,

        error_code
    )


def safe_integer_conversion(column):

    normalized_value = F.trim(
        column.cast("string")
    )

    valid_format = F.coalesce(

        normalized_value.rlike(
            INTEGER_CONVERSION_POLICY[
                "accepted_pattern"
            ]
        ),

        F.lit(False)
    )

    candidate_value = normalized_value.try_cast(
        "int"
    )

    is_valid = (

        valid_format

        & candidate_value.isNotNull()
    )

    converted_value = (

        F.when(
            is_valid,
            candidate_value
        )

        .otherwise(
            F.lit(None).cast("int")
        )
    )

    is_invalid = (

        column.isNotNull()

        & ~is_valid
    )

    error_code = (

        F.when(
            column.isNull(),
            F.lit(None).cast("string")
        )

        .when(
            normalized_value == "",
            F.lit("BLANK_INTEGER_VALUE")
        )

        .when(
            ~valid_format,
            F.lit("INVALID_INTEGER_FORMAT")
        )

        .when(
            candidate_value.isNull(),
            F.lit("INTEGER_OVERFLOW")
        )

        .otherwise(
            F.lit(None).cast("string")
        )
    )

    return build_conversion_result(

        converted_value,

        is_invalid,

        error_code
    )


def safe_decimal_conversion(column, target_type):

    if not isinstance(target_type, T.DecimalType):
        raise TypeError("Target type must be DecimalType")

    precision = target_type.precision
    scale = target_type.scale

    if (precision, scale) not in (
        DECIMAL_CONVERSION_POLICY["supported_types"]
    ):
        raise ValueError(
            f"Unsupported decimal type: "
            f"{target_type.simpleString()}"
        )

    normalized_value = F.trim(
        column.cast("string")
    )

    valid_format = F.coalesce(
        normalized_value.rlike(
            DECIMAL_CONVERSION_POLICY[
                "accepted_pattern"
            ]
        ),
        F.lit(False)
    )

    # Extract digits after the decimal point.

    fractional_digits = F.regexp_extract(
        normalized_value,
        r"\.([0-9]+)\z",
        1
    )

    # Remove insignificant trailing zeros.
    # Example: 4500 becomes 45.

    significant_fraction = F.regexp_replace(
        fractional_digits,
        r"0+\z",
        ""
    )

    precision_loss = F.coalesce(
        F.length(significant_fraction) > scale,
        F.lit(False)
    )

    # Extract integer digits and remove leading zeros.

    integer_digits = F.regexp_extract(
        normalized_value,
        r"\A[+-]?([0-9]+)",
        1
    )

    significant_integer = F.regexp_replace(
        integer_digits,
        r"\A0+",
        ""
    )

    integer_overflow = F.coalesce(
        F.length(significant_integer)
        > (precision - scale),
        F.lit(False)
    )

    candidate_value = normalized_value.try_cast(
        target_type.simpleString()
    )

    is_valid = (
        valid_format
        & ~precision_loss
        & ~integer_overflow
        & candidate_value.isNotNull()
    )

    converted_value = (
        F.when(
            is_valid,
            candidate_value
        )
        .otherwise(
            F.lit(None).cast(target_type)
        )
    )

    is_invalid = (
        column.isNotNull()
        & ~is_valid
    )

    error_code = (
        F.when(
            column.isNull(),
            F.lit(None).cast("string")
        )
        .when(
            normalized_value == "",
            F.lit("BLANK_DECIMAL_VALUE")
        )
        .when(
            ~valid_format,
            F.lit("INVALID_DECIMAL_FORMAT")
        )
        .when(
            precision_loss,
            F.lit("DECIMAL_PRECISION_LOSS")
        )
        .when(
            integer_overflow
            | candidate_value.isNull(),
            F.lit("DECIMAL_OVERFLOW")
        )
        .otherwise(
            F.lit(None).cast("string")
        )
    )

    return build_conversion_result(
        converted_value,
        is_invalid,
        error_code
    )


def safe_timestamp_conversion(
    column,
    missing_value_condition=None
):

    normalized_value = F.trim(
        column.cast("string")
    )

    if missing_value_condition is None:

        missing_value_condition = F.lit(False)

    allowed_missing = F.coalesce(
        missing_value_condition,
        F.lit(False)
    )

    is_iso_format = F.coalesce(

        normalized_value.rlike(
            ISO_TIMESTAMP_PATTERN
        ),

        F.lit(False)
    )

    is_space_format = F.coalesce(

        normalized_value.rlike(
            SPACE_TIMESTAMP_PATTERN
        ),

        F.lit(False)
    )

    valid_format = (
        is_iso_format | is_space_format
    )

    # Explicit parsing patterns.
    # try_to_timestamp returns NULL on invalid input.

    iso_candidate = F.try_to_timestamp(

        normalized_value,

        F.lit(
            TIMESTAMP_CONVERSION_POLICY[
                "iso_format"
            ]
        )
    )

    space_candidate = F.try_to_timestamp(

        normalized_value,

        F.lit(
            TIMESTAMP_CONVERSION_POLICY[
                "space_format"
            ]
        )
    )

    candidate_value = (

        F.when(
            is_iso_format,
            iso_candidate
        )

        .when(
            is_space_format,
            space_candidate
        )

        .otherwise(
            F.lit(None).cast("timestamp")
        )
    )

    is_valid = (

        valid_format

        & candidate_value.isNotNull()
    )

    converted_value = (

        F.when(

            column.isNull() | allowed_missing,

            F.lit(None).cast("timestamp")
        )

        .when(
            is_valid,
            candidate_value
        )

        .otherwise(
            F.lit(None).cast("timestamp")
        )
    )

    is_invalid = (

        column.isNotNull()

        & ~allowed_missing

        & ~is_valid
    )

    error_code = (

        F.when(

            column.isNull() | allowed_missing,

            F.lit(None).cast("string")
        )

        .when(
            normalized_value == "",
            F.lit("BLANK_TIMESTAMP_VALUE")
        )

        .when(
            ~valid_format,
            F.lit("INVALID_TIMESTAMP_FORMAT")
        )

        .when(
            candidate_value.isNull(),
            F.lit("INVALID_TIMESTAMP_VALUE")
        )

        .otherwise(
            F.lit(None).cast("string")
        )
    )

    return build_conversion_result(

        converted_value,

        is_invalid,

        error_code
    )


def resolve_conversion_route(target_type):

    if isinstance(target_type, T.BooleanType):
        return "BOOLEAN"

    if isinstance(target_type, T.IntegerType):
        return "INTEGER"

    if isinstance(target_type, T.DecimalType):
        return "DECIMAL"

    if isinstance(target_type, T.TimestampType):
        return "TIMESTAMP"

    raise TypeError(
        "Unsupported conversion target: "
        + target_type.simpleString()
    )


def strict_refund_missing_value_condition(
    refund_date,
    refund_amount,
    payment_status
):

    amount_result = safe_decimal_conversion(
        refund_amount,
        T.DecimalType(18, 2)
    )

    valid_zero_amount = (

        (~amount_result["is_invalid"])

        & amount_result["value"].isNotNull()

        & (
            amount_result["value"]
            == F.lit(0)
        )
    )

    valid_payment_status = payment_status.isin(
        "Completed",
        "Failed",
        "Pending"
    )

    return F.coalesce(

        (refund_date == F.lit("NaN"))

        & valid_zero_amount

        & valid_payment_status,

        F.lit(False)
    )


def dispatch_safe_conversion(
    column,
    target_type,
    missing_value_condition=None
):

    route = resolve_conversion_route(
        target_type
    )

    if (
        missing_value_condition is not None
        and route != "TIMESTAMP"
    ):

        raise ValueError(
            "Missing value conditions are supported "
            "only for timestamp conversions."
        )

    if route == "BOOLEAN":

        result = safe_boolean_conversion(
            column
        )

    elif route == "INTEGER":

        result = safe_integer_conversion(
            column
        )

    elif route == "DECIMAL":

        result = safe_decimal_conversion(
            column,
            target_type
        )

    elif route == "TIMESTAMP":

        result = safe_timestamp_conversion(
            column,
            missing_value_condition
        )

    else:

        raise TypeError(
            f"Unsupported conversion route: {route}"
        )

    expected_keys = {
        "value",
        "is_invalid",
        "error_code"
    }

    if not isinstance(result, dict):

        raise TypeError(
            "Conversion result must be a dictionary."
        )

    if not expected_keys.issubset(result):

        raise ValueError(
            "Conversion result is missing required keys."
        )

    return {

        "value": result["value"],

        "is_invalid": result["is_invalid"],

        "error_code": result["error_code"]
    }


def dispatch_entity_conversion(
    entity,
    column_name
):

    contract = get_schema_contract(
        entity
    )

    if column_name in METADATA_COLUMNS:

        raise ValueError(
            f"Metadata conversion prohibited: "
            f"{column_name}"
        )

    if column_name not in contract[
        "conversion_columns"
    ]:

        raise ValueError(
            f"No conversion registered for "
            f"{entity}.{column_name}"
        )

    target_type = contract[
        "conversion_columns"
    ][column_name]

    source_column = F.col(column_name)

    missing_value_condition = None

    if (
        entity == "payments"
        and column_name == "refund_date"
    ):

        missing_value_condition = (
            strict_refund_missing_value_condition(

                F.col("refund_date"),

                F.col("refund_amount"),

                F.col("payment_status")
            )
        )

    return dispatch_safe_conversion(

        column=source_column,

        target_type=target_type,

        missing_value_condition=(
            missing_value_condition
        )
    )


def build_conversion_result_struct(
    conversion_result
):

    return F.struct(

        conversion_result["value"]
        .alias("value"),

        conversion_result["is_invalid"]
        .alias("is_invalid"),

        conversion_result["error_code"]
        .alias("error_code")
    )
