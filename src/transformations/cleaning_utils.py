"""
CommerceLake reusable data cleaning utilities.

Provides native Spark expressions for text, contact,
currency and categorical normalization, together with
schema-aware cleaning dispatch and projection.

Cleaning transformations do not perform physical
database writes.
"""

from copy import deepcopy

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


US_COUNTRY_ALIASES = (
    "usa",
    "us",
    "u.s.",
    "u.s.a.",
    "united states",
    "united states of america"
)

PHONE_EXTENSION_PATTERN = (
    r"(?i)(?:;ext=|ext\.?|x|#)\s*([0-9]+)\s*$"
)

US_PHONE_BASE_PATTERN = (
    r"^(?:\+?1[ .-]?)?"
    r"(?:\([0-9]{3}\)|[0-9]{3})"
    r"[ .-]?[0-9]{3}[ .-]?[0-9]{4}$"
)


def resolve_cleaning_column(column):
    """
    Accept a column name or PySpark Column expression.
    """

    if isinstance(column, str):

        if not column.strip():
            raise ValueError(
                "Column name cannot be empty"
            )

        return F.col(column)

    if isinstance(column, Column):
        return column

    raise TypeError(
        "Expected a column name or PySpark Column"
    )


def normalize_whitespace(column):
    """
    Collapse whitespace sequences into a single space
    and remove leading and trailing whitespace.

    Preserve null values and original letter case.
    """

    source = resolve_cleaning_column(column)

    return F.trim(
        F.regexp_replace(
            source,
            r"(?U)\s+",
            " "
        )
    )


def is_optional_missing_text(column):
    """
    Detect null values and approved missing markers.
    """

    source = resolve_cleaning_column(column)

    normalized = normalize_whitespace(source)

    return (
        source.isNull()
        | F.lower(normalized).isin(
            *OPTIONAL_TEXT_MISSING_MARKERS
        )
    )


def normalize_required_text(column):
    """
    Normalize required text without introducing nulls
    or converting whitespace-only values into blanks.

    Existing invalid values remain available for
    downstream data quality validation.
    """

    source = resolve_cleaning_column(column)

    normalized = normalize_whitespace(source)

    return (
        F.when(
            source.isNull(),
            source
        )
        .when(
            F.length(normalized) == 0,
            source
        )
        .otherwise(normalized)
    )


def normalize_optional_text(column):
    """
    Normalize optional text and convert approved
    missing-value markers into typed null values.
    """

    source = resolve_cleaning_column(column)

    normalized = normalize_whitespace(source)

    return (
        F.when(
            is_optional_missing_text(source),
            F.lit(None).cast("string")
        )
        .otherwise(normalized)
    )


def normalize_email(column):
    """
    Normalize optional email addresses.

    - Remove surrounding whitespace.
    - Convert approved missing markers to null.
    - Preserve the local part.
    - Lowercase the domain.
    - Preserve malformed values for quality validation.
    """

    source = resolve_cleaning_column(column)

    trimmed = F.regexp_replace(
        source,
        r"(?U)^\s+|\s+$",
        ""
    )

    email_pattern = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"

    local_part = F.regexp_extract(
        trimmed,
        r"^([^@]+)@",
        1
    )

    domain_part = F.regexp_extract(
        trimmed,
        r"@([^@]+)$",
        1
    )

    return (
        F.when(
            is_optional_missing_text(source),
            F.lit(None).cast("string")
        )
        .when(
            trimmed.rlike(email_pattern),
            F.concat(
                local_part,
                F.lit("@"),
                F.lower(domain_part)
            )
        )
        .otherwise(trimmed)
    )


def normalize_postal_code(column, country_column):
    """
    Normalize optional postal codes.

    - Preserve leading zeros.
    - Convert approved missing markers to null.
    - Standardize supported US ZIP+4 formats.
    - Preserve unsupported formats.
    - Do not apply US-specific formatting to other
      countries.
    """

    source = resolve_cleaning_column(column)

    country = resolve_cleaning_column(
        country_column
    )

    normalized = normalize_optional_text(source)

    normalized_country = F.lower(
        normalize_whitespace(country)
    )

    is_us = normalized_country.isin(
        "usa",
        "us",
        "u.s.",
        "u.s.a.",
        "united states",
        "united states of america"
    )

    zip_plus_four = F.regexp_replace(
        normalized,
        r"^([0-9]{5})[ -]?([0-9]{4})$",
        "$1-$2"
    )

    return (
        F.when(
            normalized.isNull(),
            F.lit(None).cast("string")
        )
        .when(
            is_us
            & normalized.rlike(
                r"^[0-9]{5}[ -]?[0-9]{4}$"
            ),
            zip_plus_four
        )
        .otherwise(normalized)
    )


def normalize_us_phone(column, country_column):
    """
    Normalize supported US phone number formats.

    - Preserve country code.
    - Preserve extension digits and leading zeros.
    - Convert approved missing markers to null.
    - Preserve unsupported phone formats.
    - Preserve non-US phone numbers.
    - Produce idempotent output.
    """

    source = resolve_cleaning_column(column)

    country = resolve_cleaning_column(
        country_column
    )

    normalized = normalize_whitespace(source)

    normalized_country = F.lower(
        normalize_whitespace(country)
    )

    is_us = normalized_country.isin(
        *US_COUNTRY_ALIASES
    )

    # Extract extension separately before removing
    # punctuation from the main phone number.

    extension = F.regexp_extract(
        normalized,
        PHONE_EXTENSION_PATTERN,
        1
    )

    phone_base = F.trim(
        F.regexp_replace(
            normalized,
            PHONE_EXTENSION_PATTERN,
            ""
        )
    )

    supported_format = phone_base.rlike(
        US_PHONE_BASE_PATTERN
    )

    digits = F.regexp_replace(
        phone_base,
        r"[^0-9]",
        ""
    )

    # Support ten-digit numbers and eleven-digit
    # numbers beginning with country code 1.

    is_ten_digit = (
        F.length(digits) == 10
    )

    is_eleven_digit = (
        (F.length(digits) == 11)
        & digits.startswith("1")
    )

    canonical_base = (
        F.when(
            is_ten_digit,
            F.concat(F.lit("+1"), digits)
        )
        .when(
            is_eleven_digit,
            F.concat(F.lit("+"), digits)
        )
    )

    canonical_phone = (
        F.when(
            F.length(extension) > 0,
            F.concat(
                canonical_base,
                F.lit(";ext="),
                extension
            )
        )
        .otherwise(canonical_base)
    )

    return (
        F.when(
            is_optional_missing_text(source),
            F.lit(None).cast("string")
        )
        .when(
            is_us
            & supported_format
            & (is_ten_digit | is_eleven_digit),
            canonical_phone
        )
        .otherwise(source)
    )


def normalize_currency(column):
    """
    Normalize three-letter currency codes.

    Preserve malformed values for downstream
    data quality validation.
    """

    source = resolve_cleaning_column(column)

    normalized = normalize_whitespace(source)

    return (
        F.when(
            normalized.rlike(r"^[A-Za-z]{3}$"),
            F.upper(normalized)
        )
        .otherwise(source)
    )


def build_category_mapping(column_name):
    """
    Build a case-insensitive mapping containing
    canonical values and explicitly approved aliases.
    """

    if column_name not in CANONICAL_CATEGORY_VALUES:

        raise ValueError(
            f"No category configuration for: "
            f"{column_name}"
        )

    mapping = {
        value.strip().lower(): value
        for value in CANONICAL_CATEGORY_VALUES[
            column_name
        ]
    }

    for alias, target in CATEGORY_ALIASES.get(
        column_name, {}
    ).items():

        if alias in mapping and mapping[alias] != target:

            raise ValueError(
                f"Conflicting category alias: {alias}"
            )

        mapping[alias] = target

    return mapping


def normalize_category(
    column,
    category_name,
    nullable=False
):
    """
    Normalize recognized categorical values.

    - Match values case-insensitively.
    - Normalize whitespace for matching.
    - Apply approved aliases.
    - Preserve unknown values.
    - Handle approved missing markers only for
      optional fields.
    """

    source = resolve_cleaning_column(column)

    normalized = normalize_whitespace(source)

    lookup_key = F.lower(normalized)

    mapping = build_category_mapping(
        category_name
    )

    mapping_expressions = []

    for key, value in mapping.items():

        mapping_expressions.extend([
            F.lit(key),
            F.lit(value)
        ])

    spark_mapping = F.create_map(
        *mapping_expressions
    )

    canonical_value = F.element_at(
        spark_mapping,
        lookup_key
    )

    result = F.coalesce(
        canonical_value,
        source
    )

    if nullable:

        result = (
            F.when(
                is_optional_missing_text(source),
                F.lit(None).cast("string")
            )
            .otherwise(result)
        )

    return result


def validate_cleaning_input_schema(df, entity):
    """
    Validate column names, order and data types
    against the registered Silver schema.

    Physical nullability is not compared because
    Spark expressions may infer different nullable
    properties.
    """

    contract = schema_registry.get_schema_contract(
        entity
    )

    expected_schema = contract["target_schema"]

    expected_columns = [
        field.name
        for field in expected_schema.fields
    ]

    actual_columns = df.columns

    if actual_columns != expected_columns:
        raise ValueError(
            f"Cleaning input column mismatch: {entity}"
        )

    type_mismatches = []

    for actual, expected in zip(
        df.schema.fields,
        expected_schema.fields
    ):

        if actual.dataType != expected.dataType:

            type_mismatches.append({
                "column": expected.name,
                "expected": (
                    expected.dataType.simpleString()
                ),
                "actual": (
                    actual.dataType.simpleString()
                )
            })

    if type_mismatches:

        raise ValueError(
            f"Cleaning input type mismatch: "
            f"{entity}: {type_mismatches}"
        )

    return {
        "entity": entity,
        "column_count": len(actual_columns),
        "column_order_valid": True,
        "data_types_valid": True,
        "schema_valid": True
    }


def dispatch_cleaning_operation(entity, column_name):
    """
    Select the appropriate native Spark expression
    using the registered cleaning operation.
    """

    rule = get_column_cleaning_rule(
        entity,
        column_name
    )

    operation = rule["operation"]

    source = F.col(column_name)

    if operation not in SUPPORTED_CLEANING_OPERATIONS:

        raise ValueError(
            f"Unsupported cleaning operation: "
            f"{operation}"
        )

    if rule["protected"] and operation != "PRESERVE":

        raise ValueError(
            f"Protected column cannot be modified: "
            f"{entity}.{column_name}"
        )

    if operation == "PRESERVE":

        return source

    if operation == "NORMALIZE_TEXT":

        return normalize_required_text(source)

    if operation == "NORMALIZE_OPTIONAL_TEXT":

        if not rule["nullable"]:
            raise ValueError(
                "Optional cleaning requires "
                "a nullable column"
            )

        return normalize_optional_text(source)

    if operation == "NORMALIZE_EMAIL":

        if not rule["nullable"]:
            raise ValueError(
                "Email cleaning requires "
                "a nullable column"
            )

        return normalize_email(source)

    if operation == "NORMALIZE_US_PHONE":

        if not rule["nullable"]:
            raise ValueError(
                "Phone cleaning requires "
                "a nullable column"
            )

        return normalize_us_phone(
            source,
            F.col("country")
        )

    if operation == "NORMALIZE_POSTAL_CODE":

        if not rule["nullable"]:
            raise ValueError(
                "Postal cleaning requires "
                "a nullable column"
            )

        return normalize_postal_code(
            source,
            F.col("country")
        )

    if operation == "NORMALIZE_CURRENCY":

        return normalize_currency(source)

    if operation == "NORMALIZE_CATEGORY":

        return normalize_category(
            source,
            category_name=column_name,
            nullable=rule["nullable"]
        )

    raise ValueError(
        f"Unimplemented cleaning operation: "
        f"{operation}"
    )


def build_cleaning_projection(entity):
    """
    Build cleaning expressions for every registered
    column while preserving original column order.
    """

    contract = get_cleaning_contract(entity)

    return [
        dispatch_cleaning_operation(
            entity,
            column_name
        ).alias(column_name)

        for column_name
        in contract["column_rules"]
    ]


def apply_registered_cleaning(df, entity):
    """
    Apply registered cleaning rules to a typed
    source DataFrame.

    No records are filtered, deleted or deduplicated.
    No physical table writes are performed.
    """

    validate_cleaning_input_schema(
        df,
        entity
    )

    projection = build_cleaning_projection(
        entity
    )

    cleaned_df = df.select(*projection)

    validate_cleaning_input_schema(
        cleaned_df,
        entity
    )

    return cleaned_df
