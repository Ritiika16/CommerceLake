"""Shared CommerceLake quality implementations."""

from pyspark.sql import Column
from collections import Counter
from pyspark.sql import DataFrame
from decimal import Decimal
import pyspark.sql.functions as F
import src.transformations.merge_utils as GATE_MERGE_UTILS
from decimal import InvalidOperation
import pyspark.sql.types as T
from uuid import UUID
from pyspark.sql import Window
from operator import and_
from datetime import datetime
from copy import deepcopy
import hashlib as hashlib
import json as json
import math as math
from operator import or_
import re as re
from functools import reduce
import time as time
from datetime import timedelta
from datetime import timezone
from uuid import uuid4

from .registry import *
from .exceptions import *

def _build_effective_key_components(
    committed_keys_df,
    accepted_keys_df,
    key_columns
):

    # Existing keys referenced by accepted updates.

    overlapping_keys_df = (

        accepted_keys_df.join(

            committed_keys_df,

            on=key_columns,

            how="left_semi"
        )
    )

    # Accepted keys not yet present in Silver.

    new_keys_df = (

        accepted_keys_df.join(

            committed_keys_df,

            on=key_columns,

            how="left_anti"
        )
    )

    # Existing keys not touched by accepted candidates.

    unchanged_keys_df = (

        committed_keys_df.join(

            accepted_keys_df,

            on=key_columns,

            how="left_anti"
        )
    )

    # No dropDuplicates() is used.
    # Invalid duplicates must be rejected, not hidden.

    effective_keys_df = (

        committed_keys_df.unionByName(

            new_keys_df
        )
    )

    return {

        "overlapping_keys_df":
            overlapping_keys_df,

        "new_keys_df":
            new_keys_df,

        "unchanged_keys_df":
            unchanged_keys_df,

        "effective_keys_df":
            effective_keys_df
    }

def _build_foreign_key_evaluation_dataframe(
    child_df,
    parent_df,
    child_columns,
    parent_columns,
    relationship_id,
    null_policy
):

    conditions = (
        build_foreign_key_child_conditions(

            child_df,

            child_columns
        )
    )

    null_child_df = child_df.filter(
        conditions["null_key"]
    )

    blank_child_df = child_df.filter(
        conditions["blank_key"]
    )

    valid_child_df = child_df.filter(
        conditions["valid_key"]
    )

    # Project only parent key columns.

    parent_keys_df = parent_df.select(*[

        resolve_parent_key_column(

            parent_df,

            column
        )

        for column in parent_columns
    ])

    child_alias = "fk_child"

    parent_alias = "fk_parent"

    join_condition = (
        build_foreign_key_join_condition(

            child_columns,

            parent_columns,

            child_alias,

            parent_alias
        )
    )

    # --------------------------------------------------------
    # Matched child records
    # --------------------------------------------------------

    matched_df = (

        valid_child_df.alias(child_alias)

        .join(

            parent_keys_df.alias(parent_alias),

            join_condition,

            "left_semi"
        )
    )

    # --------------------------------------------------------
    # Orphan child records
    # --------------------------------------------------------

    orphan_df = (

        valid_child_df.alias(child_alias)

        .join(

            parent_keys_df.alias(parent_alias),

            join_condition,

            "left_anti"
        )
    )

    null_outcome, null_reason = (
        FOREIGN_KEY_NULL_POLICY_MAP[
            null_policy
        ]
    )

    matched_results = (
        annotate_foreign_key_outcome(

            matched_df,

            relationship_id,

            "PASS",

            "PARENT_KEY_FOUND"
        )
    )

    orphan_results = (
        annotate_foreign_key_outcome(

            orphan_df,

            relationship_id,

            "FAIL",

            "PARENT_KEY_NOT_FOUND"
        )
    )

    null_results = (
        annotate_foreign_key_outcome(

            null_child_df,

            relationship_id,

            null_outcome,

            null_reason
        )
    )

    blank_results = (
        annotate_foreign_key_outcome(

            blank_child_df,

            relationship_id,

            "FAIL",

            "BLANK_CHILD_KEY"
        )
    )

    return (

        matched_results

        .unionByName(orphan_results)

        .unionByName(null_results)

        .unionByName(blank_results)
    )

def aggregate_gate_record_decisions(results_df):

    return (
        results_df
        .filter(F.col("result_grain") == "RECORD")
        .withColumn(
            "_priority",
            build_gate_priority_expression()
        )
        .groupBy(
            "entity",
            "record_identity"
        )
        .agg(
            F.max("_priority").alias("priority"),

            F.count("*").alias("evaluation_count"),

            F.sort_array(
                F.collect_set(
                    F.when(
                        F.col("outcome").isin(
                            "FAIL", "ERROR"
                        ),
                        F.col("rule_id")
                    )
                )
            ).alias("failed_rule_ids"),

            F.sort_array(
                F.collect_set(
                    F.when(
                        (F.col("outcome") == "FAIL")
                        & (F.col("severity") == "WARNING"),
                        F.col("rule_id")
                    )
                )
            ).alias("warning_rule_ids"),

            F.sort_array(
                F.collect_set(
                    F.when(
                        F.col("outcome").isin(
                            "FAIL", "ERROR"
                        ),
                        F.col("reason_code")
                    )
                )
            ).alias("reason_codes")
        )
        .withColumn(
            "decision",
            build_gate_decision_expression(
                F.col("priority")
            )
        )
        .withColumn(
            "enforcement_applied",
            F.lit(False)
        )
    )

def annotate_foreign_key_outcome(
    df,
    relationship_id,
    outcome,
    reason_code
):

    if outcome not in FOREIGN_KEY_OUTCOMES:

        raise ForeignKeyInputError(
            f"Invalid foreign key outcome: {outcome}"
        )

    if (
        FOREIGN_KEY_REASON_OUTCOME_MAP.get(
            reason_code
        ) != outcome
    ):

        raise ForeignKeyInputError(

            "Foreign key outcome and reason "
            "code mismatch"
        )

    return (

        df.withColumn(

            "_fk_outcome",

            F.lit(outcome)
        )

        .withColumn(

            "_fk_reason_code",

            F.lit(reason_code)
        )

        .withColumn(

            "_fk_relationship_id",

            F.lit(relationship_id)
        )

        .withColumn(

            "_fk_enforcement_applied",

            F.lit(False)
        )
    )

def apply_violation_parent_validation(
    classified_violations_df,
    effective_parents_df,
    classified_records_df
):

    parents = effective_parents_df.select(

        "quarantine_id",

        F.col("entity").alias("_parent_entity")
    )

    blocked_parents = (

        classified_records_df

        .filter(
            F.col("_planned_action") == "CONFLICT"
        )

        .select("quarantine_id")

        .distinct()

        .withColumn(
            "_parent_conflict",
            F.lit(True)
        )
    )

    joined = (

        classified_violations_df

        .join(

            parents,

            on="quarantine_id",

            how="left"
        )

        .join(

            blocked_parents,

            on="quarantine_id",

            how="left"
        )
    )

    reason = (

        F.when(

            F.col("_parent_conflict") == True,

            F.lit("PARENT_RECORD_CONFLICT")
        )

        .when(

            F.col("_parent_entity").isNull(),

            F.lit("MISSING_QUARANTINE_PARENT")
        )

        .when(

            F.col("_parent_entity") != F.col("entity"),

            F.lit("PARENT_ENTITY_MISMATCH")
        )

        .otherwise(
            F.col("_planning_reason_code")
        )
    )

    parent_invalid = (

        F.coalesce(

            F.col("_parent_conflict"),

            F.lit(False)
        )

        | F.col("_parent_entity").isNull()

        | (

            F.col("_parent_entity")

            != F.col("entity")
        )
    )

    return (

        joined.withColumn(

            "_planning_reason_code",

            reason
        )

        .withColumn(

            "_planned_action",

            F.when(

                parent_invalid,

                F.lit("CONFLICT")

            ).otherwise(
                F.col("_planned_action")
            )
        )

        .drop(
            "_parent_entity",
            "_parent_conflict"
        )
    )

def authorize_quality_gate_operation(
    operation,
    context
):

    validation = validate_quality_gate_context(
        context
    )

    if not validation["valid"]:

        raise QualityGateAuthorizationError(
            str(validation["errors"])
        )

    if calculate_gate_checksum(
        QUALITY_GATE_OPERATION_POLICY
    ) != QUALITY_GATE_OPERATION_POLICY_CHECKSUM:

        raise QualityGateAuthorizationError(
            "Operation policy changed"
        )

    policy_field = QUALITY_GATE_OPERATION_POLICY.get(
        operation
    )

    if policy_field is None:

        raise QualityGateAuthorizationError(
            f"Unknown operation: {operation}"
        )

    if QUALITY_GATE_SAFETY_POLICY.get(
        policy_field
    ) is not True:

        raise QualityGateAuthorizationError(
            f"Operation prohibited: {operation}"
        )

    return {
        "authorized": True,
        "operation": operation,
        "execution_mode": context["execution_mode"],
        "persistent_writes_allowed": False
    }

def authorize_quarantine_operation(
    operation,
    context,
    target_role=None
):

    validation = (
        validate_quarantine_persistence_context(
            context
        )
    )

    if not validation["valid"]:

        raise QuarantineAuthorizationError(
            str(validation["errors"])
        )

    if not isinstance(operation, str):

        raise QuarantineAuthorizationError(
            "Invalid operation identifier"
        )

    if operation not in (
        QUARANTINE_PERSISTENCE_OPERATION_REGISTRY
    ):

        raise QuarantineAuthorizationError(
            "Unregistered persistence operation"
        )

    operation_contract = (

        QUARANTINE_PERSISTENCE_OPERATION_REGISTRY[
            operation
        ]
    )

    if target_role is not None:

        if not isinstance(target_role, str):

            raise QuarantineAuthorizationError(
                "Invalid target role"
            )

        if target_role not in (
            QUARANTINE_PERSISTENCE_TARGET_REGISTRY
        ):

            raise QuarantineAuthorizationError(
                "Unregistered persistence target"
            )

    if operation_contract["writes_data"]:

        raise QuarantineAuthorizationError(
            "Persistent writes are not authorized"
        )

    return {

        "authorized": True,

        "operation": operation,

        "execution_id": context["execution_id"],

        "execution_mode": context["execution_mode"],

        "target_role": target_role,

        "writes_data": False,

        "persistent_writes_allowed": False,

        "production_enforcement_allowed": False
    }

def build_aligned_payment_lifecycle_evaluation(
    df,
    rule_id
):

    overlay = get_payment_lifecycle_overlay(
        rule_id
    )

    status = resolve_financial_column(
        df,
        "payment_status",
        T.StringType()
    )

    applicable = (
        status == F.lit(
            overlay["condition"]["value"]
        )
    )

    required_conditions = []

    for column_name in overlay["required_non_null"]:

        expected_type = (
            T.TimestampType()
            if column_name == "refund_date"
            else FINANCIAL_MONEY_TYPE
        )

        column = resolve_financial_column(
            df,
            column_name,
            expected_type
        )

        required_conditions.append(
            column.isNotNull()
        )

    required_present = F.lit(True)

    for condition in required_conditions:

        required_present = (
            required_present & condition
        )

    assertion = F.lit(True)

    for specification in overlay["assertions"]:

        left = resolve_financial_column(
            df,
            specification["column"],
            FINANCIAL_MONEY_TYPE
        )

        if "reference_column" in specification:

            right = resolve_financial_column(
                df,
                specification["reference_column"],
                FINANCIAL_MONEY_TYPE
            )

        else:

            right = build_financial_money_literal(
                specification["value"]
            )

        operator = specification["operator"]

        if operator == "EQ":

            expression = left == right

        elif operator == "GT":

            expression = left > right

        else:

            raise PaymentContractAlignmentError(
                f"Unsupported operator: {operator}"
            )

        assertion = assertion & expression

    reason = (
        F.when(
            status.isNull(),
            F.lit("NULL_PAYMENT_STATUS")
        )
        .when(
            ~applicable,
            F.lit("NOT_APPLICABLE")
        )
        .when(
            ~required_present,
            F.lit("MISSING_REQUIRED_PAYMENT_VALUE")
        )
        .when(
            assertion.isNull(),
            F.lit("UNRESOLVED_PAYMENT_ASSERTION")
        )
        .when(
            assertion,
            F.lit("LIFECYCLE_CONSISTENT")
        )
        .otherwise(
            F.lit("LIFECYCLE_VIOLATION")
        )
    )

    outcome = (
        F.when(
            reason == "LIFECYCLE_CONSISTENT",
            F.lit("PASS")
        )
        .when(
            reason == "NOT_APPLICABLE",
            F.lit("SKIP")
        )
        .when(
            reason.isin(
                "MISSING_REQUIRED_PAYMENT_VALUE",
                "LIFECYCLE_VIOLATION"
            ),
            F.lit("FAIL")
        )
        .otherwise(
            F.lit("ERROR")
        )
    )

    return F.struct(
        F.lit(rule_id).alias("rule_id"),
        F.lit(
            overlay["overlay_version"]
        ).alias("overlay_version"),
        F.lit(
            PAYMENT_LIFECYCLE_OVERLAY_CHECKSUM
        ).alias("overlay_checksum"),
        applicable.alias("applicable"),
        outcome.alias("outcome"),
        reason.alias("reason_code"),
        F.lit(False).alias("enforcement_applied")
    )

def build_allowed_values_expression(
    df,
    column_name,
    allowed_values,
    case_sensitive=True
):

    field = validate_quality_categorical_column(
        df,
        column_name
    )

    normalized_values = (
        validate_quality_allowed_values(
            allowed_values=allowed_values,
            data_type=field.dataType,
            case_sensitive=case_sensitive
        )
    )

    column = resolve_quality_column(
        df,
        column_name
    )

    if (
        isinstance(
            field.dataType,
            T.StringType
        )
        and not case_sensitive
    ):

        column = F.lower(column)

    return column.isin(
        normalized_values
    )

def build_column_comparison_expression(
    df,
    left_column,
    right_column,
    operator
):

    operator = normalize_quality_comparison_operator(
        operator
    )

    left_field = validate_quality_dataframe_column(
        df,
        left_column
    )

    right_field = validate_quality_dataframe_column(
        df,
        right_column
    )

    validate_quality_comparison_types(
        left_field.dataType,
        right_field.dataType,
        operator
    )

    left = resolve_quality_column(
        df,
        left_column
    )

    right = resolve_quality_column(
        df,
        right_column
    )

    comparison = QUALITY_COMPARISON_OPERATORS[
        operator
    ](left, right)

    finite_guard = (

        build_finite_comparison_guard(
            left,
            left_field.dataType
        )

        & build_finite_comparison_guard(
            right,
            right_field.dataType
        )
    )

    return (

        F.when(

            left.isNull() | right.isNull(),

            F.lit(None).cast("boolean")
        )

        .when(
            ~finite_guard,
            F.lit(False)
        )

        .otherwise(comparison)
    )

def build_correction_request_fingerprint(
    record,
    request,
    validation
):

    contract = {

        "quarantine_id":
            record["quarantine_id"],

        "correction_request_id":
            request["correction_request_id"],

        "entity":
            record["entity"],

        "original_payload_checksum":
            record["payload_checksum"],

        "corrected_payload_checksum":
            validation["corrected_payload_checksum"],

        "correction_actor":
            request["correction_actor"],

        "correction_reason_code":
            request["correction_reason_code"],

        "expected_state_version":
            request["expected_state_version"]
    }

    return calculate_unified_checksum(
        contract
    )

def build_custom_quality_expression(
    df,
    expression
):

    # Accept an already constructed PySpark expression.
    # Never execute arbitrary Python or SQL strings.

    return validate_quality_boolean_expression(
        df,
        expression
    )

def build_effective_quarantine_parents(
    classified_records_df,
    target_records_df
):

    existing = target_records_df.select(

        "quarantine_id",

        "entity"
    )

    planned_inserts = (

        classified_records_df

        .filter(
            F.col("_planned_action") == "INSERT"
        )

        .select(
            "quarantine_id",
            "entity"
        )
    )

    effective = existing.unionByName(
        planned_inserts
    )

    duplicate_parents = (

        effective.groupBy("quarantine_id")

        .count()

        .filter(F.col("count") > 1)

        .limit(1)

        .count()
    )

    if duplicate_parents:

        raise QuarantineWritePlanningError(
            "Duplicate effective quarantine parents"
        )

    return effective

def build_engine_record_identity(df, entity):

    if entity not in ENTITIES:

        raise UnifiedCoverageError(
            f"Unknown entity: {entity}"
        )

    keys = BUSINESS_KEY_REQUIREMENTS[entity]

    missing = set(keys) - set(df.columns)

    if missing:

        raise UnifiedCoverageError(
            f"Missing business keys: {sorted(missing)}"
        )

    if len(keys) != 1:

        raise UnifiedCoverageError(
            "This engine version expects one business key"
        )

    return F.col(keys[0]).cast("string")

def build_engine_source_identities(df, entity):

    identities = df.select(

        build_engine_record_identity(
            df,
            entity
        ).alias("record_identity")
    )

    invalid = identities.filter(

        F.col("record_identity").isNull()

        | (

            F.length(

                F.regexp_replace(

                    F.col("record_identity"),

                    r"[\s\p{Z}\u0085\u000B\u000C]+",

                    ""
                )

            ) == 0
        )
    ).limit(1).count()

    if invalid:

        raise UnifiedCoverageError(
            f"Invalid source identity: {entity}"
        )

    duplicates = (

        identities

        .groupBy("record_identity")

        .count()

        .filter(F.col("count") > 1)

        .limit(1)

        .count()
    )

    if duplicates:

        raise UnifiedCoverageError(
            f"Duplicate source identity: {entity}"
        )

    return identities

def build_expected_task_evaluations(
    task,
    source_df,
    context
):

    require_engine_context(context)

    entity = task["entity"]

    if entity not in ENTITIES:

        raise UnifiedCoverageError(
            "Invalid task entity"
        )

    dataset_rules = []

    record_rules = []

    for rule_id in task["rule_ids"]:

        route = get_unified_route(rule_id)

        if route["entity"] != entity:

            raise UnifiedCoverageError(
                f"Rule entity mismatch: {rule_id}"
            )

        if route["result_grain"] == "DATASET":

            dataset_rules.append(rule_id)

        elif route["result_grain"] == "RECORD":

            record_rules.append(rule_id)

        else:

            raise UnifiedCoverageError(
                "Unsupported evaluation grain"
            )

    parts = []

    if dataset_rules:

        dataset_df = spark.createDataFrame(

            [(rule_id,) for rule_id in dataset_rules],

            "rule_id string"
        )

        parts.append(

            dataset_df.withColumn(

                "record_identity",

                F.lit(None).cast("string")
            )
        )

    if record_rules:

        identities = build_engine_source_identities(

            source_df,

            entity
        )

        rules_df = spark.createDataFrame(

            [(rule_id,) for rule_id in record_rules],

            "rule_id string"
        )

        parts.append(

            identities.crossJoin(
                F.broadcast(rules_df)
            )
        )

    if not parts:

        raise UnifiedCoverageError(
            "Task contains no evaluation rules"
        )

    expected = reduce(

        lambda left, right:

            left.unionByName(right),

        parts
    )

    return (

        expected

        .withColumn(

            "execution_id",

            F.lit(context["execution_id"])
        )

        .withColumn(

            "entity",

            F.lit(entity)
        )

        .select(*ENGINE_EVALUATION_KEY)
    )

def build_financial_blank_expression(column):

    return F.coalesce(
        F.length(
            F.regexp_replace(
                column,
                PARENT_KEY_WHITESPACE_PATTERN,
                ""
            )
        ) == 0,
        F.lit(False)
    )

def build_financial_comparison_expression(
    actual_amount,
    expected_amount,
    absolute_tolerance="0.00"
):

    tolerance = normalize_financial_tolerance(
        absolute_tolerance
    )

    difference = build_financial_difference_expression(
        actual_amount,
        expected_amount
    )

    absolute_difference = F.abs(difference)

    tolerance_literal = F.lit(
        tolerance
    ).cast(FINANCIAL_MONEY_TYPE)

    return {
        "difference": difference,
        "absolute_difference": absolute_difference,
        "exact_match": (
            absolute_difference
            == build_financial_money_literal("0.00")
        ),
        "within_tolerance": (
            absolute_difference <= tolerance_literal
        )
    }

def build_financial_difference_expression(
    actual_amount,
    expected_amount
):

    # Subtract before widening to avoid unnecessary
    # maximum-precision arithmetic on both operands.

    return (
        actual_amount - expected_amount
    ).cast(FINANCIAL_DIFFERENCE_TYPE)

def build_financial_formula_evaluation(
    df,
    formula_id,
    rounding_mode="HALF_UP",
    absolute_tolerance="0.00"
):

    policy = validate_financial_arithmetic_policy(
        rounding_mode,
        absolute_tolerance
    )

    formula = build_financial_formula_expression(
        df,
        formula_id,
        rounding_mode
    )

    actual_amount = resolve_financial_column(
        df,
        formula["target_column"],
        FINANCIAL_MONEY_TYPE
    )

    expected_amount = formula["expected_amount"]

    comparison = build_financial_comparison_expression(
        actual_amount,
        expected_amount,
        policy["absolute_tolerance"]
    )

    reason = (
        F.when(
            formula["null_input"],
            F.lit("NULL_FINANCIAL_INPUT")
        )
        .when(
            actual_amount.isNull(),
            F.lit("NULL_ACTUAL_AMOUNT")
        )
        .when(
            expected_amount.isNull(),
            F.lit("CALCULATION_OVERFLOW")
        )
        .when(
            comparison["exact_match"],
            F.lit("EXACT_MATCH")
        )
        .when(
            comparison["within_tolerance"],
            F.lit("WITHIN_TOLERANCE")
        )
        .otherwise(
            F.lit("AMOUNT_MISMATCH")
        )
    )

    outcome = (
        F.when(
            reason.isin(
                "EXACT_MATCH",
                "WITHIN_TOLERANCE"
            ),
            F.lit("PASS")
        )
        .when(
            reason == "AMOUNT_MISMATCH",
            F.lit("FAIL")
        )
        .otherwise(
            F.lit("ERROR")
        )
    )

    return F.struct(
        F.lit(formula_id).alias("formula_id"),
        F.lit(formula["rule_id"]).alias("rule_id"),
        actual_amount.alias("actual_amount"),
        expected_amount.alias("expected_amount"),
        comparison["difference"].alias("difference"),
        comparison["absolute_difference"].alias(
            "absolute_difference"
        ),
        F.lit(rounding_mode).alias("rounding_mode"),
        F.lit(
            policy["absolute_tolerance"]
        ).alias("absolute_tolerance"),
        outcome.alias("outcome"),
        reason.alias("reason_code"),
        F.lit(False).alias("enforcement_applied")
    )

def build_financial_formula_expression(
    df,
    formula_id,
    rounding_mode="HALF_UP"
):

    contract = get_financial_formula_contract(
        formula_id
    )

    validate_financial_arithmetic_policy(
        rounding_mode,
        "0.00"
    )

    inputs = [
        resolve_financial_column(
            df,
            column_name,
            expected_type
        )
        for column_name, expected_type
        in zip(
            contract["input_columns"],
            contract["input_types"]
        )
    ]

    left, right = inputs

    if formula_id in {
        "ITEM_GROSS",
        "ITEM_COST"
    }:

        # Integer quantity is represented exactly.
        raw_expression = (
            left.cast(T.DecimalType(10, 0))
            * right
        )

    elif formula_id == "ITEM_DISCOUNT":

        # Multiplication by exact decimal 0.01
        # avoids floating-point division.
        raw_expression = (
            left
            * right
            * F.lit(
                Decimal("0.01")
            ).cast(T.DecimalType(2, 2))
        )

    elif formula_id in {
        "ITEM_NET",
        "ITEM_PROFIT",
        "PAYMENT_NET"
    }:

        raw_expression = left - right

    else:

        raise FinancialCalculationError(
            f"Unsupported formula: {formula_id}"
        )

    expected_amount = build_safe_financial_amount(
        raw_expression,
        rounding_mode
    )

    null_input = (
        inputs[0].isNull()
        | inputs[1].isNull()
    )

    return {
        "formula_id": formula_id,
        "rule_id": contract["rule_id"],
        "target_column": contract["target_column"],
        "input_columns": contract["input_columns"],
        "raw_expression": raw_expression,
        "expected_amount": expected_amount,
        "null_input": null_input,
        "rounding_mode": rounding_mode
    }

def build_financial_money_literal(value):

    normalized = normalize_financial_decimal(value)

    if abs(normalized) > FINANCIAL_MAX_MONEY:

        raise FinancialCalculationError(
            "Money literal exceeds Decimal(18,2)"
        )

    if normalized != normalized.quantize(
        Decimal("0.01")
    ):

        raise FinancialCalculationError(
            "Money literal exceeds supported scale"
        )

    return F.lit(
        normalized.quantize(Decimal("0.01"))
    ).cast(FINANCIAL_MONEY_TYPE)

def build_financial_rounding_expression(
    expression,
    rounding_mode
):

    validate_financial_arithmetic_policy(
        rounding_mode,
        "0.00"
    )

    if rounding_mode == "HALF_UP":

        return F.round(expression, 2)

    return F.bround(expression, 2)

def build_finite_comparison_guard(
    column,
    data_type
):

    if isinstance(
        data_type,
        (T.FloatType, T.DoubleType)
    ):

        return (

            ~F.isnan(column)

            & (column != F.lit(float("inf")))

            & (column != F.lit(float("-inf")))
        )

    return F.lit(True)

def build_foreign_key_child_conditions(
    child_df,
    child_columns
):

    null_condition = (
        build_parent_null_key_expression(

            child_df,

            child_columns
        )
    )

    blank_condition = (
        build_parent_blank_key_expression(

            child_df,

            child_columns
        )
    )

    return {

        "null_key":
            null_condition,

        # Null takes precedence over blank
        # for mixed-invalid composite keys.

        "blank_key":
            ~null_condition & blank_condition,

        "valid_key":
            ~null_condition & ~blank_condition
    }

def build_foreign_key_join_condition(
    child_columns,
    parent_columns,
    child_alias="fk_child",
    parent_alias="fk_parent"
):

    for columns in [
        child_columns,
        parent_columns
    ]:

        if (

            not isinstance(columns, list)

            or not columns

            or not all(
                isinstance(column, str)
                and column.strip()
                for column in columns
            )

            or len(columns) != len(set(columns))
        ):

            raise ForeignKeyInputError(
                "Invalid join key specification"
            )

    if len(child_columns) != len(parent_columns):

        raise ForeignKeyInputError(
            "Foreign key join arity mismatch"
        )

    if child_alias == parent_alias:

        raise ForeignKeyInputError(
            "Child and parent aliases must differ"
        )

    comparisons = []

    for child_column, parent_column in zip(

        child_columns,

        parent_columns
    ):

        comparisons.append(

            resolve_qualified_fk_column(

                child_alias,

                child_column

            ) == resolve_qualified_fk_column(

                parent_alias,

                parent_column
            )
        )

    return reduce(

        lambda left, right: left & right,

        comparisons
    )

def build_gate_decision_expression(priority_column):

    return (
        F.when(priority_column == 1, "ACCEPT")
        .when(
            priority_column == 2,
            "ACCEPT_WITH_WARNING"
        )
        .when(priority_column == 3, "QUARANTINE")
        .otherwise("BLOCK_BATCH")
    )

def build_gate_priority_expression():

    return (
        F.when(
            F.col("outcome") == "ERROR",
            F.lit(4)
        )
        .when(
            (F.col("outcome") == "FAIL")
            & (F.col("failure_action") == "FAIL_BATCH"),
            F.lit(4)
        )
        .when(
            (F.col("outcome") == "FAIL")
            & (F.col("failure_action") == "QUARANTINE"),
            F.lit(3)
        )
        .when(
            (F.col("outcome") == "FAIL")
            & (
                F.col("failure_action")
                == "ACCEPT_WITH_WARNING"
            ),
            F.lit(2)
        )
        .when(
            F.col("outcome").isin("PASS", "SKIP"),
            F.lit(1)
        )
        .when(
            (F.col("outcome") == "FAIL")
            & (F.col("failure_action") == "LOG_ONLY"),
            F.lit(1)
        )
        .otherwise(F.lit(4))
    )

def build_gate_record_decision(
    entity,
    record_identity,
    decision,
    reason_codes,
    failed_rule_ids,
    warning_rule_ids,
    evaluation_count,
    expected_rule_count,
    context
):

    route = deepcopy(
        QUALITY_GATE_DECISION_REGISTRY[decision]
    )

    return {
        "gate_execution_id":
            context["gate_execution_id"],

        "entity": entity,

        "record_identity": record_identity,

        "decision": decision,

        "priority": route["priority"],

        "reason_codes":
            sorted(set(reason_codes)),

        "failed_rule_ids":
            sorted(set(failed_rule_ids)),

        "warning_rule_ids":
            sorted(set(warning_rule_ids)),

        "evaluation_count": evaluation_count,

        "expected_rule_count":
            expected_rule_count,

        "silver_merge_planning_allowed":
            route["silver_merge_planning"],

        "quarantine_preparation_allowed":
            route["quarantine_preparation"],

        "warning_reporting_required":
            route["warning_reporting"]
            or bool(warning_rule_ids),

        "batch_blocked":
            route["batch_blocked"],

        "execution_mode":
            context["execution_mode"],

        "decision_version":
            QUALITY_GATE_DECISION_VERSION,

        "decision_registry_checksum":
            QUALITY_GATE_DECISION_REGISTRY_CHECKSUM,

        "persistent_writes_requested": 0,

        "enforcement_applied": False
    }

def build_gate_shadow_merge_plan(
    entity,
    classification_result,
    context
):

    authorize_quality_gate_operation(
        "PLAN_SILVER_MERGE",
        context
    )

    if context["execution_mode"] != "SHADOW":

        raise QualityGateError(
            "Baseline planning requires SHADOW mode"
        )

    expected_records = (
        GATE_MERGE_APPROVED_SOURCE_COUNTS[entity]
    )

    validation = validate_gate_merge_classification(
        entity,
        classification_result,
        expected_records
    )

    if not validation["valid"]:

        raise QualityGateError(
            f"Classification reconciliation failed: {entity}"
        )

    target = verify_full_record_table_state(
        entity
    )

    initial = (
        GATE_MERGE_INITIAL_TARGET_STATES[entity]
    )

    if not (

        target["state_preserved"]

        and target["table_id"]
        == initial["table_id"]

        and target["delta_version"]
        == initial["delta_version"]
    ):

        raise QualityGateError(
            f"Target snapshot changed: {entity}"
        )

    if GATE_MERGE_UTILS.MERGE_TARGET_REGISTRY[
        entity
    ]["write_enabled"] is not False:

        raise QualityGateError(
            "Write-enabled targets are not authorized"
        )

    metrics = validation["metrics"]

    contract = {

        "plan_id": str(uuid4()),

        "entity": entity,

        "plan_version":
            QUALITY_GATE_MERGE_PLANNING_VERSION,

        "plan_type":
            "NON_EXECUTABLE_SHADOW_PLAN",

        "execution_mode": "SHADOW",

        "gate_execution_id":
            context["gate_execution_id"],

        "quality_run_id":
            context["quality_run_id"],

        "source_execution_id":
            QUALITY_GATE_BASELINE_ROUTING_REPORT[
                "source_execution_id"
            ],

        "quality_registry_checksum":
            context["quality_registry_checksum"],

        "routing_integration_checksum":
            QUALITY_GATE_ROUTING_INTEGRATION_CHECKSUM,

        "planning_policy_checksum":
            GATE_SHADOW_MERGE_POLICY_CHECKSUM,

        "target_table":
            target["table_name"],

        "target_table_id":
            target["table_id"],

        "expected_target_version":
            target["delta_version"],

        "source_records":
            expected_records,

        "target_records_before":
            EXPECTED_SILVER_COUNTS[entity],

        "classification_status":
            classification_result["execution_status"],

        "action_counts":
            deepcopy(metrics["action_counts"]),

        "planned_insert_records":
            metrics["insert_records"],

        "planned_update_records":
            metrics["update_records"],

        "planned_delete_records": 0,

        "planned_write_records":
            metrics["write_eligible_records"],

        "planned_unchanged_records":
            metrics["unchanged_records"],

        "planned_stale_records":
            metrics["stale_records"],

        "planned_conflict_records":
            metrics["conflict_records"],

        "expected_target_records_after":
            EXPECTED_SILVER_COUNTS[entity]
            + metrics["insert_records"],

        "classification_reconciled": True,

        "physical_merge_allowed": False,

        "persistent_writes_requested": 0,

        "production_enforcement_allowed": False
    }

    return {

        "contract": contract,

        "plan_checksum":
            calculate_gate_checksum(contract),

        "classification_validation":
            validation
    }

def build_invalid_financial_currency_expression(column):

    return (
        column.isNull()
        | ~F.coalesce(
            column.rlike(r"^[A-Z]{3}$"),
            F.lit(False)
        )
    )

def build_invalid_financial_key_expression(column):

    return (
        column.isNull()
        | build_financial_blank_expression(column)
    )

def build_literal_comparison_expression(
    df,
    column_name,
    operator,
    value
):

    operator = normalize_quality_comparison_operator(
        operator
    )

    field = validate_quality_dataframe_column(
        df,
        column_name
    )

    data_type = field.dataType

    column = resolve_quality_column(
        df,
        column_name
    )

    if value is None:

        raise QualityEvaluationError(
            "Use explicit null predicates for null values"
        )

    if isinstance(data_type, T.NumericType):

        boundary = normalize_quality_numeric_boundary(
            value
        )

        literal = build_quality_numeric_literal(
            boundary,
            data_type
        )

    elif isinstance(data_type, T.StringType):

        if not isinstance(value, str):

            raise QualityEvaluationError(
                "String column requires a string literal"
            )

        literal = F.lit(value)

    elif isinstance(data_type, T.BooleanType):

        if type(value) is not bool:

            raise QualityEvaluationError(
                "Boolean column requires a boolean literal"
            )

        if operator not in {"EQ", "NE"}:

            raise QualityEvaluationError(
                "Unsupported boolean comparison"
            )

        literal = F.lit(value)

    else:

        raise QualityEvaluationError(
            "Unsupported literal comparison data type"
        )

    comparison = QUALITY_COMPARISON_OPERATORS[
        operator
    ](column, literal)

    finite_guard = build_finite_comparison_guard(
        column,
        data_type
    )

    return (

        F.when(
            column.isNull(),
            F.lit(None).cast("boolean")
        )

        .when(
            ~finite_guard,
            F.lit(False)
        )

        .otherwise(comparison)
    )

def build_not_blank_expression(
    df,
    column_name
):

    column = resolve_quality_column(
        df,
        column_name,
        require_string=True
    )

    # Unicode-aware whitespace detection.
    # Handles spaces, tabs, newlines and Unicode whitespace.

    blank_pattern = r"(?U)^\s*$"

    return ~column.rlike(
        blank_pattern
    )

def build_not_future_expression(
    df,
    column_name,
    reference_time,
    tolerance_seconds=0
):

    field = validate_quality_temporal_column(
        df,
        column_name
    )

    cutoff = calculate_quality_temporal_cutoff(
        reference_time=reference_time,
        tolerance_seconds=tolerance_seconds
    )

    column = resolve_quality_column(
        df,
        column_name
    )

    cutoff_literal = build_quality_temporal_literal(
        cutoff,
        field.dataType
    )

    return column <= cutoff_literal

def build_not_null_expression(
    df,
    column_name
):

    column = resolve_quality_column(
        df,
        column_name
    )

    return column.isNotNull()

def build_numeric_range_expression(
    df,
    column_name,
    minimum=None,
    maximum=None,
    min_inclusive=True,
    max_inclusive=True
):

    field = validate_quality_numeric_column(
        df,
        column_name
    )

    parameters = (
        validate_quality_numeric_range_parameters(
            minimum=minimum,
            maximum=maximum,
            min_inclusive=min_inclusive,
            max_inclusive=max_inclusive
        )
    )

    column = resolve_quality_column(
        df,
        column_name
    )

    conditions = []

    if parameters["minimum"] is not None:

        lower_bound = build_quality_numeric_literal(
            parameters["minimum"],
            field.dataType
        )

        conditions.append(

            column >= lower_bound

            if parameters["min_inclusive"]

            else column > lower_bound
        )

    if parameters["maximum"] is not None:

        upper_bound = build_quality_numeric_literal(
            parameters["maximum"],
            field.dataType
        )

        conditions.append(

            column <= upper_bound

            if parameters["max_inclusive"]

            else column < upper_bound
        )

    range_condition = reduce(
        lambda left, right: left & right,
        conditions
    )

    if isinstance(
        field.dataType,
        (T.FloatType, T.DoubleType)
    ):

        non_finite_condition = (

            F.isnan(column)

            | (column == F.lit(float("inf")))

            | (column == F.lit(float("-inf")))
        )

        return (

            F.when(
                column.isNull(),
                F.lit(None).cast("boolean")
            )

            .when(
                non_finite_condition,
                F.lit(False)
            )

            .otherwise(range_condition)
        )

    return range_condition

def build_order_item_financial_aggregates(order_items_df):

    validate_financial_recon_schema(
        order_items_df,
        "order_items"
    )

    zero = F.lit(Decimal("0.00")).cast(
        FINANCIAL_RECON_MONEY_TYPE
    )

    invalid_currency = (
        build_invalid_financial_currency_expression(
            F.col("currency")
        )
    )

    invalid_amount = (
        F.col("net_amount").isNull()
        | (F.col("net_amount") < zero)
    )

    invalid_key = (
        build_invalid_financial_key_expression(
            F.col("order_item_id")
        )
    )

    valid_order_key = (
        ~build_invalid_financial_key_expression(
            F.col("order_id")
        )
    )

    prepared = (
        order_items_df
        .filter(valid_order_key)
        .select(
            "order_id",
            "currency",
            "net_amount",
            invalid_currency.alias("invalid_currency"),
            invalid_amount.alias("invalid_amount"),
            invalid_key.alias("invalid_key")
        )
    )

    # One row per order.
    order_aggregates = prepared.groupBy(
        "order_id"
    ).agg(

        F.count(F.lit(1)).alias(
            "_fr_item_count"
        ),

        financial_count_condition(
            F.col("invalid_currency")
        ).alias(
            "_fr_invalid_item_currency_count"
        ),

        financial_count_condition(
            F.col("invalid_amount")
        ).alias(
            "_fr_invalid_item_amount_count"
        ),

        financial_count_condition(
            F.col("invalid_key")
        ).alias(
            "_fr_invalid_item_key_count"
        )
    )

    # One row per order and currency.
    currency_aggregates = prepared.filter(
        ~F.col("invalid_currency")
    ).groupBy(
        "order_id",
        "currency"
    ).agg(

        F.count(F.lit(1)).alias(
            "_fr_matching_item_count"
        ),

        F.expr(
            "try_sum(CAST(net_amount AS DECIMAL(38,2)))"
        ).alias(
            "_fr_expected_amount"
        )
    )

    return {
        "order_aggregates_df": order_aggregates,
        "currency_aggregates_df": currency_aggregates
    }

def build_parent_blank_key_expression(
    df,
    key_columns
):

    fields = validate_parent_key_columns(
        df,
        key_columns
    )

    conditions = []

    for field in fields:

        if isinstance(
            field.dataType,
            T.StringType
        ):

            column = resolve_parent_key_column(
                df,
                field.name
            )

            normalized_column = F.regexp_replace(
                column,
                PARENT_KEY_WHITESPACE_PATTERN,
                ""
            )

            conditions.append(

                F.coalesce(

                    F.length(normalized_column) == 0,

                    F.lit(False)
                )
            )

    return combine_parent_key_conditions(
        conditions
    )

def build_parent_null_key_expression(
    df,
    key_columns
):

    validate_parent_key_columns(
        df,
        key_columns
    )

    return combine_parent_key_conditions([

        resolve_parent_key_column(

            df,
            column

        ).isNull()

        for column in key_columns
    ])

def build_payment_business_evaluations(df):

    validate_payment_business_dataframe(df)

    if not verify_payment_overlay_integrity()["valid"]:

        raise PaymentBusinessConsistencyError(
            "Payment overlay integrity verification failed"
        )

    if not verify_parent_integrity_registries()["valid"]:

        raise PaymentBusinessConsistencyError(
            "Quality registry integrity verification failed"
        )

    expressions = {}

    for rule_id in PAYMENT_LIFECYCLE_OVERLAY:

        expressions[rule_id] = (
            build_payment_lifecycle_consistency_evaluation(
                df,
                rule_id
            )
        )

    expressions["FIN_REFUND_LIMIT"] = (
        build_payment_refund_limit_evaluation(df)
    )

    for rule_id in [
        "PAYMENT_REFUND_DATE_REQUIRED",
        "PAYMENT_NO_REFUND_DATE"
    ]:

        expressions[rule_id] = (
            build_payment_refund_date_evaluation(
                df,
                rule_id
            )
        )

    expressions["PAYMENTS_REFUND_CHRONOLOGY"] = (
        build_payment_refund_chronology_evaluation(df)
    )

    expressions["FIN_PAYMENT_NET"] = (
        build_payment_net_consistency_evaluation(df)
    )

    expressions["DIAG_PAYMENT_STATUS_DOMAIN"] = (
        build_payment_status_domain_evaluation(df)
    )

    for column_name in PAYMENT_BUSINESS_MONEY_COLUMNS:

        rule_id = (
            f"DIAG_PAYMENT_{column_name.upper()}_NONNEGATIVE"
        )

        expressions[rule_id] = (
            build_payment_nonnegative_evaluation(
                df,
                column_name
            )
        )

    if set(expressions) != set(PAYMENT_BUSINESS_RULE_IDS):

        raise PaymentBusinessConsistencyError(
            "Business evaluation inventory mismatch"
        )

    return expressions

def build_payment_business_result(
    rule_id,
    outcome,
    reason,
    source
):

    if rule_id not in PAYMENT_BUSINESS_RULE_IDS:

        raise PaymentBusinessConsistencyError(
            f"Unknown business rule: {rule_id}"
        )

    if source not in {
        "LIFECYCLE_OVERLAY",
        "REGISTERED_RULE",
        "SHADOW_DIAGNOSTIC"
    }:

        raise PaymentBusinessConsistencyError(
            f"Invalid rule source: {source}"
        )

    return F.struct(
        F.lit(rule_id).alias("rule_id"),
        F.lit(source).alias("rule_source"),
        outcome.alias("outcome"),
        reason.alias("reason_code"),
        F.lit(
            PAYMENT_BUSINESS_CONSISTENCY_VERSION
        ).alias("evaluation_version"),
        F.lit(
            QUALITY_REGISTRY_CHECKSUM
        ).alias("registry_checksum"),
        F.lit(
            PAYMENT_LIFECYCLE_OVERLAY_CHECKSUM
        ).alias("overlay_checksum"),
        F.lit(False).alias("enforcement_applied")
    )

def build_payment_lifecycle_consistency_evaluation(
    df,
    rule_id
):

    result = build_aligned_payment_lifecycle_evaluation(
        df,
        rule_id
    )

    return build_payment_business_result(
        rule_id,
        result.getField("outcome"),
        result.getField("reason_code"),
        "LIFECYCLE_OVERLAY"
    )

def build_payment_net_consistency_evaluation(df):

    result = build_financial_formula_evaluation(
        df,
        "PAYMENT_NET",
        FINANCIAL_SELECTED_POLICY["rounding_mode"],
        FINANCIAL_SELECTED_POLICY["absolute_tolerance"]
    )

    return build_payment_business_result(
        "FIN_PAYMENT_NET",
        result.getField("outcome"),
        result.getField("reason_code"),
        "REGISTERED_RULE"
    )

def build_payment_nonnegative_evaluation(
    df,
    column_name
):

    if column_name not in PAYMENT_BUSINESS_MONEY_COLUMNS:

        raise PaymentBusinessConsistencyError(
            f"Unsupported monetary column: {column_name}"
        )

    column = resolve_financial_column(
        df,
        column_name,
        FINANCIAL_MONEY_TYPE
    )

    zero = build_financial_money_literal("0.00")

    rule_id = (
        f"DIAG_PAYMENT_{column_name.upper()}_NONNEGATIVE"
    )

    outcome = (
        F.when(column.isNull(), F.lit("ERROR"))
        .when(column < zero, F.lit("FAIL"))
        .otherwise(F.lit("PASS"))
    )

    reason = (
        F.when(
            column.isNull(),
            F.lit("NULL_MONETARY_VALUE")
        )
        .when(
            column < zero,
            F.lit("NEGATIVE_MONETARY_VALUE")
        )
        .otherwise(
            F.lit("NONNEGATIVE_MONETARY_VALUE")
        )
    )

    return build_payment_business_result(
        rule_id,
        outcome,
        reason,
        "SHADOW_DIAGNOSTIC"
    )

def build_payment_refund_chronology_evaluation(df):

    payment_date = resolve_financial_column(
        df,
        "payment_date",
        T.TimestampType()
    )

    refund_date = resolve_financial_column(
        df,
        "refund_date",
        T.TimestampType()
    )

    outcome = (
        F.when(refund_date.isNull(), F.lit("SKIP"))
        .when(payment_date.isNull(), F.lit("FAIL"))
        .when(refund_date < payment_date, F.lit("FAIL"))
        .otherwise(F.lit("PASS"))
    )

    reason = (
        F.when(
            refund_date.isNull(),
            F.lit("NOT_APPLICABLE")
        )
        .when(
            payment_date.isNull(),
            F.lit("PAYMENT_DATE_REQUIRED")
        )
        .when(
            refund_date < payment_date,
            F.lit("REFUND_PRECEDES_PAYMENT")
        )
        .otherwise(
            F.lit("REFUND_CHRONOLOGY_VALID")
        )
    )

    return build_payment_business_result(
        "PAYMENTS_REFUND_CHRONOLOGY",
        outcome,
        reason,
        "REGISTERED_RULE"
    )

def build_payment_refund_date_evaluation(
    df,
    rule_id
):

    supported = {
        "PAYMENT_REFUND_DATE_REQUIRED",
        "PAYMENT_NO_REFUND_DATE"
    }

    if rule_id not in supported:

        raise PaymentBusinessConsistencyError(
            f"Unsupported refund date rule: {rule_id}"
        )

    refund = resolve_financial_column(
        df,
        "refund_amount",
        FINANCIAL_MONEY_TYPE
    )

    refund_date = resolve_financial_column(
        df,
        "refund_date",
        T.TimestampType()
    )

    zero = build_financial_money_literal("0.00")

    if rule_id == "PAYMENT_REFUND_DATE_REQUIRED":

        applicable = refund > zero

        assertion = refund_date.isNotNull()

        pass_reason = "REQUIRED_REFUND_DATE_PRESENT"

        fail_reason = "REQUIRED_REFUND_DATE_MISSING"

    else:

        applicable = refund == zero

        assertion = refund_date.isNull()

        pass_reason = "ZERO_REFUND_DATE_ABSENT"

        fail_reason = "UNEXPECTED_REFUND_DATE"

    outcome = (
        F.when(refund.isNull(), F.lit("ERROR"))
        .when(~applicable, F.lit("SKIP"))
        .when(assertion, F.lit("PASS"))
        .otherwise(F.lit("FAIL"))
    )

    reason = (
        F.when(
            refund.isNull(),
            F.lit("NULL_REFUND_AMOUNT")
        )
        .when(
            ~applicable,
            F.lit("NOT_APPLICABLE")
        )
        .when(
            assertion,
            F.lit(pass_reason)
        )
        .otherwise(
            F.lit(fail_reason)
        )
    )

    return build_payment_business_result(
        rule_id,
        outcome,
        reason,
        "REGISTERED_RULE"
    )

def build_payment_refund_limit_evaluation(df):

    paid = resolve_financial_column(
        df,
        "paid_amount",
        FINANCIAL_MONEY_TYPE
    )

    refund = resolve_financial_column(
        df,
        "refund_amount",
        FINANCIAL_MONEY_TYPE
    )

    missing = paid.isNull() | refund.isNull()

    outcome = (
        F.when(missing, F.lit("ERROR"))
        .when(refund > paid, F.lit("FAIL"))
        .otherwise(F.lit("PASS"))
    )

    reason = (
        F.when(
            missing,
            F.lit("NULL_REFUND_LIMIT_INPUT")
        )
        .when(
            refund > paid,
            F.lit("REFUND_EXCEEDS_PAID_AMOUNT")
        )
        .otherwise(
            F.lit("REFUND_WITHIN_PAID_AMOUNT")
        )
    )

    return build_payment_business_result(
        "FIN_REFUND_LIMIT",
        outcome,
        reason,
        "REGISTERED_RULE"
    )

def build_payment_status_domain_evaluation(df):

    status = resolve_financial_column(
        df,
        "payment_status",
        T.StringType()
    )

    blank = (
        F.length(
            F.regexp_replace(
                status,
                PARENT_KEY_WHITESPACE_PATTERN,
                ""
            )
        ) == 0
    )

    outcome = (
        F.when(status.isNull(), F.lit("ERROR"))
        .when(blank, F.lit("FAIL"))
        .when(
            status.isin(*PAYMENT_SUPPORTED_STATUSES),
            F.lit("PASS")
        )
        .otherwise(F.lit("FAIL"))
    )

    reason = (
        F.when(
            status.isNull(),
            F.lit("NULL_PAYMENT_STATUS")
        )
        .when(
            blank,
            F.lit("BLANK_PAYMENT_STATUS")
        )
        .when(
            status.isin(*PAYMENT_SUPPORTED_STATUSES),
            F.lit("SUPPORTED_PAYMENT_STATUS")
        )
        .otherwise(
            F.lit("UNKNOWN_PAYMENT_STATUS")
        )
    )

    return build_payment_business_result(
        "DIAG_PAYMENT_STATUS_DOMAIN",
        outcome,
        reason,
        "SHADOW_DIAGNOSTIC"
    )

def build_planning_fingerprint(
    df,
    role
):

    fields = QUARANTINE_IMMUTABLE_FIELDS[
        role
    ]

    return df.withColumn(

        "_planning_fingerprint",

        F.sha2(

            F.to_json(

                F.struct(*[

                    F.col(field).alias(field)

                    for field in fields
                ]),

                options={

                    "ignoreNullFields": "false",

                    "timeZone": "UTC",

                    "timestampFormat":

                        "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
                }
            ),

            256
        )
    )

def build_preparation_quarantine_id(
    entity,
    source_record_identity
):

    require_preparation_checksum(

        source_record_identity,

        "source_record_identity"
    )

    return preparation_digest({

        "identifier_type": "QUARANTINE_RECORD",

        "identifier_version":
            PREPARATION_IDENTITY_VERSION,

        "entity": entity,

        "source_record_identity":
            source_record_identity
    })

def build_preparation_test_identity(
    entity,
    provenance
):

    if entity not in ENTITIES:

        raise QuarantinePreparationError(
            "Unsupported entity"
        )

    if not isinstance(provenance, dict):

        raise QuarantinePreparationError(
            "Provenance must be a dictionary"
        )

    if provenance.get("synthetic") is not True:

        raise QuarantinePreparationError(
            "Only synthetic source identities are authorized"
        )

    source_namespace = provenance.get(
        "source_namespace"
    )

    if source_namespace != (
        PREPARATION_TEST_SOURCE_NAMESPACE
    ):

        raise QuarantinePreparationError(
            "Unauthorized synthetic source namespace"
        )

    identity_mode = provenance.get(
        "identity_mode"
    )

    identity_components = {

        "identity_version":
            PREPARATION_IDENTITY_VERSION,

        "source_namespace":
            source_namespace,

        "entity": entity,

        "identity_mode": identity_mode
    }

    if identity_mode == "FILE_ROW":

        file_identity = require_preparation_text(

            provenance.get("source_file_identity"),

            "source_file_identity"
        )

        ordinal = provenance.get(
            "source_row_ordinal"
        )

        if (

            type(ordinal) is not int

            or ordinal < 0
        ):

            raise QuarantinePreparationError(
                "Invalid source row ordinal"
            )

        if provenance.get("source_event_id") is not None:

            raise QuarantinePreparationError(
                "Ambiguous source identity"
            )

        identity_components.update({

            "source_file_identity": file_identity,

            "source_row_ordinal": ordinal
        })

    elif identity_mode == "SOURCE_EVENT":

        event_id = require_preparation_text(

            provenance.get("source_event_id"),

            "source_event_id"
        )

        if (

            provenance.get(
                "source_file_identity"
            ) is not None

            or provenance.get(
                "source_row_ordinal"
            ) is not None
        ):

            raise QuarantinePreparationError(
                "Ambiguous source identity"
            )

        identity_components[
            "source_event_id"
        ] = event_id

    else:

        raise QuarantinePreparationError(
            "Unsupported source identity mode"
        )

    return {

        "source_record_identity":

            preparation_digest(
                identity_components
            ),

        "source_identity_version":

            PREPARATION_IDENTITY_VERSION,

        "identity_components":

            identity_components,

        "identity_mode":

            identity_mode,

        "source_namespace":

            source_namespace,

        "trusted_production_identity": False
    }

def build_preparation_violation_id(
    quarantine_id,
    rule_id,
    rule_version,
    effective_policy_checksum,
    reason_code,
    attempt_id=None
):

    return preparation_digest({

        "identifier_type": "QUARANTINE_VIOLATION",

        "identifier_version":
            PREPARATION_IDENTITY_VERSION,

        "quarantine_id": quarantine_id,

        "rule_id": rule_id,

        "rule_version": rule_version,

        "effective_policy_checksum":
            effective_policy_checksum,

        "reason_code": reason_code,

        "attempt_id": attempt_id
    })

def build_quality_execution_plan(
    enabled_only=True
):

    if type(enabled_only) is not bool:

        raise ValueError(
            "enabled_only must be boolean"
        )

    stages = {
        "schema_validation": [],
        "record_validation": [],
        "dataset_validation": [],
        "cross_entity_validation": [],
        "batch_validation": []
    }

    scope_stages = {
        "RECORD": "record_validation",
        "DATASET": "dataset_validation",
        "CROSS_ENTITY": "cross_entity_validation",
        "BATCH": "batch_validation"
    }

    for entity in QUALITY_ENTITY_EXECUTION_ORDER:

        rules = get_quality_rules(
            entity=entity,
            enabled_only=enabled_only
        )

        for rule in rules:

            if rule["rule_type"] == "DATA_TYPE":

                stage = "schema_validation"

            else:

                stage = scope_stages[
                    rule["scope"]
                ]

            stages[stage].append(
                rule["rule_id"]
            )

    return stages

def build_quality_numeric_literal(
    boundary,
    data_type
):

    if isinstance(
        data_type,
        (T.FloatType, T.DoubleType)
    ):

        converted = float(boundary)

        if not math.isfinite(converted):

            raise QualityEvaluationError(
                "Boundary exceeds floating-point range"
            )

        if boundary != 0 and converted == 0:

            raise QualityEvaluationError(
                "Boundary underflows floating-point range"
            )

        return F.lit(converted)

    # Preserve decimal precision for financial
    # and integral columns.

    decimal_tuple = boundary.as_tuple()

    scale = max(
        -decimal_tuple.exponent,
        0
    )

    integer_digits = max(
        len(decimal_tuple.digits)
        + decimal_tuple.exponent,
        0
    )

    precision = max(
        integer_digits + scale,
        1
    )

    if precision > 38:

        raise QualityEvaluationError(
            "Boundary exceeds Spark decimal precision"
        )

    return F.lit(
        format(boundary, "f")
    ).cast(
        T.DecimalType(precision, scale)
    )

def build_quality_outcome_expression(
    applicability,
    assertion,
    null_policy
):

    null_outcomes = {

        "FAIL": "FAIL",

        "PASS": "PASS",

        "SKIP": "SKIP",

        "EVALUATE": "ERROR"
    }

    if null_policy not in null_outcomes:

        raise QualityDispatchError(
            f"Unsupported null policy: {null_policy}"
        )

    if not isinstance(applicability, Column):

        raise QualityDispatchError(
            "Applicability must be a PySpark Column"
        )

    if not isinstance(assertion, Column):

        raise QualityDispatchError(
            "Assertion must be a PySpark Column"
        )

    return (

        F.when(
            applicability.isNull(),
            F.lit("ERROR")
        )

        .when(
            ~applicability,
            F.lit("SKIP")
        )

        .when(
            assertion.isNull(),
            F.lit(null_outcomes[null_policy])
        )

        .when(
            assertion,
            F.lit("PASS")
        )

        .otherwise(
            F.lit("FAIL")
        )
    )

def build_quality_reason_expression(
    applicability,
    assertion,
    null_policy
):

    if null_policy not in {
        "FAIL", "PASS", "SKIP", "EVALUATE"
    }:

        raise QualityDispatchError(
            "Unsupported null policy"
        )

    return (

        F.when(
            applicability.isNull(),
            F.lit("UNKNOWN_APPLICABILITY")
        )

        .when(
            ~applicability,
            F.lit("NOT_APPLICABLE")
        )

        .when(

            assertion.isNull(),

            F.lit(
                f"NULL_RESULT_{null_policy}"
            )
        )

        .when(
            assertion,
            F.lit("ASSERTION_SATISFIED")
        )

        .otherwise(
            F.lit("ASSERTION_VIOLATED")
        )
    )

def build_quality_temporal_literal(
    cutoff,
    data_type
):

    if isinstance(
        data_type,
        T.DateType
    ):

        return F.lit(
            cutoff.date()
        )

    if isinstance(
        data_type,
        T.TimestampType
    ):

        # Explicit UTC offset avoids dependence
        # on the Spark session display timezone.

        return F.lit(
            cutoff.isoformat()
        ).cast("timestamp")

    if isinstance(
        data_type,
        T.TimestampNTZType
    ):

        # NTZ values have no timezone.
        # Require an explicit timezone contract
        # before interpreting them as UTC.

        raise QualityEvaluationError(
            "NOT_FUTURE requires a timezone contract "
            "for TIMESTAMP_NTZ columns"
        )

    raise QualityEvaluationError(
        "Unsupported temporal data type"
    )

def build_quarantine_attempt_id(
    quarantine_id,
    correction_request_id
):

    identity = {

        "identity_version": "1.0.0",

        "identity_type": "QUARANTINE_REPROCESSING_ATTEMPT",

        "quarantine_id": quarantine_id,

        "correction_request_id":
            correction_request_id
    }

    return calculate_unified_checksum(
        identity
    )

def build_quarantine_create_table_ddl(role):

    if role not in QUARANTINE_PHYSICAL_TABLE_NAMES:

        raise QuarantinePhysicalSchemaError(
            "Unknown quarantine table role"
        )

    if not verify_quarantine_physical_schema_registry()[
        "valid"
    ]:

        raise QuarantinePhysicalSchemaError(
            "Physical schema integrity failure"
        )

    table_name = quote_quarantine_table_name(

        QUARANTINE_PHYSICAL_TABLE_NAMES[role]
    )

    logical_fields = (

        QUARANTINE_EXTENDED_LOGICAL_REGISTRY[
            role
        ]["fields"]
    )

    column_definitions = []

    for field in logical_fields:

        name = quote_quarantine_identifier(
            field["name"]
        )

        logical_type = resolve_quarantine_logical_type(
            field
        )

        sql_type = QUARANTINE_SQL_TYPE_REGISTRY[
            logical_type
        ]

        nullability = (

            ""

            if field["nullable"]

            else " NOT NULL"
        )

        column_definitions.append(

            f"    {name} {sql_type}{nullability}"
        )

    properties = [

        "    "

        + quote_quarantine_sql_string(key)

        + " = "

        + quote_quarantine_sql_string(value)

        for key, value in sorted(

            QUARANTINE_PHYSICAL_TABLE_PROPERTIES[
                role
            ].items()
        )
    ]

    comment = quote_quarantine_sql_string(

        QUARANTINE_PHYSICAL_TABLE_COMMENTS[role]
    )

    return (

        f"CREATE TABLE {table_name} (\n"

        + ",\n".join(column_definitions)

        + "\n)\n"

        + "USING DELTA\n"

        + f"COMMENT {comment}\n"

        + "TBLPROPERTIES (\n"

        + ",\n".join(properties)

        + "\n)"
    )

def build_quarantine_plan_evidence(
    classified_df,
    role
):

    key = QUARANTINE_PLANNING_KEYS[role]

    # Bounded driver-side evidence for synthetic testing only.
    # Larger production plans will require distributed evidence.

    evidence_limit = 1000

    rows = (

        classified_df

        .select(

            key,

            "_source_fingerprint",

            "_target_fingerprint",

            "_planned_action",

            "_planning_reason_code"
        )

        .orderBy(key)

        .limit(evidence_limit + 1)

        .collect()
    )

    if len(rows) > evidence_limit:

        raise QuarantineWritePlanningError(
            "Synthetic plan evidence limit exceeded"
        )

    evidence = [

        row.asDict()

        for row in rows
    ]

    return {

        "role": role,

        "evidence_count": len(evidence),

        "evidence_checksum":

            calculate_unified_checksum(evidence)
    }

def build_quarantine_recovery_plan(
    original_plan,
    observed_records_df,
    observed_violations_df,
    context,
    observation_verified=True
):

    require_delta_execution_context(context)

    if original_plan["contract"]["decision"] != "DRY_RUN":

        raise QuarantineDeltaPersistenceError(
            "Recovery requires an accepted insertion plan"
        )

    if original_plan["contract"]["target_type"] != "PINNED_DELTA":

        raise QuarantineDeltaPersistenceError(
            "Recovery requires the original pinned plan"
        )

    verification = verify_delta_insert_plan(
        original_plan
    )

    if not verification["valid"]:

        raise QuarantineDeltaPersistenceError(
            "Original insertion plan integrity failure"
        )

    expected_records = original_plan[
        "record_inserts_df"
    ]

    expected_violations = original_plan[
        "violation_inserts_df"
    ]

    # This initial recovery implementation is limited
    # to a previously empty target population.

    for role in ["records", "violations"]:

        provenance = original_plan[
            "contract"
        ]["target_provenance"][role]

        if provenance["record_count"] != 0:

            raise QuarantineDeltaPersistenceError(
                "Nonempty baseline recovery is not supported"
            )

    record_result = (
        reconcile_expected_insert_population(
            expected_records,
            observed_records_df,
            "records"
        )
    )

    violation_result = (
        reconcile_expected_insert_population(
            expected_violations,
            observed_violations_df,
            "violations"
        )
    )

    record_report = record_result["report"]

    violation_report = violation_result["report"]

    parent_integrity = verify_recovery_parent_integrity(
        observed_records_df,
        observed_violations_df
    )

    expected_parent_integrity = (
        verify_recovery_parent_integrity(
            expected_records,
            expected_violations
        )
    )

    if not expected_parent_integrity["valid"]:

        raise QuarantineDeltaPersistenceError(
            "Original plan contains invalid parent references"
        )

    conflicts = (

        record_report["content_conflicts"]

        + violation_report["content_conflicts"]

        + record_report["unexpected_count"]

        + violation_report["unexpected_count"]
    )

    total_missing = (

        record_report["missing_count"]

        + violation_report["missing_count"]
    )

    total_observed = (

        record_report["observed_count"]

        + violation_report["observed_count"]
    )

    # A missing record is incompatible with a verified
    # complete parent-table transaction for this plan.

    partial_parent_transaction = (

        record_report["observed_count"] > 0

        and record_report["missing_count"] > 0
    )

    partial_violation_transaction = (

        violation_report["observed_count"] > 0

        and violation_report["missing_count"] > 0
    )

    if not observation_verified:

        observed_state = "UNCERTAIN_COMMIT"

        recovery_action = "RECONCILE_BEFORE_RETRY"

    elif (

        conflicts > 0

        or not parent_integrity["valid"]

        or partial_parent_transaction

        or partial_violation_transaction
    ):

        observed_state = "RECONCILIATION_FAILED"

        recovery_action = "BLOCK_AND_INVESTIGATE"

    elif total_missing == 0:

        observed_state = "COMMITTED_VERIFIED"

        recovery_action = "NO_CHANGES"

    elif total_observed == 0:

        observed_state = "FAILED_BEFORE_WRITE"

        recovery_action = "REPLAN_FULL_INSERT"

    elif (

        record_report["complete"]

        and violation_report["observed_count"] == 0
    ):

        observed_state = "PARTIAL_COMMIT"

        recovery_action = "RECOVER_MISSING_VIOLATIONS"

    else:

        observed_state = "RECONCILIATION_FAILED"

        recovery_action = "BLOCK_AND_INVESTIGATE"

    # These are simulated observations only.
    # They are not verified Delta transaction evidence.

    recovery_allowed_in_simulation = (

        recovery_action

        in {
            "REPLAN_FULL_INSERT",
            "RECOVER_MISSING_VIOLATIONS"
        }
    )

    if recovery_action == "REPLAN_FULL_INSERT":

        recovery_records = record_result["missing_df"]

        recovery_violations = violation_result["missing_df"]

        recovery_order = [
            "records",
            "violations"
        ]

    elif recovery_action == "RECOVER_MISSING_VIOLATIONS":

        recovery_records = expected_records.limit(0)

        recovery_violations = violation_result["missing_df"]

        recovery_order = [
            "violations"
        ]

    else:

        recovery_records = expected_records.limit(0)

        recovery_violations = expected_violations.limit(0)

        recovery_order = []

    contract = {

        "framework_version":
            QUARANTINE_DELTA_PERSISTENCE_VERSION,

        "original_plan_checksum":
            original_plan["plan_checksum"],

        "execution_id":
            context["execution_id"],

        "execution_mode": "DRY_RUN",

        "observation_type": "SYNTHETIC_DATAFRAME",

        "observation_verified_in_simulation":
            observation_verified,

        "actual_delta_transaction_verified": False,

        "record_reconciliation":
            record_report,

        "violation_reconciliation":
            violation_report,

        "parent_integrity":
            parent_integrity,

        "total_conflicts": conflicts,

        "total_missing": total_missing,

        "total_observed": total_observed,

        "partial_parent_transaction":
            partial_parent_transaction,

        "partial_violation_transaction":
            partial_violation_transaction,

        "observed_state": observed_state,

        "recovery_action": recovery_action,

        "recovery_record_count":
            recovery_records.count(),

        "recovery_violation_count":
            recovery_violations.count(),

        "recovery_write_order":
            recovery_order,

        "recovery_allowed_in_simulation":
            recovery_allowed_in_simulation,

        "physical_recovery_authorized": False,

        "persistent_writes_requested": 0,

        "production_enforcement_allowed": False
    }

    return {

        "contract": contract,

        "recovery_checksum":
            calculate_unified_checksum(contract),

        "recovery_records_df":
            recovery_records,

        "recovery_violations_df":
            recovery_violations
    }

def build_quarantine_write_plan(
    prepared_batch,
    context,
    target_records_df=None,
    target_violations_df=None
):

    started = time.perf_counter()

    require_planning_context(context)

    supplied_records = target_records_df is not None

    supplied_violations = target_violations_df is not None

    if supplied_records != supplied_violations:

        raise QuarantineWritePlanningError(
            "Both synthetic target DataFrames are required"
        )

    source_records = prepared_batch["records_df"]

    source_violations = prepared_batch["violations_df"]

    source_record_count = source_records.count()

    source_violation_count = source_violations.count()

    if source_record_count != prepared_batch["record_count"]:

        raise QuarantineWritePlanningError(
            "Source record count mismatch"
        )

    if source_violation_count != prepared_batch["violation_count"]:

        raise QuarantineWritePlanningError(
            "Source violation count mismatch"
        )

    if not supplied_records:

        batch_validation = validate_prepared_quarantine_batch(
            prepared_batch
        )

        if not batch_validation["valid"]:

            raise QuarantineWritePlanningError(
                "Prepared batch validation failed"
            )

        record_target = read_quarantine_planning_target(

            "records",

            context
        )

        violation_target = read_quarantine_planning_target(

            "violations",

            context
        )

        target_records_df = record_target["df"]

        target_violations_df = violation_target["df"]

        target_type = "PINNED_DELTA"

        target_provenance = {

            "records": {

                key: value

                for key, value in record_target.items()

                if key != "df"
            },

            "violations": {

                key: value

                for key, value in violation_target.items()

                if key != "df"
            }
        }

    else:

        target_type = "SYNTHETIC_DATAFRAME"

        target_provenance = {

            "records": {

                "record_count": target_records_df.count(),

                "snapshot_type": target_type
            },

            "violations": {

                "record_count": target_violations_df.count(),

                "snapshot_type": target_type
            }
        }

    # Existing target violations must reference existing records.

    target_orphans = (

        target_violations_df

        .join(

            target_records_df.select("quarantine_id"),

            on="quarantine_id",

            how="left_anti"
        )

        .limit(1)

        .count()
    )

    if target_orphans:

        raise QuarantineWritePlanningError(
            "Target contains orphan violations"
        )

    target_entity_mismatches = (

        target_violations_df.alias("v")

        .join(

            target_records_df.alias("r"),

            F.col("v.quarantine_id")
            == F.col("r.quarantine_id")
        )

        .filter(

            ~F.col("v.entity").eqNullSafe(
                F.col("r.entity")
            )
        )

        .limit(1)

        .count()
    )

    if target_entity_mismatches:

        raise QuarantineWritePlanningError(
            "Target contains parent entity mismatches"
        )

    classified_records = classify_quarantine_write_actions(

        source_records,

        target_records_df,

        "records",

        context
    )

    classified_records = detect_source_occurrence_conflicts(

        classified_records,

        target_records_df
    )

    effective_parents = build_effective_quarantine_parents(

        classified_records,

        target_records_df
    )

    classified_violations = classify_quarantine_write_actions(

        source_violations,

        target_violations_df,

        "violations",

        context
    )

    classified_violations = apply_violation_parent_validation(

        classified_violations,

        effective_parents,

        classified_records
    )

    record_summary = summarize_quarantine_write_actions(

        classified_records,

        source_record_count
    )

    violation_summary = summarize_quarantine_write_actions(

        classified_violations,

        source_violation_count
    )

    total_inserts = (

        record_summary["planned_inserts"]

        + violation_summary["planned_inserts"]
    )

    total_no_changes = (

        record_summary["planned_no_changes"]

        + violation_summary["planned_no_changes"]
    )

    total_conflicts = (

        record_summary["planned_conflicts"]

        + violation_summary["planned_conflicts"]
    )

    if total_conflicts > 0:

        decision = "REJECTED_BEFORE_WRITE"

    elif total_inserts == 0:

        decision = "NO_CHANGES"

    else:

        decision = "DRY_RUN"

    # Existing parent records must not receive new violations
    # until lifecycle and aggregate-count updates are implemented.

    new_violations_for_existing_records = (

        classified_violations

        .filter(
            F.col("_planned_action") == "INSERT"
        )

        .join(

            target_records_df.select("quarantine_id"),

            on="quarantine_id",

            how="inner"
        )

        .count()
    )

    lifecycle_update_required = (

        new_violations_for_existing_records > 0
    )

    if lifecycle_update_required:

        decision = "REJECTED_BEFORE_WRITE"

    # Verify new parent records have the expected child population.

    new_parent_counts = (

        classified_records

        .filter(
            F.col("_planned_action") == "INSERT"
        )

        .select(

            "quarantine_id",

            "violation_count"
        )
    )

    planned_child_counts = (

        classified_violations

        .filter(
            F.col("_planned_action") == "INSERT"
        )

        .groupBy("quarantine_id")

        .agg(

            F.count("*").alias(
                "_planned_child_count"
            )
        )
    )

    new_parent_count_mismatches = (

        new_parent_counts

        .join(

            planned_child_counts,

            on="quarantine_id",

            how="left"
        )

        .filter(

            F.col("violation_count")

            != F.coalesce(

                F.col("_planned_child_count"),

                F.lit(0)
            )
        )

        .count()
    )

    if new_parent_count_mismatches:

        decision = "REJECTED_BEFORE_WRITE"

    record_evidence = build_quarantine_plan_evidence(

        classified_records,

        "records"
    )

    violation_evidence = build_quarantine_plan_evidence(

        classified_violations,

        "violations"
    )

    planned_roles = [

        role

        for role in ["records", "violations"]

        if (

            record_summary["planned_inserts"]

            if role == "records"

            else violation_summary["planned_inserts"]
        ) > 0
    ]

    # An empty write order is valid when no writes are planned.

    if not planned_roles:

        order_valid = total_inserts == 0

    else:

        write_order_validation = (
            validate_quarantine_write_order(
                planned_roles
            )
        )

        if isinstance(write_order_validation, dict):

            order_valid = write_order_validation.get(
                "valid",
                False
            )

        else:

            order_valid = bool(write_order_validation)

    if not order_valid:

        raise QuarantineWritePlanningError(
            "Invalid planned write dependency order"
        )

    contract = {

        "planning_version":

            QUARANTINE_WRITE_PLANNING_VERSION,

        "execution_id": context["execution_id"],

        "execution_mode": "DRY_RUN",

        "target_type": target_type,

        "target_provenance": target_provenance,

        "policy_checksum":

            QUARANTINE_WRITE_PLANNING_POLICY_CHECKSUM,

        "registry_checksum":

            QUARANTINE_PLANNING_REGISTRY_CHECKSUM,

        "preparation_checksum":

            QUARANTINE_PREPARATION_INTEGRATION_CHECKSUM,

        "record_summary": record_summary,

        "violation_summary": violation_summary,

        "record_evidence": record_evidence,

        "violation_evidence": violation_evidence,

        "total_planned_inserts": total_inserts,

        "total_planned_no_changes": total_no_changes,

        "total_planned_conflicts": total_conflicts,

        "new_violations_for_existing_records":

            new_violations_for_existing_records,

        "lifecycle_update_required":

            lifecycle_update_required,

        "new_parent_count_mismatches":

            new_parent_count_mismatches,

        "planned_write_order": planned_roles,

        "write_order_valid": order_valid,

        "decision": decision,

        "plan_acceptable":

            decision in {"DRY_RUN", "NO_CHANGES"},

        "physical_write_authorized": False,

        "persistent_writes_requested": 0,

        "production_enforcement_allowed": False
    }

    return {

        "contract": contract,

        "plan_checksum":

            calculate_unified_checksum(contract),

        "classified_records_df": classified_records,

        "classified_violations_df": classified_violations,

        "record_inserts_df": (

            classified_records

            .filter(
                F.col("_planned_action") == "INSERT"
            )

            .select(*source_records.columns)
        ),

        "violation_inserts_df": (

            classified_violations

            .filter(
                F.col("_planned_action") == "INSERT"
            )

            .select(*source_violations.columns)
        ),

        "duration_seconds":

            round(
                time.perf_counter() - started,
                4
            )
    }

def build_record_quality_evaluation(
    df,
    rule,
    context,
    trusted_custom_expression=None
):

    dispatched = dispatch_record_quality_expression(

        df,

        rule,

        context,

        trusted_custom_expression
    )

    applicability = dispatched[
        "applicability"
    ]

    assertion = dispatched[
        "assertion"
    ]

    outcome = build_quality_outcome_expression(

        applicability,

        assertion,

        rule["null_policy"]
    )

    reason = build_quality_reason_expression(

        applicability,

        assertion,

        rule["null_policy"]
    )

    visible_assertion = (

        F.when(
            applicability,
            assertion
        )

        .otherwise(
            F.lit(None).cast("boolean")
        )
    )

    return F.struct(

        F.lit(
            rule["rule_id"]
        ).alias("rule_id"),

        F.lit(
            rule["entity"]
        ).alias("entity"),

        F.lit(
            rule["rule_type"]
        ).alias("rule_type"),

        F.lit(
            rule["severity"]
        ).alias("severity"),

        F.lit(
            rule["failure_action"]
        ).alias("failure_action"),

        F.lit(
            rule["null_policy"]
        ).alias("null_policy"),

        applicability.alias("applicable"),

        visible_assertion.alias("raw_result"),

        outcome.alias("outcome"),

        reason.alias("reason_code"),

        F.lit(
            context["evaluation_id"]
        ).alias("evaluation_id"),

        F.lit(
            context["registry_checksum"]
        ).alias("registry_checksum"),

        F.lit("SHADOW").alias(
            "execution_mode"
        ),

        F.lit(False).alias(
            "enforcement_applied"
        )
    )

def build_refund_chronology_expression(
    df,
    payment_column="payment_date",
    refund_column="refund_date"
):

    chronology = build_timestamp_order_expression(
        df=df,
        earlier_column=payment_column,
        later_column=refund_column,
        allow_equal=True
    )

    payment = resolve_quality_column(
        df,
        payment_column
    )

    refund = resolve_quality_column(
        df,
        refund_column
    )

    return (

        F.when(
            refund.isNull(),
            F.lit(None).cast("boolean")
        )

        .when(
            payment.isNull(),
            F.lit(False)
        )

        .otherwise(chronology)
    )

def build_regex_expression(
    df,
    column_name,
    pattern
):

    column = resolve_quality_column(
        df,
        column_name,
        require_string=True
    )

    validated_pattern = (
        validate_quality_regex_pattern(pattern)
    )

    return column.rlike(
        validated_pattern
    )

def build_registered_comparison(
    df,
    specification
):

    if not isinstance(specification, dict):

        raise QualityDispatchError(
            "Comparison specification must be a dictionary"
        )

    column = specification.get("column")

    operator = normalize_registered_operator(
        specification.get("operator")
    )

    has_value = "value" in specification

    has_reference = (
        "reference_column" in specification
    )

    if has_value == has_reference:

        raise QualityDispatchError(
            "Exactly one value or reference column is required"
        )

    if has_reference:

        return build_column_comparison_expression(
            df,
            column,
            specification["reference_column"],
            operator
        )

    return build_literal_comparison_expression(
        df,
        column,
        operator,
        specification["value"]
    )

def build_registered_conditional_assertion(
    df,
    rule
):

    parameters = rule["parameters"]

    rule_type = rule["rule_type"]

    applicability = build_registered_comparison(
        df,
        parameters["condition"]
    )

    if rule_type == "CONDITIONAL_REQUIRED":

        targets = validate_conditional_target_columns(
            df,
            parameters["required_columns"]
        )

        assertions = [

            resolve_quality_column(
                df,
                column
            ).isNotNull()

            for column in targets
        ]

    elif rule_type == "CONDITIONAL_NULL":

        targets = validate_conditional_target_columns(
            df,
            parameters["null_columns"]
        )

        assertions = [

            resolve_quality_column(
                df,
                column
            ).isNull()

            for column in targets
        ]

    elif rule_type == "CONDITIONAL_EXPRESSION":

        if Decimal(
            str(parameters.get(
                "absolute_tolerance",
                "0.00"
            ))
        ) != Decimal("0.00"):

            raise QualityDispatchError(
                "Nonzero conditional tolerance "
                "is not supported"
            )

        specifications = parameters.get(
            "assertions"
        )

        if (
            not isinstance(specifications, list)
            or not specifications
        ):

            raise QualityDispatchError(
                "Conditional assertions are required"
            )

        assertions = [

            build_registered_comparison(
                df,
                specification
            )

            for specification in specifications
        ]

    else:

        raise QualityDispatchError(
            "Unsupported conditional rule type"
        )

    assertion = combine_quality_boolean_expressions(

        df,

        assertions,

        logical_operator=parameters.get(
            "logical_operator",
            "AND"
        )
    )

    return {
        "applicability": applicability,
        "assertion": assertion
    }

def build_safe_financial_amount(
    expression,
    rounding_mode
):

    rounded = build_financial_rounding_expression(
        expression,
        rounding_mode
    )

    # Spark 4.x try_cast returns NULL when the result
    # cannot be represented as Decimal(18,2).
    # This is classified as an evaluation error.

    return rounded.try_cast(
        FINANCIAL_MONEY_TYPE
    )

def build_string_length_expression(
    df,
    column_name,
    min_length=None,
    max_length=None
):

    boundaries = (
        validate_string_length_parameters(
            min_length=min_length,
            max_length=max_length
        )
    )

    column = resolve_quality_column(
        df,
        column_name,
        require_string=True
    )

    length_expression = F.length(column)

    conditions = []

    if boundaries["min_length"] is not None:

        conditions.append(
            length_expression
            >= boundaries["min_length"]
        )

    if boundaries["max_length"] is not None:

        conditions.append(
            length_expression
            <= boundaries["max_length"]
        )

    return reduce(
        lambda left, right: left & right,
        conditions
    )

def build_timestamp_order_expression(
    df,
    earlier_column,
    later_column,
    allow_equal=True
):

    validate_timestamp_order_parameters(
        df=df,
        earlier_column=earlier_column,
        later_column=later_column,
        allow_equal=allow_equal
    )

    earlier = resolve_quality_column(
        df,
        earlier_column
    )

    later = resolve_quality_column(
        df,
        later_column
    )

    if allow_equal:

        return later >= earlier

    return later > earlier

def build_unified_diagnostic_route(rule_id):

    if rule_id not in (
        UNIFIED_FINANCIAL_DIAGNOSTIC_IDS
    ):

        raise UnifiedRoutingError(
            f"Unknown diagnostic rule: {rule_id}"
        )

    return {

        "rule_id": rule_id,

        "entity": "payments",

        "rule_type": "SHADOW_DIAGNOSTIC",

        "scope": "RECORD",

        "rule_source": "SHADOW_DIAGNOSTIC",

        "evaluator_family":
            "FINANCIAL_VALIDATION",

        "execution_route":
            "PAYMENT_BUSINESS_SUITE",

        "result_grain": "RECORD",

        "severity": "INFO",

        "configured_failure_action":
            "LOG_ONLY",

        "null_policy": "EVALUATE",

        "rule_version": "1.0.0",

        "routing_version":
            UNIFIED_ROUTING_VERSION,

        "execution_readiness":
            "EXISTING_SHADOW_EVALUATOR",

        "canonical_owner": True,

        "registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,

        "enforcement_allowed": False
    }

def build_unified_registered_route(rule_id):

    if rule_id not in QUALITY_RULE_INDEX:

        raise UnifiedRoutingError(
            f"Unknown registered rule: {rule_id}"
        )

    rule = get_quality_rule(rule_id)

    owners = [

        family

        for family, rule_ids in
        UNIFIED_CANONICAL_OWNERSHIP.items()

        if rule_id in rule_ids
    ]

    if len(owners) != 1:

        raise UnifiedRoutingError(

            f"Rule must have exactly one owner: "
            f"{rule_id}",

            {"owners": owners}
        )

    family = owners[0]

    if family == "FINANCIAL_VALIDATION":

        execution_route = (
            UNIFIED_FINANCIAL_EXECUTION_ROUTES[
                rule_id
            ]
        )

    elif family == "REFERENTIAL_INTEGRITY":

        relationship_ids = [

            relationship_id

            for relationship_id, contract in
            RELATIONSHIP_REGISTRY.items()

            if contract["rule_id"] == rule_id
        ]

        if len(relationship_ids) != 1:

            raise UnifiedRoutingError(
                f"Invalid relationship route: {rule_id}"
            )

        execution_route = relationship_ids[0]

    else:

        execution_route = rule_id

    result_grain = (

        "DATASET"

        if family == "SCHEMA_VALIDATION"

        else "RECORD"
    )

    return {

        "rule_id": rule_id,

        "entity": rule["entity"],

        "rule_type": rule["rule_type"],

        "scope": rule["scope"],

        "rule_source": "REGISTERED_RULE",

        "evaluator_family": family,

        "execution_route": execution_route,

        "result_grain": result_grain,

        "severity": rule["severity"],

        "configured_failure_action":
            rule["failure_action"],

        "null_policy":
            rule["null_policy"],

        "rule_version":
            rule["rule_version"],

        "routing_version":
            UNIFIED_ROUTING_VERSION,

        "execution_readiness":
            UNIFIED_FAMILY_READINESS[family],

        "canonical_owner": True,

        "registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,

        "enforcement_allowed": False
    }

def build_unified_snapshot_provenance():

    return {

        entity: {

            "table_name":
                SILVER_BASELINE_REPORTS[
                    entity
                ]["table_name"],

            "table_id":
                SILVER_BASELINE_REPORTS[
                    entity
                ]["table_id"],

            "delta_version":
                SILVER_BASELINE_REPORTS[
                    entity
                ]["delta_version"],

            "expected_records":
                SILVER_BASELINE_REPORTS[
                    entity
                ]["actual_records"]
        }

        for entity in ENTITIES
    }

def build_uniqueness_key_conditions(
    df,
    key_columns
):

    null_condition = F.lit(False)

    blank_condition = F.lit(False)

    for column_name in key_columns:

        column = uniqueness_column(column_name)

        null_condition = (

            null_condition | column.isNull()
        )

        if isinstance(

            df.schema[column_name].dataType,

            T.StringType
        ):

            is_blank = (

                F.length(

                    F.regexp_replace(

                        column,

                        UNIQUENESS_WHITESPACE_PATTERN,

                        ""
                    )

                ) == 0
            )

            blank_condition = (

                blank_condition

                | F.coalesce(
                    is_blank,
                    F.lit(False)
                )
            )

    return {

        "null_condition": null_condition,

        "blank_condition": blank_condition
    }

def build_verified_record_evaluation(
    df,
    rule,
    context,
    allow_test_rule=False,
    trusted_custom_expression=None
):

    validate_regression_dispatch_integrity(
        rule,
        context,
        allow_test_rule=allow_test_rule
    )

    if (
        trusted_custom_expression is not None
        and rule["rule_type"] != "CUSTOM_EXPRESSION"
    ):

        raise QualityDispatchError(
            "Custom expression supplied for "
            "a non-custom rule"
        )

    return build_record_quality_evaluation(
        df,
        rule,
        context,
        trusted_custom_expression
    )

def calculate_financial_dispatch_checksum(value):

    return hashlib.sha256(
        canonical_financial_dispatch_json(value)
        .encode("utf-8")
    ).hexdigest()

def calculate_gate_checksum(value):

    serialized = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str
    )

    return hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()

def calculate_payment_overlay_checksum(registry):

    payload = json.dumps(
        registry,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()

def calculate_percentage(numerator, denominator):

    if denominator == 0:
        return None

    return round(
        numerator * 100.0 / denominator,
        4
    )

def calculate_quality_registry_checksum(registry):

    payload = canonical_quality_registry_json(
        registry
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()

def calculate_quality_temporal_cutoff(
    reference_time,
    tolerance_seconds=0
):

    reference = normalize_temporal_reference_time(
        reference_time
    )

    tolerance = validate_future_tolerance(
        tolerance_seconds
    )

    try:

        cutoff = reference + timedelta(
            seconds=tolerance
        )

    except OverflowError as exc:

        raise QualityEvaluationError(
            "Temporal cutoff exceeds supported range"
        ) from exc

    return cutoff

def calculate_relationship_registry_checksum(
    registry
):

    canonical_json = (
        canonical_relationship_registry_json(
            registry
        )
    )

    return hashlib.sha256(

        canonical_json.encode("utf-8")

    ).hexdigest()

def calculate_unified_checksum(value):

    return hashlib.sha256(

        canonical_unified_json(value).encode(
            "utf-8"
        )

    ).hexdigest()

def canonical_correction_payload(payload):

    if not isinstance(payload, dict):

        raise QuarantineReprocessingError(
            "Corrected payload must be a dictionary"
        )

    try:

        payload_json = json.dumps(

            payload,

            sort_keys=True,

            separators=(",", ":"),

            ensure_ascii=False,

            allow_nan=False
        )

    except (TypeError, ValueError) as exc:

        raise QuarantineReprocessingError(
            "Corrected payload is not valid JSON"
        ) from exc

    return {

        "payload_json": payload_json,

        "payload_checksum":
            reprocessing_sha256(payload_json)
    }

def canonical_financial_dispatch_json(value):

    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False
    )

def canonical_preparation_json(value):

    try:

        return json.dumps(

            value,

            sort_keys=True,

            separators=(",", ":"),

            ensure_ascii=False,

            allow_nan=False,

            default=preparation_json_default
        )

    except (TypeError, ValueError) as exc:

        raise QuarantinePreparationError(
            "Canonical serialization failed"
        ) from exc

def canonical_quality_registry_json(registry):

    normalized = {
        entity: sorted(
            deepcopy(rules),
            key=lambda rule: rule["rule_id"]
        )
        for entity, rules in registry.items()
    }

    return json.dumps(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False
    )

def canonical_relationship_registry_json(
    registry
):

    return json.dumps(

        registry,

        sort_keys=True,

        separators=(",", ":"),

        ensure_ascii=False,

        allow_nan=False
    )

def canonical_unified_json(value):

    return json.dumps(

        value,

        sort_keys=True,

        separators=(",", ":"),

        ensure_ascii=False,

        allow_nan=False
    )

def classify_quality_task_completion(
    evaluator_family,
    evaluation_summary
):

    if evaluator_family not in (
        UNIFIED_PLANNER_FAMILIES
    ):

        raise UnifiedPlannerError(
            "Unsupported evaluator family"
        )

    required = {

        "PASS",

        "FAIL",

        "SKIP",

        "ERROR",

        "batch_blocking_failures",

        "expected_evaluations",

        "coverage_verified"
    }

    if not isinstance(evaluation_summary, dict):

        raise UnifiedPlannerError(
            "Invalid task evaluation summary"
        )

    if not required.issubset(evaluation_summary):

        raise UnifiedPlannerError(
            "Incomplete task evaluation summary"
        )

    numeric_fields = required - {
        "coverage_verified"
    }

    for field in numeric_fields:

        value = evaluation_summary[field]

        if type(value) is not int or value < 0:

            raise UnifiedPlannerError(
                f"Invalid evaluation count: {field}"
            )

    if type(
        evaluation_summary["coverage_verified"]
    ) is not bool:

        raise UnifiedPlannerError(
            "Invalid coverage flag"
        )

    total = sum(

        evaluation_summary[outcome]

        for outcome in [
            "PASS", "FAIL", "SKIP", "ERROR"
        ]
    )

    if (

        evaluation_summary["batch_blocking_failures"]

        > evaluation_summary["FAIL"]
    ):

        raise UnifiedPlannerError(
            "Batch blocking failures exceed failures"
        )

    if (

        total != evaluation_summary[
            "expected_evaluations"
        ]

        or not evaluation_summary[
            "coverage_verified"
        ]
    ):

        return {

            "status": "FAILED",

            "reason_code":
                "INCOMPLETE_EVALUATION_COVERAGE"
        }

    if evaluation_summary["ERROR"] > 0:

        return {

            "status": "FAILED",

            "reason_code":
                "EVALUATION_EXECUTION_ERROR"
        }

    if evaluator_family == "SCHEMA_VALIDATION":

        if (

            total == 0

            or evaluation_summary["PASS"] != total
        ):

            return {

                "status": "FAILED",

                "reason_code":
                    "SCHEMA_PREREQUISITE_NOT_SATISFIED"
            }

    if evaluation_summary[
        "batch_blocking_failures"
    ] > 0:

        return {

            "status": "FAILED",

            "reason_code":
                "BATCH_BLOCKING_QUALITY_FAILURE"
        }

    return {

        "status": "SUCCEEDED",

        "reason_code":
            "EVALUATION_COMPLETED"
    }

def classify_quarantine_write_actions(
    source_df,
    target_df,
    role,
    context
):

    require_planning_context(context)

    validate_planning_dataframe(

        source_df,

        role,

        "source"
    )

    validate_planning_dataframe(

        target_df,

        role,

        "target"
    )

    key = QUARANTINE_PLANNING_KEYS[role]

    source = build_planning_fingerprint(

        source_df,

        role

    ).alias("s")

    target = build_planning_fingerprint(

        target_df,

        role

    ).alias("t")

    joined = source.join(

        target,

        F.col(f"s.{key}") == F.col(f"t.{key}"),

        "left"
    )

    # Exact null-safe comparison is authoritative.
    # The fingerprint is retained as supporting evidence.

    same_content = F.lit(True)

    for field in QUARANTINE_IMMUTABLE_FIELDS[role]:

        same_content = (

            same_content

            & F.col(f"s.{field}").eqNullSafe(
                F.col(f"t.{field}")
            )
        )

    classified = joined.select(

        *[

            F.col(f"s.{field}").alias(field)

            for field in source_df.columns
        ],

        F.col(
            "s._planning_fingerprint"
        ).alias("_source_fingerprint"),

        F.col(
            "t._planning_fingerprint"
        ).alias("_target_fingerprint"),

        F.when(

            F.col(f"t.{key}").isNull(),

            F.lit("INSERT")

        ).when(

            same_content,

            F.lit("NO_CHANGES")

        ).otherwise(

            F.lit("CONFLICT")

        ).alias("_planned_action"),

        F.when(

            F.col(f"t.{key}").isNull(),

            F.lit("NEW_IDENTIFIER")

        ).when(

            same_content,

            F.lit("IMMUTABLE_CONTENT_MATCH")

        ).otherwise(

            F.lit("IMMUTABLE_CONTENT_MISMATCH")

        ).alias("_planning_reason_code")
    )

    return classified

def combine_parent_key_conditions(
    conditions
):

    return reduce(

        lambda left, right: left | right,

        conditions,

        F.lit(False)
    )

def combine_quality_boolean_expressions(
    df,
    expressions,
    logical_operator="AND"
):

    if logical_operator not in {"AND", "OR"}:

        raise QualityEvaluationError(
            "Unsupported logical operator"
        )

    if (
        not isinstance(expressions, (list, tuple))
        or not expressions
    ):

        raise QualityEvaluationError(
            "At least one boolean expression is required"
        )

    validated = [

        validate_quality_boolean_expression(
            df,
            expression
        )

        for expression in expressions
    ]

    reducer = (
        and_
        if logical_operator == "AND"
        else or_
    )

    return reduce(
        reducer,
        validated
    )

def compare_created_table_schema(
    expected_schema,
    actual_schema
):

    expected = creation_schema_signature(
        expected_schema
    )

    actual = creation_schema_signature(
        actual_schema
    )

    issues = []

    if len(expected) != len(actual):

        issues.append(
            "FIELD_COUNT_MISMATCH"
        )

    if [

        field["name"]
        for field in expected

    ] != [

        field["name"]
        for field in actual

    ]:

        issues.append(
            "FIELD_ORDER_OR_NAME_MISMATCH"
        )

    actual_by_name = {

        field["name"]: field

        for field in actual
    }

    for field in expected:

        name = field["name"]

        if name not in actual_by_name:

            issues.append(
                f"MISSING_FIELD:{name}"
            )

            continue

        actual_field = actual_by_name[name]

        if field["data_type"] != actual_field["data_type"]:

            issues.append(
                f"DATA_TYPE_MISMATCH:{name}"
            )

        if field["nullable"] != actual_field["nullable"]:

            issues.append(
                f"NULLABILITY_MISMATCH:{name}"
            )

    return {

        "valid": len(issues) == 0,

        "expected_fields": len(expected),

        "actual_fields": len(actual),

        "issues": issues
    }

def compare_dataset_data_types(
    expected_type,
    actual_type
):

    return (

        dataset_data_type_signature(expected_type)

        == dataset_data_type_signature(actual_type)
    )

def compare_dataset_schemas(
    expected_schema,
    actual_schema
):

    if not isinstance(expected_schema, T.StructType):

        raise DatasetSchemaError(
            "Expected schema must be StructType"
        )

    if not isinstance(actual_schema, T.StructType):

        raise DatasetSchemaError(
            "Actual schema must be StructType"
        )

    expected_names = expected_schema.fieldNames()

    actual_names = actual_schema.fieldNames()

    expected_counts = Counter(expected_names)

    actual_counts = Counter(actual_names)

    if any(

        count > 1

        for count in expected_counts.values()
    ):

        raise DatasetSchemaContractError(
            "Expected schema contains duplicate columns"
        )

    expected_fields = {

        field.name: field

        for field in expected_schema.fields
    }

    actual_fields = {

        field.name: field

        for field in actual_schema.fields

        if actual_counts[field.name] == 1
    }

    issues = []

    missing_columns = sorted(

        set(expected_names)

        - set(actual_names)
    )

    unexpected_columns = sorted(

        set(actual_names)

        - set(expected_names)
    )

    duplicate_columns = sorted(

        name

        for name, count in actual_counts.items()

        if count > 1
    )

    casefold_groups = {}

    for name in actual_names:

        casefold_groups.setdefault(

            name.casefold(),

            []
        ).append(name)

    case_collisions = {

        name: sorted(set(values))

        for name, values in casefold_groups.items()

        if len(set(values)) > 1
    }

    for name in missing_columns:

        issues.append(

            create_dataset_schema_issue(

                "MISSING_COLUMN",

                name,

                "PRESENT",

                "MISSING",

                DATASET_SCHEMA_POLICY[
                    "missing_columns_block"
                ]
            )
        )

    for name in unexpected_columns:

        issues.append(

            create_dataset_schema_issue(

                "UNEXPECTED_COLUMN",

                name,

                "ABSENT",

                "PRESENT",

                DATASET_SCHEMA_POLICY[
                    "unexpected_columns_block"
                ]
            )
        )

    for name in duplicate_columns:

        issues.append(

            create_dataset_schema_issue(

                "DUPLICATE_COLUMN",

                name,

                1,

                actual_counts[name],

                DATASET_SCHEMA_POLICY[
                    "duplicate_columns_block"
                ]
            )
        )

    for name, values in case_collisions.items():

        issues.append(

            create_dataset_schema_issue(

                "CASE_INSENSITIVE_COLUMN_COLLISION",

                name,

                "UNAMBIGUOUS_COLUMN_NAME",

                values,

                DATASET_SCHEMA_POLICY[
                    "case_insensitive_collisions_block"
                ]
            )
        )

    comparable_columns = sorted(

        set(expected_fields)

        & set(actual_fields)
    )

    matching_type_columns = []

    mismatched_type_columns = []

    for name in comparable_columns:

        expected_field = expected_fields[name]

        actual_field = actual_fields[name]

        expected_type = expected_field.dataType

        actual_type = actual_field.dataType

        if compare_dataset_data_types(
            expected_type,
            actual_type
        ):

            matching_type_columns.append(name)

        else:

            mismatched_type_columns.append(name)

            if (

                isinstance(expected_type, T.DecimalType)

                and isinstance(actual_type, T.DecimalType)
            ):

                issue_code = (
                    "DECIMAL_PRECISION_SCALE_MISMATCH"
                )

            else:

                issue_code = "DATA_TYPE_MISMATCH"

            issues.append(

                create_dataset_schema_issue(

                    issue_code,

                    name,

                    expected_type.simpleString(),

                    actual_type.simpleString(),

                    True
                )
            )

        if (

            expected_field.nullable

            != actual_field.nullable
        ):

            issues.append(

                create_dataset_schema_issue(

                    "NULLABILITY_MISMATCH",

                    name,

                    expected_field.nullable,

                    actual_field.nullable,

                    DATASET_SCHEMA_POLICY[
                        "nullability_mismatch_block"
                    ]
                )
            )

        issues.extend(

            compare_nested_schema_nullability(

                expected_type,

                actual_type,

                name
            )
        )

        if (

            expected_field.metadata

            != actual_field.metadata
        ):

            issues.append(

                create_dataset_schema_issue(

                    "COLUMN_METADATA_MISMATCH",

                    name,

                    "EXPECTED_METADATA",

                    "DIFFERENT_METADATA",

                    DATASET_SCHEMA_POLICY[
                        "metadata_mismatch_block"
                    ]
                )
            )

    same_column_population = (

        expected_counts == actual_counts
    )

    column_order_matches = (

        expected_names == actual_names
    )

    if (

        same_column_population

        and not column_order_matches
    ):

        issues.append(

            create_dataset_schema_issue(

                "COLUMN_ORDER_MISMATCH",

                None,

                expected_names,

                actual_names,

                DATASET_SCHEMA_POLICY[
                    "column_order_mismatch_block"
                ]
            )
        )

    blocking_issues = [

        issue

        for issue in issues

        if issue["blocking"]
    ]

    diagnostic_issues = [

        issue

        for issue in issues

        if not issue["blocking"]
    ]

    compatible = not blocking_issues

    exact_schema_match = (

        expected_schema.jsonValue()

        == actual_schema.jsonValue()
    )

    return {

        "expected_column_count":
            len(expected_names),

        "actual_column_count":
            len(actual_names),

        "comparable_column_count":
            len(comparable_columns),

        "matching_type_column_count":
            len(matching_type_columns),

        "mismatched_type_column_count":
            len(mismatched_type_columns),

        "matching_type_columns":
            matching_type_columns,

        "mismatched_type_columns":
            mismatched_type_columns,

        "missing_columns":
            missing_columns,

        "unexpected_columns":
            unexpected_columns,

        "duplicate_columns":
            duplicate_columns,

        "case_collisions":
            case_collisions,

        "column_order_matches":
            column_order_matches,

        "exact_schema_match":
            exact_schema_match,

        "issues":
            issues,

        "blocking_issue_count":
            len(blocking_issues),

        "diagnostic_issue_count":
            len(diagnostic_issues),

        "blocking_issue_codes": sorted({

            issue["issue_code"]

            for issue in blocking_issues
        }),

        "diagnostic_issue_codes": sorted({

            issue["issue_code"]

            for issue in diagnostic_issues
        }),

        "schema_compatible":
            compatible,

        "outcome":
            "PASS" if compatible else "FAIL",

        "reason_code": (

            "SCHEMA_INCOMPATIBLE"

            if not compatible

            else (

                "SCHEMA_COMPATIBLE_WITH_DIAGNOSTICS"

                if diagnostic_issues

                else "SCHEMA_COMPATIBLE"
            )
        ),

        "dependent_execution_allowed":
            compatible
    }

def compare_nested_schema_nullability(
    expected_type,
    actual_type,
    path
):

    issues = []

    if (

        isinstance(expected_type, T.StructType)

        and isinstance(actual_type, T.StructType)
    ):

        actual_counts = Counter(
            actual_type.fieldNames()
        )

        actual_fields = {

            field.name: field

            for field in actual_type.fields

            if actual_counts[field.name] == 1
        }

        for expected_field in expected_type.fields:

            name = expected_field.name

            if name not in actual_fields:
                continue

            actual_field = actual_fields[name]

            field_path = f"{path}.{name}"

            if (

                expected_field.nullable

                != actual_field.nullable
            ):

                issues.append(

                    create_dataset_schema_issue(

                        "NESTED_NULLABILITY_MISMATCH",

                        field_path,

                        expected_field.nullable,

                        actual_field.nullable,

                        DATASET_SCHEMA_POLICY[
                            "nullability_mismatch_block"
                        ]
                    )
                )

            issues.extend(

                compare_nested_schema_nullability(

                    expected_field.dataType,

                    actual_field.dataType,

                    field_path
                )
            )

    elif (

        isinstance(expected_type, T.ArrayType)

        and isinstance(actual_type, T.ArrayType)
    ):

        if (

            expected_type.containsNull

            != actual_type.containsNull
        ):

            issues.append(

                create_dataset_schema_issue(

                    "ARRAY_NULLABILITY_MISMATCH",

                    path,

                    expected_type.containsNull,

                    actual_type.containsNull,

                    DATASET_SCHEMA_POLICY[
                        "nullability_mismatch_block"
                    ]
                )
            )

        issues.extend(

            compare_nested_schema_nullability(

                expected_type.elementType,

                actual_type.elementType,

                f"{path}[]"
            )
        )

    elif (

        isinstance(expected_type, T.MapType)

        and isinstance(actual_type, T.MapType)
    ):

        if (

            expected_type.valueContainsNull

            != actual_type.valueContainsNull
        ):

            issues.append(

                create_dataset_schema_issue(

                    "MAP_NULLABILITY_MISMATCH",

                    path,

                    expected_type.valueContainsNull,

                    actual_type.valueContainsNull,

                    DATASET_SCHEMA_POLICY[
                        "nullability_mismatch_block"
                    ]
                )
            )

        issues.extend(

            compare_nested_schema_nullability(

                expected_type.keyType,

                actual_type.keyType,

                f"{path}.key"
            )
        )

        issues.extend(

            compare_nested_schema_nullability(

                expected_type.valueType,

                actual_type.valueType,

                f"{path}.value"
            )
        )

    return issues

def compare_quarantine_dataframes(
    expected_df,
    actual_df,
    role,
    immutable_only=False
):

    validate_planning_dataframe(
        expected_df,
        role,
        "expected_reconciliation"
    )

    validate_planning_dataframe(
        actual_df,
        role,
        "actual_reconciliation"
    )

    if immutable_only:

        columns = QUARANTINE_IMMUTABLE_FIELDS[role]

    else:

        columns = (
            PREPARATION_PHYSICAL_SCHEMAS[role]
            .fieldNames()
        )

    expected = expected_df.select(*columns)

    actual = actual_df.select(*columns)

    missing = expected.exceptAll(actual).count()

    unexpected = actual.exceptAll(expected).count()

    expected_count = expected.count()

    actual_count = actual.count()

    return {

        "role": role,

        "comparison_mode":
            "IMMUTABLE_ONLY"
            if immutable_only
            else "FULL_ROW",

        "expected_count": expected_count,

        "actual_count": actual_count,

        "missing_rows": missing,

        "unexpected_rows": unexpected,

        "exact_match":
            missing == 0
            and unexpected == 0
            and expected_count == actual_count
    }

def correction_changed_columns(
    original_payload,
    corrected_payload
):

    if set(original_payload) != set(corrected_payload):

        raise QuarantineReprocessingError(
            "Correction cannot add or remove payload fields"
        )

    return sorted([

        column

        for column in original_payload

        if canonical_unified_json(
            original_payload[column]
        )

        != canonical_unified_json(
            corrected_payload[column]
        )
    ])

def count_condition(condition, alias):

    return F.coalesce(
        F.sum(
            F.when(condition, 1).otherwise(0)
        ),
        F.lit(0)
    ).cast("long").alias(alias)

def create_dataset_schema_issue(
    issue_code,
    column_name,
    expected,
    actual,
    blocking
):

    return {

        "issue_code": issue_code,

        "column_name": column_name,

        "expected": expected,

        "actual": actual,

        "blocking": bool(blocking)
    }

def create_financial_dispatch_context(
    route_id,
    execution_mode="SHADOW"
):

    route = get_financial_dispatch_route(
        route_id
    )

    if execution_mode not in (
        FINANCIAL_DISPATCH_SUPPORTED_MODES
    ):

        raise FinancialDispatchError(
            f"Unsupported execution mode: "
            f"{execution_mode}"
        )

    snapshot_contexts = {}

    if execution_mode == "SHADOW":

        for entity in route["required_entities"]:

            snapshot_contexts[entity] = (
                get_quality_evaluation_context(entity)
            )

    return {
        "dispatch_id": str(uuid4()),
        "quality_run_id": QUALITY_RUN_ID,
        "route_id": route_id,
        "entity": route["entity"],
        "execution_mode": execution_mode,
        "reference_scope": (
            "PINNED_SILVER_SNAPSHOT"
            if execution_mode == "SHADOW"
            else "CALLER_SUPPLIED_TEST_FIXTURES"
        ),
        "snapshot_contexts": snapshot_contexts,
        "registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,
        "route_checksum":
            FINANCIAL_DISPATCH_ROUTE_CHECKSUM,
        "policy_checksum":
            FINANCIAL_DISPATCH_POLICY_CHECKSUM,
        "dispatcher_version":
            FINANCIAL_DISPATCHER_VERSION,
        "enforcement_allowed": False
    }

def create_prepared_dataframe(
    rows,
    role
):

    schema = PREPARATION_PHYSICAL_SCHEMAS[
        role
    ]

    projected_rows = [

        project_prepared_row(row, role)

        for row in rows
    ]

    return spark.createDataFrame(

        projected_rows,

        schema=schema
    )

def create_quality_evaluation_context(
    entity,
    execution_mode="SHADOW",
    reference_time=None
):

    if entity not in ENTITIES:

        raise QualityContextError(
            f"Unknown entity: {entity}"
        )

    baseline = SILVER_BASELINE_REPORTS[entity]

    if reference_time is None:

        reference_time = (
            QUALITY_EVALUATION_REFERENCE_TIME
        )

    context = {
        "evaluation_id": str(uuid4()),
        "quality_run_id": QUALITY_RUN_ID,
        "entity": entity,
        "table_name": SILVER_TABLE_REGISTRY[entity],
        "table_id": str(baseline["table_id"]),
        "delta_version": int(
            baseline["delta_version"]
        ),
        "business_keys": deepcopy(
            QUALITY_EVALUATION_BUSINESS_KEYS[entity]
        ),
        "execution_mode": execution_mode,
        "reference_time_utc": (
            normalize_quality_reference_time(
                reference_time
            )
        ),
        "registry_version": QUALITY_REGISTRY_VERSION,
        "registry_checksum": QUALITY_REGISTRY_CHECKSUM,
        "evaluation_version": QUALITY_EVALUATION_VERSION
    }

    validation = (
        validate_quality_evaluation_context(context)
    )

    if not validation["valid"]:

        raise QualityContextError(
            "Invalid quality evaluation context",
            validation
        )

    return context

def create_quality_gate_context(
    execution_mode="SHADOW"
):

    if execution_mode not in QUALITY_GATE_SAFETY_POLICY[
        "authorized_execution_modes"
    ]:

        raise QualityGateAuthorizationError(
            f"Unauthorized execution mode: {execution_mode}"
        )

    if calculate_gate_checksum(
        QUALITY_GATE_SAFETY_POLICY
    ) != QUALITY_GATE_POLICY_CHECKSUM:

        raise QualityGateContractError(
            "Quality gate safety policy changed"
        )

    context = {
        "gate_execution_id": str(uuid4()),

        "quality_run_id": QUALITY_RUN_ID,

        "execution_mode": execution_mode,

        "gate_version": QUALITY_GATE_VERSION,

        "quality_registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,

        "policy_checksum":
            QUALITY_GATE_POLICY_CHECKSUM,

        "unified_integration_checksum":
            CONSOLIDATED_UNIFIED_INTEGRATION_CHECKSUM,

        "persistence_integration_checksum":
            CONSOLIDATED_PERSISTENCE_INTEGRATION_CHECKSUM,

        "silver_baseline":
            deepcopy(QUALITY_GATE_INITIAL_SILVER),

        "created_at_utc":
            datetime.now(timezone.utc).isoformat(),

        "persistent_writes_allowed": False,

        "production_enforcement_allowed": False
    }

    QUALITY_GATE_CONTEXT_REGISTRY[
        context["gate_execution_id"]
    ] = deepcopy(context)

    return deepcopy(context)

def create_quality_rule(

    rule_id,

    rule_name,

    description,

    entity,

    rule_type,

    scope,

    columns,

    severity="ERROR",

    failure_action=None,

    null_policy="EVALUATE",

    parameters=None,

    enabled=False,

    lifecycle_state="DRAFT",

    rule_version=QUALITY_CONTRACT_VERSION,

    requirement_source="BUSINESS_QUALITY_REQUIREMENTS",

    related_entity=None,

    related_columns=None,

    tags=None
):

    if rule_type not in QUALITY_RULE_TYPE_DEFINITIONS:

        raise QualityContractError(
            f"Unsupported rule type: {rule_type}"
        )

    if severity not in QUALITY_SEVERITY_LEVELS:

        raise QualityContractError(
            f"Unsupported severity: {severity}"
        )

    if failure_action is None:

        failure_action = QUALITY_SEVERITY_LEVELS[
            severity
        ]["default_action"]

    rule = {

        "rule_id": rule_id,

        "rule_name": rule_name,

        "description": description,

        "entity": entity,

        "dimension": QUALITY_RULE_TYPE_DEFINITIONS[
            rule_type
        ]["dimension"],

        "rule_type": rule_type,

        "scope": scope,

        "columns": deepcopy(columns),

        "severity": severity,

        "failure_action": failure_action,

        "null_policy": null_policy,

        "parameters": (
            {}
            if parameters is None
            else deepcopy(parameters)
        ),

        "enabled": enabled,

        "lifecycle_state": lifecycle_state,

        "rule_version": rule_version,

        "requirement_source": requirement_source
    }

    if related_entity is not None:

        rule["related_entity"] = related_entity

    if related_columns is not None:

        rule["related_columns"] = deepcopy(
            related_columns
        )

    if tags is not None:

        rule["tags"] = deepcopy(tags)

    validation = validate_quality_rule_contract(
        rule
    )

    if not validation["valid"]:

        raise QualityContractError(

            f"Invalid quality rule: {rule_id}",

            validation["errors"]
        )

    return rule

def create_quarantine_persistence_context(
    execution_mode="DRY_RUN"
):

    if not verify_quarantine_persistence_registries()[
        "valid"
    ]:

        raise QuarantinePersistenceError(
            "Persistence registry integrity failure"
        )

    if execution_mode != "DRY_RUN":

        raise QuarantineAuthorizationError(
            "Only DRY_RUN is currently authorized"
        )

    context = {

        "execution_id": str(uuid4()),

        "quality_run_id": QUALITY_RUN_ID,

        "execution_mode": execution_mode,

        "framework_version":
            QUARANTINE_PERSISTENCE_VERSION,

        "created_at_utc":

            datetime.now(timezone.utc).isoformat(),

        "namespace": QUARANTINE_NAMESPACE,

        "policy_checksum":

            QUARANTINE_PERSISTENCE_POLICY_CHECKSUM,

        "operation_registry_checksum":

            QUARANTINE_PERSISTENCE_OPERATION_CHECKSUM,

        "target_registry_checksum":

            QUARANTINE_PERSISTENCE_TARGET_CHECKSUM,

        "outcome_registry_checksum":

            QUARANTINE_WRITE_OUTCOME_CHECKSUM,

        "infrastructure_checksum":

            CONSOLIDATED_QUARANTINE_INTEGRATION_CHECKSUM,

        "persistent_writes_allowed": False,

        "production_enforcement_allowed": False
    }

    QUARANTINE_APPROVED_PERSISTENCE_CONTEXTS[
        context["execution_id"]
    ] = deepcopy(context)

    return deepcopy(context)

def create_relationship_contract(rule):

    if not isinstance(rule, dict):

        raise RelationshipContractError(

            "Quality rule must be a dictionary"
        )

    rule_id = rule.get("rule_id")

    if rule_id not in REGISTERED_FOREIGN_KEY_INDEX:

        raise RelationshipContractError(

            f"Unregistered foreign key rule: {rule_id}"
        )

    if rule != get_quality_rule(rule_id):

        raise RelationshipContractError(

            "Registered foreign key rule mismatch"
        )

    validation = validate_quality_rule_contract(
        rule
    )

    if not validation["valid"]:

        raise RelationshipContractError(

            "Invalid quality rule contract",

            validation["errors"]
        )

    if (

        rule["rule_type"] != "FOREIGN_KEY"

        or rule["scope"] != "CROSS_ENTITY"
    ):

        raise RelationshipContractError(

            "Rule must be a cross-entity foreign key"
        )

    parameters = rule["parameters"]

    return {

        "relationship_id": rule_id,

        "rule_id": rule_id,

        "child_entity": rule["entity"],

        "child_columns":
            deepcopy(rule["columns"]),

        "parent_entity": rule["related_entity"],

        "parent_columns":
            deepcopy(rule["related_columns"]),

        "cardinality": "MANY_TO_ONE",

        "join_type": parameters["join_type"],

        "reference_scope":
            parameters["reference_scope"],

        "null_policy": rule["null_policy"],

        "severity": rule["severity"],

        "failure_action":
            rule["failure_action"],

        "require_matching_data_types":
            parameters["require_matching_data_types"],

        "require_unique_parent_keys":
            parameters["require_unique_parent_keys"],

        "orphan_policy":
            parameters["orphan_policy"],

        "rule_version": rule["rule_version"],

        "contract_version":
            RELATIONSHIP_CONTRACT_VERSION,

        "enabled": rule["enabled"],

        "lifecycle_state":
            rule["lifecycle_state"]
    }

def create_unified_execution_context(
    execution_mode="SHADOW"
):

    if execution_mode not in (
        UNIFIED_EXECUTION_MODES
    ):

        raise UnifiedContextError(
            f"Unsupported mode: {execution_mode}"
        )

    if not (
        verify_unified_route_registry_integrity()[
            "valid"
        ]
    ):

        raise UnifiedContextError(
            "Unified routing integrity failed"
        )

    return {

        "execution_id": str(uuid4()),

        "quality_run_id": QUALITY_RUN_ID,

        "execution_mode": execution_mode,

        "engine_version": UNIFIED_ENGINE_VERSION,

        "contract_version":
            UNIFIED_CONTRACT_VERSION,

        "routing_version":
            UNIFIED_ROUTING_VERSION,

        "reference_time_utc":
            normalize_quality_reference_time(
                QUALITY_EVALUATION_REFERENCE_TIME
            ),

        "registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,

        "route_registry_checksum":
            UNIFIED_ROUTE_REGISTRY_CHECKSUM,

        "engine_contract_checksum":
            UNIFIED_ENGINE_CONTRACT_CHECKSUM,

        "financial_integration_checksum":
            CONSOLIDATED_FINANCIAL_INTEGRATION_CHECKSUM,

        "reference_scope": (

            "PINNED_SILVER_SNAPSHOT"

            if execution_mode == "SHADOW"

            else "CALLER_SUPPLIED_TEST_FIXTURES"
        ),

        "snapshot_provenance": (

            build_unified_snapshot_provenance()

            if execution_mode == "SHADOW"

            else None
        ),

        "enforcement_allowed": False,

        "persistent_writes_allowed": False,

        "quarantine_writes_allowed": False
    }

def creation_schema_signature(schema):

    if not isinstance(schema, T.StructType):

        raise QuarantineTableCreationError(
            "Expected Spark StructType"
        )

    return [

        {

            "name": field.name,

            "data_type": field.dataType.jsonValue(),

            "nullable": field.nullable
        }

        for field in schema.fields
    ]

def dataset_data_type_signature(data_type):

    if not isinstance(data_type, T.DataType):

        raise DatasetSchemaError(
            "Expected a Spark DataType"
        )

    if isinstance(data_type, T.StructType):

        return {

            "type": "struct",

            "fields": [

                {

                    "name": field.name,

                    "type": dataset_data_type_signature(
                        field.dataType
                    )
                }

                for field in data_type.fields
            ]
        }

    if isinstance(data_type, T.ArrayType):

        return {

            "type": "array",

            "elementType":
                dataset_data_type_signature(
                    data_type.elementType
                )
        }

    if isinstance(data_type, T.MapType):

        return {

            "type": "map",

            "keyType":
                dataset_data_type_signature(
                    data_type.keyType
                ),

            "valueType":
                dataset_data_type_signature(
                    data_type.valueType
                )
        }

    return data_type.jsonValue()

def detect_source_occurrence_conflicts(
    classified_records_df,
    target_records_df
):

    existing_identities = (

        target_records_df.select(

            "source_record_identity",

            F.col("quarantine_id").alias(
                "_existing_quarantine_id"
            )
        )
    )

    joined = classified_records_df.join(

        existing_identities,

        on="source_record_identity",

        how="left"
    )

    identity_conflict = (

        F.col("_existing_quarantine_id").isNotNull()

        & (

            F.col("_existing_quarantine_id")

            != F.col("quarantine_id")
        )
    )

    return (

        joined.withColumn(

            "_planned_action",

            F.when(

                identity_conflict,

                F.lit("CONFLICT")

            ).otherwise(
                F.col("_planned_action")
            )
        )

        .withColumn(

            "_planning_reason_code",

            F.when(

                identity_conflict,

                F.lit(
                    "SOURCE_IDENTITY_ALREADY_BOUND"
                )

            ).otherwise(
                F.col("_planning_reason_code")
            )
        )

        .drop("_existing_quarantine_id")
    )

def discover_payment_rule_result_expression(
    evaluated_df
):

    required_fields = {
        "rule_id",
        "outcome",
        "reason_code"
    }

    candidates = []
    individual_structs = []

    for field in evaluated_df.schema.fields:

        data_type = field.dataType

        quoted = "`" + field.name.replace(
            "`", "``"
        ) + "`"

        if isinstance(data_type, T.ArrayType):

            element_type = data_type.elementType

            if isinstance(element_type, T.StructType):

                if required_fields.issubset(
                    set(element_type.fieldNames())
                ):

                    candidates.append({
                        "column_name": field.name,
                        "expression": F.transform(
                            F.col(quoted),
                            lambda result: F.struct(
                                result["rule_id"].alias(
                                    "rule_id"
                                ),
                                result["outcome"].alias(
                                    "outcome"
                                ),
                                result["reason_code"].alias(
                                    "reason_code"
                                )
                            )
                        )
                    })

        elif isinstance(data_type, T.StructType):

            if required_fields.issubset(
                set(data_type.fieldNames())
            ):

                individual_structs.append(
                    F.struct(
                        F.col(quoted)["rule_id"].alias(
                            "rule_id"
                        ),
                        F.col(quoted)["outcome"].alias(
                            "outcome"
                        ),
                        F.col(quoted)["reason_code"].alias(
                            "reason_code"
                        )
                    )
                )

    if len(candidates) == 1:

        return candidates[0]["expression"]

    if not candidates and individual_structs:

        return F.array(*individual_structs)

    raise FinancialRegressionError(
        "Payment result structure is missing or ambiguous",
        {
            "candidate_columns": [
                candidate["column_name"]
                for candidate in candidates
            ],
            "schema": evaluated_df.schema.jsonValue()
        }
    )

def dispatch_cross_entity_validation(
    context,
    child_df=None,
    parent_df=None,
    accepted_parent_df=None
):

    started = time.perf_counter()

    inputs = resolve_cross_entity_dispatch_inputs(

        context=context,

        child_df=child_df,

        parent_df=parent_df,

        accepted_parent_df=accepted_parent_df
    )

    relationship = inputs["relationship"]

    relationship_id = relationship[
        "relationship_id"
    ]

    scope = context["reference_scope"]
    mode = context["execution_mode"]

    effective_state_report = None

    if scope == "PINNED_PARENT_SNAPSHOT":

        evaluation = evaluate_foreign_key_records(

            child_df=inputs["child_df"],

            parent_df=inputs["parent_df"],

            child_columns=relationship[
                "child_columns"
            ],

            parent_columns=relationship[
                "parent_columns"
            ],

            relationship_id=relationship_id,

            null_policy=relationship[
                "null_policy"
            ]
        )

    elif scope == "EFFECTIVE_PARENT_STATE":

        evaluation = (
            evaluate_fk_against_effective_parent(

                child_df=inputs["child_df"],

                committed_parent_df=inputs[
                    "parent_df"
                ],

                accepted_parent_df=inputs[
                    "accepted_parent_df"
                ],

                child_columns=relationship[
                    "child_columns"
                ],

                parent_columns=relationship[
                    "parent_columns"
                ],

                relationship_id=relationship_id,

                parent_entity=relationship[
                    "parent_entity"
                ],

                null_policy=relationship[
                    "null_policy"
                ]
            )
        )

        effective_state_report = evaluation[
            "effective_state_report"
        ]

    else:

        raise CrossEntityDispatchError(
            f"Unsupported reference scope: {scope}"
        )

    evaluated_df = evaluation["evaluated_df"]

    expected_records = inputs[
        "child_df"
    ].count()

    summary = summarize_foreign_key_evaluation(

        evaluated_df,

        relationship_id=relationship_id,

        expected_records=expected_records
    )

    # Prevent loss or duplication of child records.

    original_columns = inputs["child_df"].columns

    projected_df = evaluated_df.select(*[

        F.col(
            "`" + column.replace("`", "``") + "`"
        )

        for column in original_columns
    ])

    missing_child_records = (

        inputs["child_df"]

        .exceptAll(projected_df)

        .count()
    )

    extra_child_records = (

        projected_df

        .exceptAll(inputs["child_df"])

        .count()
    )

    reconciliation = {

        "record_count_preserved":

            summary["total_records"]
            == expected_records,

        "no_missing_child_records":

            missing_child_records == 0,

        "no_extra_child_records":

            extra_child_records == 0,

        "effective_report_consistent":

            (
                effective_state_report is not None
            )

            == (
                scope == "EFFECTIVE_PARENT_STATE"
            )
    }

    if mode == "SHADOW":

        for entity in {

            relationship["child_entity"],

            relationship["parent_entity"]
        }:

            state = verify_full_record_table_state(
                entity
            )

            reconciliation[
                f"{entity}_snapshot_preserved"
            ] = state["state_preserved"]

    if not all(reconciliation.values()):

        raise CrossEntityDispatchError(

            "Cross-entity reconciliation failed",

            report=reconciliation
        )

    registry_validation = (
        verify_parent_integrity_registries()
    )

    if not registry_validation["valid"]:

        raise CrossEntityDispatchError(
            "Registry integrity changed during evaluation"
        )

    # TEST results must never claim real Silver provenance.

    if mode == "SHADOW":

        provenance = {

            "source_type":
                "PINNED_SILVER_SNAPSHOTS",

            "child_context":
                deepcopy(
                    context["relationship_context"][
                        "child_context"
                    ]
                ),

            "parent_context":
                deepcopy(
                    context["relationship_context"][
                        "parent_context"
                    ]
                )
        }

    else:

        provenance = {

            "source_type":
                "CALLER_SUPPLIED_TEST_FIXTURES",

            "child_context":
                None,

            "parent_context":
                None
        }

    report = {

        "dispatch_id":
            context["dispatch_id"],

        "quality_run_id":
            QUALITY_RUN_ID,

        "relationship_id":
            relationship_id,

        "rule_id":
            relationship["rule_id"],

        "rule_type":
            "FOREIGN_KEY",

        "child_entity":
            relationship["child_entity"],

        "parent_entity":
            relationship["parent_entity"],

        "severity":
            relationship["severity"],

        "configured_failure_action":
            relationship["failure_action"],

        "execution_mode":
            mode,

        "reference_scope":
            scope,

        "provenance":
            provenance,

        "quality_registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,

        "relationship_registry_checksum":
            RELATIONSHIP_REGISTRY_CHECKSUM,

        "expected_records":
            expected_records,

        "summary":
            summary,

        "effective_state_report":
            effective_state_report,

        "reconciliation":
            reconciliation,

        "missing_child_records":
            missing_child_records,

        "extra_child_records":
            extra_child_records,

        "duration_seconds":

            round(
                time.perf_counter() - started,
                4
            ),

        "persistent_writes_requested":
            0,

        "quarantine_records_written":
            0,

        "enforcement_applied":
            False,

        "status":
            "SUCCESS"
    }

    return {

        "evaluated_df":
            evaluated_df,

        "report":
            report
    }

def dispatch_dataset_schema_validation(
    entity,
    context,
    df=None
):

    started = time.perf_counter()

    context_validation = (
        validate_unified_execution_context(
            context
        )
    )

    if not context_validation["valid"]:

        raise DatasetSchemaContextError(

            "Invalid unified execution context",

            context_validation
        )

    if not verify_unified_route_registry_integrity()[
        "valid"
    ]:

        raise DatasetSchemaContextError(
            "Unified routing integrity failed"
        )

    contract = get_dataset_schema_contract(
        entity
    )

    route = get_unified_route(
        contract["rule_id"]
    )

    mode = context["execution_mode"]

    if mode == "SHADOW":

        if df is not None:

            raise DatasetSchemaContextError(

                "SHADOW mode does not accept "

                "caller-supplied DataFrames"
            )

        verify_full_record_table_state(entity)

        df = read_full_record_snapshot(entity)

        snapshot_provenance = deepcopy(

            context["snapshot_provenance"][entity]
        )

    elif mode == "TEST":

        if not isinstance(df, DataFrame):

            raise DatasetSchemaContextError(
                "TEST mode requires a Spark DataFrame"
            )

        snapshot_provenance = None

    else:

        raise DatasetSchemaContextError(
            "Unsupported schema execution mode"
        )

    expected_schema = T.StructType.fromJson(

        contract["expected_schema"]
    )

    actual_schema = df.schema

    comparison = compare_dataset_schemas(

        expected_schema,

        actual_schema
    )

    result = {

        "execution_id":
            context["execution_id"],

        "quality_run_id":
            context["quality_run_id"],

        "entity":
            entity,

        "rule_id":
            contract["rule_id"],

        "rule_source":
            "REGISTERED_RULE",

        "rule_version":
            contract["rule_version"],

        "rule_type":
            contract["rule_type"],

        "scope":
            "DATASET",

        "result_grain":
            "DATASET",

        "evaluator_family":
            "SCHEMA_VALIDATION",

        "severity":
            route["severity"],

        "configured_failure_action":
            route["configured_failure_action"],

        "execution_mode":
            mode,

        "outcome":
            comparison["outcome"],

        "reason_code":
            comparison["reason_code"],

        "schema_compatible":
            comparison["schema_compatible"],

        "dependent_execution_allowed":
            comparison["dependent_execution_allowed"],

        "potential_batch_decision": (

            "POTENTIAL_ACCEPT"

            if comparison["schema_compatible"]

            else "POTENTIAL_BLOCK"
        ),

        "expected_schema_checksum":
            contract["expected_schema_checksum"],

        "actual_schema_checksum":
            calculate_unified_checksum(
                actual_schema.jsonValue()
            ),

        "schema_registry_checksum":
            DATASET_SCHEMA_REGISTRY_CHECKSUM,

        "schema_policy_checksum":
            DATASET_SCHEMA_POLICY_CHECKSUM,

        "registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,

        "route_registry_checksum":
            UNIFIED_ROUTE_REGISTRY_CHECKSUM,

        "snapshot_provenance":
            snapshot_provenance,

        "comparison":
            comparison,

        "duration_seconds": round(

            time.perf_counter() - started,

            4
        ),

        "persistent_writes_requested": 0,

        "quarantine_records_written": 0,

        "enforcement_applied": False
    }

    return result

def dispatch_dataset_uniqueness_validation(
    rule_id,
    context,
    df=None
):

    started = time.perf_counter()

    if not validate_unified_execution_context(
        context
    )["valid"]:

        raise DatasetUniquenessContextError(
            "Invalid unified execution context"
        )

    if not verify_unified_route_registry_integrity()[
        "valid"
    ]:

        raise DatasetUniquenessContextError(
            "Unified route registry integrity failed"
        )

    contract = get_dataset_uniqueness_contract(
        rule_id
    )

    entity = contract["entity"]

    mode = context["execution_mode"]

    if mode == "SHADOW":

        if df is not None:

            raise DatasetUniquenessContextError(
                "SHADOW does not accept caller DataFrames"
            )

        state = verify_full_record_table_state(
            entity
        )

        if not state["state_preserved"]:

            raise DatasetUniquenessContextError(
                "Silver table state changed"
            )

        df = read_full_record_snapshot(entity)

        schema_result = dispatch_dataset_schema_validation(
            entity,
            context
        )

        if not validate_dataset_schema_result(

            schema_result,

            context

        )["valid"]:

            raise DatasetUniquenessContextError(
                "Invalid prerequisite schema result"
            )

        if not schema_result[
            "dependent_execution_allowed"
        ]:

            raise DatasetUniquenessContextError(
                "Schema validation blocks uniqueness"
            )

        if calculate_unified_checksum(

            df.schema.jsonValue()

        ) != schema_result["actual_schema_checksum"]:

            raise DatasetUniquenessContextError(
                "Schema provenance mismatch"
            )

        provenance = deepcopy(

            context["snapshot_provenance"][entity]
        )

    elif mode == "TEST":

        if not isinstance(df, DataFrame):

            raise DatasetUniquenessContextError(
                "TEST requires a Spark DataFrame"
            )

        provenance = None

    else:

        raise DatasetUniquenessContextError(
            "Unsupported execution mode"
        )

    validate_uniqueness_dataframe(

        df,

        contract["key_columns"],

        contract["null_policy"]
    )

    for column in contract["key_columns"]:

        expected_type = (

            DATASET_EXPECTED_SCHEMAS[entity][column]

            .dataType
        )

        actual_type = df.schema[column].dataType

        if not compare_dataset_data_types(

            expected_type,

            actual_type
        ):

            raise DatasetUniquenessContractError(

                f"Registered key type mismatch: {column}"
            )

    evaluated_df = evaluate_dataset_uniqueness(

        df=df,

        key_columns=contract["key_columns"],

        rule_id=rule_id,

        null_policy=contract["null_policy"]
    )

    summary = summarize_dataset_uniqueness(

        evaluated_df,

        contract["key_columns"],

        rule_id
    )

    preservation = verify_uniqueness_record_preservation(

        df,

        evaluated_df
    )

    report = {

        "execution_id":
            context["execution_id"],

        "quality_run_id":
            context["quality_run_id"],

        "execution_mode": mode,

        "entity": entity,

        "rule_id": rule_id,

        "rule_source": "REGISTERED_RULE",

        "rule_version":
            contract["rule_version"],

        "rule_type": "UNIQUE",

        "scope": "DATASET",

        "result_grain": "RECORD",

        "evaluator_family":
            "DATASET_UNIQUENESS",

        "severity": contract["severity"],

        "configured_failure_action":
            contract["configured_failure_action"],

        "null_policy":
            contract["null_policy"],

        "registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,

        "route_registry_checksum":
            UNIFIED_ROUTE_REGISTRY_CHECKSUM,

        "uniqueness_registry_checksum":
            DATASET_UNIQUENESS_REGISTRY_CHECKSUM,

        "policy_checksum":
            DATASET_UNIQUENESS_POLICY_CHECKSUM,

        "snapshot_provenance": provenance,

        "summary": summary,

        "record_preservation": preservation,

        "duration_seconds": round(

            time.perf_counter() - started,

            4
        ),

        "persistent_writes_requested": 0,

        "quarantine_records_written": 0,

        "enforcement_applied": False
    }

    return {

        "evaluated_df": evaluated_df,

        "report": report
    }

def dispatch_financial_formula_route(
    route,
    input_dfs
):

    df = input_dfs[route["entity"]]

    result_column = "_financial_dispatch_result"

    if any(
        name.lower() == result_column.lower()
        for name in df.columns
    ):

        raise FinancialDispatchError(
            "Reserved financial result column exists"
        )

    expression = build_financial_formula_evaluation(
        df=df,
        formula_id=route["formula_id"],
        rounding_mode=FINANCIAL_DISPATCH_POLICY[
            "rounding_mode"
        ],
        absolute_tolerance=FINANCIAL_DISPATCH_POLICY[
            "absolute_tolerance"
        ]
    )

    evaluated_df = df.withColumn(
        result_column,
        expression
    )

    return {
        "evaluated_df": evaluated_df,
        "result_format": "FORMULA_RESULT_STRUCT",
        "result_columns": [result_column],
        "native_metadata": {
            "formula_id": route["formula_id"],
            "rule_id": route["route_id"]
        }
    }

def dispatch_financial_reconciliation_route(
    route,
    input_dfs
):

    execution = (
        evaluate_cross_entity_financial_reconciliation(
            payments_df=input_dfs["payments"],
            orders_df=input_dfs["orders"],
            order_items_df=input_dfs["order_items"]
        )
    )

    evaluated_df = execution["evaluated_df"]

    return {
        "evaluated_df": evaluated_df,
        "result_format": "CROSS_ENTITY_NATIVE",
        "result_columns": [
            name
            for name in evaluated_df.columns
            if name not in input_dfs["payments"].columns
        ],
        "native_metadata": {
            "rule_id": route["route_id"],
            "order_identity_report":
                execution["order_identity_report"],
            "item_identity_report":
                execution["item_identity_report"]
        }
    }

def dispatch_financial_validation(
    context,
    input_dfs=None
):

    started = time.perf_counter()

    integrity = verify_financial_dispatch_integrity()

    if not integrity["valid"]:

        raise FinancialDispatchError(
            "Financial dispatcher integrity failure",
            integrity
        )

    validation = (
        validate_financial_dispatch_context(context)
    )

    if not validation["valid"]:

        raise FinancialDispatchError(
            "Invalid financial dispatch context",
            validation
        )

    route = get_financial_dispatch_route(
        context["route_id"]
    )

    resolved = resolve_financial_dispatch_inputs(
        context,
        input_dfs
    )

    source_df = resolved[route["entity"]]

    route_type = route["route_type"]

    if route_type == "FINANCIAL_FORMULA":

        execution = dispatch_financial_formula_route(
            route,
            resolved
        )

    elif route_type == "PAYMENT_BUSINESS_SUITE":

        execution = dispatch_payment_business_route(
            route,
            resolved
        )

    elif route_type == "FINANCIAL_RECONCILIATION":

        execution = (
            dispatch_financial_reconciliation_route(
                route,
                resolved
            )
        )

    else:

        raise FinancialDispatchError(
            f"Unsupported route type: {route_type}"
        )

    evaluated_df = execution["evaluated_df"]

    preservation = verify_financial_record_preservation(
        source_df,
        evaluated_df
    )

    if not preservation["preserved"]:

        raise FinancialDispatchError(
            "Financial source records were not preserved",
            preservation
        )

    summary = summarize_dispatched_financial_result(
        evaluated_df,
        execution["result_format"]
    )

    expected_records = source_df.count()

    if summary["total_records"] != expected_records:

        raise FinancialDispatchError(
            "Financial dispatch record count mismatch"
        )

    if context["execution_mode"] == "SHADOW":

        expected_baseline = EXPECTED_SILVER_COUNTS[
            route["entity"]
        ]

        if expected_records != expected_baseline:

            raise FinancialDispatchError(
                "Silver baseline population mismatch"
            )

        for entity in route["required_entities"]:

            state = verify_full_record_table_state(
                entity
            )

            if not state["state_preserved"]:

                raise FinancialDispatchError(
                    f"Silver state changed: {entity}"
                )

    final_integrity = (
        verify_financial_dispatch_integrity()
    )

    if not final_integrity["valid"]:

        raise FinancialDispatchError(
            "Financial registry changed during dispatch"
        )

    report = {
        "dispatch_id": context["dispatch_id"],
        "quality_run_id": context["quality_run_id"],
        "route_id": route["route_id"],
        "route_type": route_type,
        "entity": route["entity"],
        "scope": route["scope"],
        "registered_rule_ids":
            route["registered_rule_ids"],
        "execution_mode": context["execution_mode"],
        "reference_scope": context["reference_scope"],
        "snapshot_contexts":
            deepcopy(context["snapshot_contexts"]),
        "registry_checksum":
            context["registry_checksum"],
        "route_checksum":
            context["route_checksum"],
        "policy_checksum":
            context["policy_checksum"],
        "financial_policy":
            deepcopy(FINANCIAL_DISPATCH_POLICY),
        "result_format":
            execution["result_format"],
        "result_columns":
            execution["result_columns"],
        "expected_records": expected_records,
        "actual_records": summary["total_records"],
        "summary": summary,
        "record_preservation": preservation,
        "native_metadata":
            execution["native_metadata"],
        "duration_seconds": round(
            time.perf_counter() - started,
            4
        ),
        "evaluated_at_utc":
            datetime.now(timezone.utc).isoformat(),
        "persistent_writes_requested": 0,
        "quarantine_records_written": 0,
        "enforcement_applied": False,
        "production_enforcement_allowed": False,
        "status": "SUCCESS"
    }

    return {
        "evaluated_df": evaluated_df,
        "report": report
    }

def dispatch_payment_business_route(
    route,
    input_dfs
):

    df = input_dfs["payments"]

    evaluated_df = (
        evaluate_payment_business_consistency(df)
    )

    if not isinstance(evaluated_df, DataFrame):

        raise FinancialDispatchError(
            "Payment business evaluator returned "
            "an invalid result"
        )

    result_columns = [
        name
        for name in evaluated_df.columns
        if name not in df.columns
    ]

    if not result_columns:

        raise FinancialDispatchError(
            "Payment business result columns missing"
        )

    return {
        "evaluated_df": evaluated_df,
        "result_format": "PAYMENT_BUSINESS_NATIVE",
        "result_columns": result_columns,
        "native_metadata": {
            "business_rule_ids": list(
                PAYMENT_BUSINESS_RULE_IDS
            ),
            "business_evaluator_count": len(
                PAYMENT_BUSINESS_RULE_IDS
            ),
            "overlay_integrity_verified": True
        }
    }

def dispatch_record_quality_expression(
    df,
    rule,
    context,
    trusted_custom_expression=None
):

    validate_record_dispatch_input(
        df,
        rule,
        context
    )

    rule_type = rule["rule_type"]

    columns = rule["columns"]

    parameters = rule["parameters"]

    applicability = F.lit(True)

    if rule_type in {

        "NOT_NULL",
        "NOT_BLANK",
        "REGEX",
        "STRING_LENGTH",
        "NUMERIC_RANGE",
        "ALLOWED_VALUES",
        "NOT_FUTURE"
    }:

        if len(columns) != 1:

            raise QualityDispatchError(
                f"{rule_type} requires exactly one column"
            )

    if rule_type == "NOT_NULL":

        assertion = build_not_null_expression(
            df,
            columns[0]
        )

    elif rule_type == "NOT_BLANK":

        if parameters.get(
            "trim_whitespace",
            True
        ) is not True:

            raise QualityDispatchError(
                "Only whitespace-aware blank validation "
                "is supported"
            )

        assertion = build_not_blank_expression(
            df,
            columns[0]
        )

    elif rule_type == "REGEX":

        assertion = build_regex_expression(
            df,
            columns[0],
            parameters["pattern"]
        )

    elif rule_type == "STRING_LENGTH":

        assertion = build_string_length_expression(

            df,

            columns[0],

            min_length=parameters.get(
                "min_length"
            ),

            max_length=parameters.get(
                "max_length"
            )
        )

    elif rule_type == "NUMERIC_RANGE":

        assertion = build_numeric_range_expression(

            df,

            columns[0],

            minimum=parameters.get(
                "minimum"
            ),

            maximum=parameters.get(
                "maximum"
            ),

            min_inclusive=parameters.get(
                "minimum_inclusive",
                True
            ),

            max_inclusive=parameters.get(
                "maximum_inclusive",
                True
            )
        )

    elif rule_type == "ALLOWED_VALUES":

        assertion = build_allowed_values_expression(

            df,

            columns[0],

            parameters["allowed_values"],

            case_sensitive=parameters.get(
                "case_sensitive",
                True
            )
        )

    elif rule_type == "NOT_FUTURE":

        if parameters.get("reference") != (
            "EVALUATION_TIMESTAMP_UTC"
        ):

            raise QualityDispatchError(
                "Unsupported temporal reference policy"
            )

        assertion = build_not_future_expression(

            df,

            columns[0],

            context["reference_time_utc"],

            tolerance_seconds=parameters.get(
                "allowed_future_seconds",
                0
            )
        )

    elif rule_type == "TIMESTAMP_ORDER":

        earlier = parameters["earlier_column"]

        later = parameters["later_column"]

        if parameters.get(
            "applicable_when_later_present",
            False
        ):

            if parameters.get(
                "require_earlier_when_applicable"
            ) is not True:

                raise QualityDispatchError(
                    "Unsupported conditional chronology policy"
                )

            applicability = resolve_quality_column(
                df,
                later
            ).isNotNull()

            assertion = build_refund_chronology_expression(
                df,
                payment_column=earlier,
                refund_column=later
            )

        else:

            assertion = build_timestamp_order_expression(

                df,

                earlier,

                later,

                allow_equal=parameters.get(
                    "allow_equal",
                    True
                )
            )

    elif rule_type == "COLUMN_COMPARISON":

        tolerance = Decimal(
            str(parameters.get(
                "absolute_tolerance",
                "0.00"
            ))
        )

        if tolerance != Decimal("0.00"):

            raise QualityDispatchError(
                "Nonzero comparison tolerance "
                "is not supported"
            )

        assertion = build_column_comparison_expression(

            df,

            parameters["left_column"],

            parameters["right_column"],

            normalize_registered_operator(
                parameters["operator"]
            )
        )

    elif rule_type in {

        "CONDITIONAL_REQUIRED",

        "CONDITIONAL_NULL",

        "CONDITIONAL_EXPRESSION"
    }:

        conditional = (
            build_registered_conditional_assertion(
                df,
                rule
            )
        )

        applicability = conditional[
            "applicability"
        ]

        assertion = conditional[
            "assertion"
        ]

    elif rule_type == "CUSTOM_EXPRESSION":

        if trusted_custom_expression is None:

            raise QualityDispatchError(
                "Trusted custom expression is required"
            )

        assertion = build_custom_quality_expression(
            df,
            trusted_custom_expression
        )

    else:

        raise QualityDispatchError(
            f"No dispatcher registered for {rule_type}"
        )

    validate_quality_boolean_expression(
        df,
        applicability
    )

    validate_quality_boolean_expression(
        df,
        assertion
    )

    return {

        "rule_id": rule["rule_id"],

        "rule_type": rule_type,

        "entity": rule["entity"],

        "null_policy": rule["null_policy"],

        "applicability": applicability,

        "assertion": assertion
    }

def dispatch_unified_evaluation_task(
    task,
    source_df,
    context,
    adapters
):

    require_engine_context(context)

    family = task["evaluator_family"]

    if family not in adapters:

        raise UnifiedAdapterError(
            f"No adapter registered: {family}"
        )

    result_df = adapters[family](

        deepcopy(task),

        source_df,

        deepcopy(context)
    )

    if not isinstance(result_df, DataFrame):

        raise UnifiedAdapterError(
            f"Invalid adapter result: {family}"
        )

    summary = summarize_engine_task(

        task,

        source_df,

        result_df,

        context
    )

    return {

        "result_df": result_df,

        "summary": summary
    }

def engine_identity_anti_join(left, right):

    left_alias = left.alias("l")

    right_alias = right.alias("r")

    conditions = [

        F.col(f"l.{column}").eqNullSafe(

            F.col(f"r.{column}")
        )

        for column in ENGINE_EVALUATION_KEY
    ]

    condition = reduce(

        lambda a, b: a & b,

        conditions
    )

    return left_alias.join(

        right_alias,

        condition,

        "left_anti"
    )

def evaluate_cross_entity_financial_reconciliation(
    payments_df,
    orders_df,
    order_items_df
):

    for entity, df in [
        ("payments", payments_df),
        ("orders", orders_df),
        ("order_items", order_items_df)
    ]:

        validate_financial_recon_schema(df, entity)

    if not verify_parent_integrity_registries()["valid"]:

        raise FinancialReconciliationError(
            "Registry integrity verification failed"
        )

    # Parent uniqueness prevents join fan-out.
    order_identity_report = (
        require_financial_unique_identity(
            orders_df,
            "order_id",
            "orders",
            allow_empty=True
        )
    )

    item_identity_report = (
        require_financial_unique_identity(
            order_items_df,
            "order_item_id",
            "order_items",
            allow_empty=True
        )
    )

    aggregates = build_order_item_financial_aggregates(
        order_items_df
    )

    order_reference = orders_df.select(
        "order_id",
        F.col("currency").alias("_fr_order_currency"),
        F.lit(True).alias("_fr_order_exists")
    )

    evaluated = payments_df.join(
        order_reference,
        on=["order_id"],
        how="left"
    )

    evaluated = evaluated.join(
        aggregates["order_aggregates_df"],
        on=["order_id"],
        how="left"
    )

    evaluated = evaluated.join(
        aggregates["currency_aggregates_df"],
        on=["order_id", "currency"],
        how="left"
    )

    count_columns = [
        "_fr_item_count",
        "_fr_matching_item_count",
        "_fr_invalid_item_currency_count",
        "_fr_invalid_item_amount_count",
        "_fr_invalid_item_key_count"
    ]

    for column_name in count_columns:

        evaluated = evaluated.withColumn(
            column_name,
            F.coalesce(
                F.col(column_name),
                F.lit(0).cast("long")
            )
        )

    zero = F.lit(Decimal("0.00")).cast(
        FINANCIAL_RECON_MONEY_TYPE
    )

    invalid_payment_id = (
        build_invalid_financial_key_expression(
            F.col("payment_id")
        )
    )

    invalid_order_id = (
        build_invalid_financial_key_expression(
            F.col("order_id")
        )
    )

    invalid_payment_currency = (
        build_invalid_financial_currency_expression(
            F.col("currency")
        )
    )

    invalid_order_currency = (
        build_invalid_financial_currency_expression(
            F.col("_fr_order_currency")
        )
    )

    expected_amount = F.col("_fr_expected_amount")

    actual_amount = F.col("order_amount").cast(
        FINANCIAL_RECON_AGGREGATE_TYPE
    )

    max_money = F.lit(
        Decimal("9999999999999999.99")
    ).cast(FINANCIAL_RECON_AGGREGATE_TYPE)

    # Deterministic reason precedence.
    reason = (
        F.when(
            invalid_payment_id,
            F.lit("INVALID_PAYMENT_ID")
        )
        .when(
            invalid_order_id,
            F.lit("INVALID_ORDER_ID")
        )
        .when(
            invalid_payment_currency,
            F.lit("INVALID_PAYMENT_CURRENCY")
        )
        .when(
            F.col("order_amount").isNull(),
            F.lit("NULL_PAYMENT_ORDER_AMOUNT")
        )
        .when(
            F.col("order_amount") < zero,
            F.lit("NEGATIVE_PAYMENT_ORDER_AMOUNT")
        )
        .when(
            F.col("_fr_order_exists").isNull(),
            F.lit("ORDER_NOT_FOUND")
        )
        .when(
            invalid_order_currency,
            F.lit("INVALID_ORDER_CURRENCY")
        )
        .when(
            F.col("currency")
            != F.col("_fr_order_currency"),
            F.lit("PAYMENT_ORDER_CURRENCY_MISMATCH")
        )
        .when(
            F.col("_fr_item_count") == 0,
            F.lit("ORDER_ITEMS_NOT_FOUND")
        )
        .when(
            F.col("_fr_invalid_item_key_count") > 0,
            F.lit("INVALID_ORDER_ITEM_KEY")
        )
        .when(
            F.col("_fr_invalid_item_currency_count") > 0,
            F.lit("INVALID_ORDER_ITEM_CURRENCY")
        )
        .when(
            F.col("_fr_invalid_item_amount_count") > 0,
            F.lit("INVALID_ORDER_ITEM_AMOUNT")
        )
        .when(
            F.col("_fr_matching_item_count")
            != F.col("_fr_item_count"),
            F.lit("ORDER_ITEM_CURRENCY_MISMATCH")
        )
        .when(
            expected_amount.isNull(),
            F.lit("AGGREGATION_OVERFLOW")
        )
        .when(
            expected_amount > max_money,
            F.lit("MONETARY_PRECISION_OVERFLOW")
        )
        .when(
            actual_amount != expected_amount,
            F.lit("ORDER_AMOUNT_MISMATCH")
        )
        .otherwise(
            F.lit("EXACT_ORDER_AMOUNT_MATCH")
        )
    )

    evaluated = evaluated.withColumn(
        "_fr_reason_code",
        reason
    )

    error_reasons = [
        "NULL_PAYMENT_ORDER_AMOUNT",
        "INVALID_ORDER_ITEM_AMOUNT",
        "AGGREGATION_OVERFLOW",
        "MONETARY_PRECISION_OVERFLOW"
    ]

    evaluated = evaluated.withColumn(
        "_fr_outcome",

        F.when(
            F.col("_fr_reason_code")
            == "EXACT_ORDER_AMOUNT_MATCH",
            F.lit("PASS")
        )
        .when(
            F.col("_fr_reason_code").isin(*error_reasons),
            F.lit("ERROR")
        )
        .otherwise(F.lit("FAIL"))
    )

    evaluated = (
        evaluated
        .withColumn(
            "_fr_rule_id",
            F.lit(FINANCIAL_RECON_RULE_ID)
        )
        .withColumn(
            "_fr_enforcement_applied",
            F.lit(False)
        )
    )

    # Preserve original payment column order.
    output_columns = (
        payments_df.columns
        + [
            name for name in evaluated.columns
            if name not in payments_df.columns
        ]
    )

    evaluated = evaluated.select(*output_columns)

    return {
        "evaluated_df": evaluated,
        "order_aggregates_df":
            aggregates["order_aggregates_df"],
        "currency_aggregates_df":
            aggregates["currency_aggregates_df"],
        "order_identity_report": order_identity_report,
        "item_identity_report": item_identity_report,
        "persistent_writes_requested": 0,
        "enforcement_applied": False
    }

def evaluate_dataset_uniqueness(
    df,
    key_columns,
    rule_id,
    null_policy="FAIL"
):

    validate_uniqueness_dataframe(

        df,

        key_columns,

        null_policy
    )

    if not isinstance(rule_id, str) or not rule_id.strip():

        raise DatasetUniquenessError(
            "Invalid rule identity"
        )

    conditions = build_uniqueness_key_conditions(

        df,

        key_columns
    )

    key_window = Window.partitionBy(

        *[
            uniqueness_column(column)

            for column in key_columns
        ]
    )

    evaluated = (

        df

        .withColumn(

            "_uq_null_key",

            conditions["null_condition"]
        )

        .withColumn(

            "_uq_blank_key",

            conditions["blank_condition"]
        )

        .withColumn(

            "_uq_key_occurrences",

            F.count(F.lit(1)).over(key_window)
        )
    )

    null_outcome = {

        "FAIL": "FAIL",

        "PASS": "PASS",

        "SKIP": "SKIP",

        "EVALUATE": "ERROR"
    }[null_policy]

    null_reason = {

        "FAIL": "NULL_KEY",

        "PASS": "NULL_KEY_POLICY_PASS",

        "SKIP": "NULL_KEY_POLICY_SKIP",

        "EVALUATE": "NULL_KEY_UNRESOLVED"
    }[null_policy]

    evaluated = (

        evaluated

        .withColumn(

            "_uq_outcome",

            F.when(

                F.col("_uq_blank_key"),

                F.lit("FAIL")

            ).when(

                F.col("_uq_null_key"),

                F.lit(null_outcome)

            ).when(

                F.col("_uq_key_occurrences") > 1,

                F.lit("FAIL")

            ).otherwise(

                F.lit("PASS")
            )
        )

        .withColumn(

            "_uq_reason_code",

            F.when(

                F.col("_uq_blank_key"),

                F.lit("BLANK_KEY")

            ).when(

                F.col("_uq_null_key"),

                F.lit(null_reason)

            ).when(

                F.col("_uq_key_occurrences") > 1,

                F.lit("DUPLICATE_KEY")

            ).otherwise(

                F.lit("UNIQUE_KEY")
            )
        )

        .withColumn(

            "_uq_rule_id",

            F.lit(rule_id)
        )

        .withColumn(

            "_uq_enforcement_applied",

            F.lit(False)
        )
    )

    return evaluated

def evaluate_fk_against_effective_parent(
    child_df,
    committed_parent_df,
    accepted_parent_df,
    child_columns,
    parent_columns,
    relationship_id,
    parent_entity,
    null_policy="FAIL",
    allow_empty_committed=False,
    allow_empty_effective=False
):

    resolution = resolve_effective_parent_state(

        committed_parent_df=committed_parent_df,

        accepted_parent_df=accepted_parent_df,

        key_columns=parent_columns,

        entity_name=parent_entity,

        allow_empty_committed=allow_empty_committed,

        allow_empty_effective=allow_empty_effective
    )

    evaluation = evaluate_foreign_key_records(

        child_df=child_df,

        parent_df=resolution[
            "effective_keys_df"
        ],

        child_columns=child_columns,

        parent_columns=parent_columns,

        relationship_id=relationship_id,

        null_policy=null_policy,

        allow_empty_parent=allow_empty_effective
    )

    return {

        "evaluated_df":
            evaluation["evaluated_df"],

        "effective_keys_df":
            resolution["effective_keys_df"],

        "effective_state_report":
            resolution["report"],

        "reference_scope":
            EFFECTIVE_STATE_REFERENCE_SCOPE,

        "relationship_id":
            relationship_id,

        "enforcement_applied":
            False,

        "persistent_writes_requested":
            0
    }

def evaluate_foreign_key_records(
    child_df,
    parent_df,
    child_columns,
    parent_columns,
    relationship_id,
    null_policy="FAIL",
    allow_empty_parent=False
):

    started = time.perf_counter()

    compatibility = validate_foreign_key_inputs(

        child_df=child_df,

        parent_df=parent_df,

        child_columns=child_columns,

        parent_columns=parent_columns,

        relationship_id=relationship_id,

        null_policy=null_policy,

        allow_empty_parent=allow_empty_parent
    )

    # Validate the actual supplied parent DataFrame.
    # Do not trust an unrelated precomputed report.

    parent_report = profile_parent_key_integrity(

        df=parent_df,

        key_columns=parent_columns,

        entity_name=f"{relationship_id}_parent",

        allow_empty=allow_empty_parent
    )

    try:

        require_valid_parent_key_integrity(
            parent_report
        )

    except ParentKeyIntegrityError as exc:

        raise ForeignKeyEvaluationError(

            "Foreign key evaluation blocked: "
            "invalid parent state",

            report={

                "relationship_id":
                    relationship_id,

                "reason_code":
                    "PARENT_KEY_INTEGRITY_ERROR",

                "parent_integrity":
                    parent_report,

                "evaluation_blocked":
                    True,

                "orphan_classification_performed":
                    False
            }

        ) from exc

    evaluated_df = (
        _build_foreign_key_evaluation_dataframe(

            child_df=child_df,

            parent_df=parent_df,

            child_columns=child_columns,

            parent_columns=parent_columns,

            relationship_id=relationship_id,

            null_policy=null_policy
        )
    )

    expected_columns = (

        child_df.columns

        + FOREIGN_KEY_RESULT_COLUMNS
    )

    if evaluated_df.columns != expected_columns:

        raise ForeignKeyEvaluationError(
            "Unexpected foreign key result schema"
        )

    return {

        "relationship_id":
            relationship_id,

        "evaluated_df":
            evaluated_df,

        "parent_integrity":
            parent_report,

        "compatibility":
            compatibility,

        "null_policy":
            null_policy,

        "child_columns":
            deepcopy(child_columns),

        "parent_columns":
            deepcopy(parent_columns),

        "allow_empty_parent":
            allow_empty_parent,

        "evaluation_blocked":
            False,

        "preparation_duration_seconds":
            round(
                time.perf_counter() - started,
                4
            ),

        "persistent_writes_requested":
            0,

        "enforcement_applied":
            False
    }

def evaluate_payment_business_consistency(df):

    validate_payment_business_dataframe(df)

    reserved_lower = {
        name.lower()
        for name in PAYMENT_BUSINESS_RESERVED_COLUMNS
    }

    collisions = [
        name
        for name in df.columns
        if name.lower() in reserved_lower
    ]

    if collisions:

        raise PaymentBusinessConsistencyError(
            "Reserved business result columns already exist",
            {"columns": collisions}
        )

    expressions = build_payment_business_evaluations(df)

    evaluated = df.withColumn(
        "_payment_business_results",
        F.array(
            *[
                expressions[rule_id]
                for rule_id in PAYMENT_BUSINESS_RULE_IDS
            ]
        )
    )

    results = F.col("_payment_business_results")

    for outcome in ["PASS", "FAIL", "SKIP", "ERROR"]:

        evaluated = evaluated.withColumn(
            f"_payment_business_{outcome.lower()}_count",
            F.size(
                F.filter(
                    results,
                    lambda result: (
                        result["outcome"] == outcome
                    )
                )
            )
        )

    evaluated = evaluated.withColumn(
        "_payment_business_failed_rules",
        F.transform(
            F.filter(
                results,
                lambda result: result["outcome"] == "FAIL"
            ),
            lambda result: result["rule_id"]
        )
    )

    evaluated = evaluated.withColumn(
        "_payment_business_error_rules",
        F.transform(
            F.filter(
                results,
                lambda result: result["outcome"] == "ERROR"
            ),
            lambda result: result["rule_id"]
        )
    )

    evaluated = evaluated.withColumn(
        "_payment_business_decision",

        F.when(
            F.col("_payment_business_error_count") > 0,
            F.lit("EVALUATION_ERROR")
        )
        .when(
            F.col("_payment_business_fail_count") > 0,
            F.lit("POTENTIAL_REJECT")
        )
        .when(
            F.col("_payment_business_pass_count") == 0,
            F.lit("NOT_EVALUATED")
        )
        .otherwise(
            F.lit("POTENTIAL_ACCEPT")
        )
    )

    return evaluated

def evaluate_quarantine_cross_table_integrity(
    records_df,
    violations_df,
    attempts_df,
    context
):

    require_delta_execution_context(context)

    if calculate_unified_checksum(
        QUARANTINE_CROSS_TABLE_POLICY
    ) != QUARANTINE_CROSS_TABLE_POLICY_CHECKSUM:

        raise QuarantineCrossTableError(
            "Cross-table policy integrity failure"
        )

    tables = {

        "records": records_df,

        "violations": violations_df,

        "reprocessing_history": attempts_df
    }

    table_reports = {

        role: profile_quarantine_table_integrity(
            df,
            role
        )

        for role, df in tables.items()
    }

    local_valid = all(

        report["valid"]

        for report in table_reports.values()
    )

    relationship_reports = {}

    ownership_report = None

    count_report = None

    # Do not join corrupted or nonunique parent keys.
    # Prevent join fan-out from distorting metrics.

    if local_valid:

        for relationship in (
            QUARANTINE_CROSS_TABLE_RELATIONSHIPS
        ):

            relationship_id = relationship[
                "relationship_id"
            ]

            relationship_reports[
                relationship_id
            ] = evaluate_quarantine_relationship(

                tables[
                    relationship["child_role"]
                ],

                tables[
                    relationship["parent_role"]
                ],

                relationship
            )

        ownership_report = (
            evaluate_quarantine_ownership(

                records_df,

                violations_df,

                attempts_df
            )
        )

        count_report = (
            reconcile_quarantine_child_counts(

                records_df,

                violations_df,

                attempts_df
            )
        )

    valid = (

        local_valid

        and all(

            report["valid"]

            for report
            in relationship_reports.values()
        )

        and ownership_report is not None

        and ownership_report["valid"]

        and count_report is not None

        and count_report["valid"]
    )

    return {

        "framework_version":
            QUARANTINE_CROSS_TABLE_VERSION,

        "execution_mode": "DRY_RUN",

        "table_reports": table_reports,

        "relationship_reports":
            relationship_reports,

        "ownership_report": ownership_report,

        "count_report": count_report,

        "local_integrity_valid": local_valid,

        "cross_table_checks_executed":
            local_valid,

        "valid": valid,

        "decision":

            "INTEGRITY_VERIFIED"

            if valid

            else "RECONCILIATION_FAILED",

        "persistent_writes_requested": 0,

        "automatic_repair_applied": False,

        "production_enforcement_allowed": False
    }

def evaluate_quarantine_ownership(
    records_df,
    violations_df,
    attempts_df
):

    parent_entities = records_df.select(

        "quarantine_id",

        F.col("entity").alias(
            "_parent_entity"
        )
    )

    violation_entities = (

        violations_df.join(

            parent_entities,

            on="quarantine_id",

            how="inner"
        )
    )

    entity_mismatches = violation_entities.filter(

        ~F.col("entity").eqNullSafe(
            F.col("_parent_entity")
        )

    ).count()

    attempt_owners = attempts_df.select(

        "attempt_id",

        F.col("quarantine_id").alias(
            "_attempt_owner"
        )
    )

    violation_attempts = (

        violations_df

        .filter(
            F.col("attempt_id").isNotNull()
        )

        .join(
            attempt_owners,
            on="attempt_id",
            how="inner"
        )
    )

    violation_owner_mismatches = (

        violation_attempts.filter(

            ~F.col("quarantine_id").eqNullSafe(
                F.col("_attempt_owner")
            )

        ).count()
    )

    active_attempts = (

        records_df

        .filter(
            F.col("active_attempt_id").isNotNull()
        )

        .join(

            attempt_owners,

            F.col("active_attempt_id")
            == F.col("attempt_id"),

            "inner"
        )
    )

    active_owner_mismatches = (

        active_attempts.filter(

            ~F.col("quarantine_id").eqNullSafe(
                F.col("_attempt_owner")
            )

        ).count()
    )

    metrics = {

        "violation_entity_mismatches":
            entity_mismatches,

        "violation_attempt_owner_mismatches":
            violation_owner_mismatches,

        "active_attempt_owner_mismatches":
            active_owner_mismatches
    }

    return {

        "metrics": metrics,

        "valid": all(
            value == 0
            for value in metrics.values()
        )
    }

def evaluate_quarantine_relationship(
    child_df,
    parent_df,
    relationship
):

    child_column = relationship["child_column"]

    parent_column = relationship["parent_column"]

    nullable = relationship["nullable"]

    parent_keys = (

        parent_df

        .select(
            F.col(parent_column).alias(
                "_reference_key"
            )
        )

        .filter(
            F.col("_reference_key").isNotNull()
        )

        .distinct()
    )

    child = child_df.select(

        F.col(child_column).alias(
            "_child_reference"
        )
    )

    joined = child.join(

        parent_keys,

        F.col("_child_reference")
        == F.col("_reference_key"),

        "left"
    )

    metrics = joined.agg(

        F.count("*").alias("child_records"),

        count_condition(

            F.col("_child_reference").isNull(),

            "null_references"
        ),

        count_condition(

            F.col("_child_reference").isNotNull()

            & F.col("_reference_key").isNull(),

            "orphan_references"
        )

    ).first().asDict()

    metrics["matched_references"] = (

        metrics["child_records"]

        - metrics["null_references"]

        - metrics["orphan_references"]
    )

    metrics["invalid_null_references"] = (

        0

        if nullable

        else metrics["null_references"]
    )

    return {

        "relationship_id":
            relationship["relationship_id"],

        "metrics": metrics,

        "valid":

            metrics["orphan_references"] == 0

            and metrics[
                "invalid_null_references"
            ] == 0
    }

def execute_unified_quality_engine(
    context,
    adapters,
    source_provider,
    decision_adapter
):

    require_engine_context(context)

    if not verify_unified_execution_plan_integrity()[
        "valid"
    ]:

        raise UnifiedEngineError(
            "Execution plan integrity failure"
        )

    if set(adapters) != set(UNIFIED_PLANNER_FAMILIES):

        raise UnifiedAdapterError(
            "Evaluator adapter inventory mismatch"
        )

    if not all(callable(a) for a in adapters.values()):

        raise UnifiedAdapterError(
            "Invalid evaluator adapter"
        )

    if not callable(source_provider):

        raise UnifiedAdapterError(
            "Invalid source provider"
        )

    if not callable(decision_adapter):

        raise UnifiedAdapterError(
            "Invalid decision adapter"
        )

    plan = get_unified_execution_plan()

    plan_lookup = {

        task["task_id"]: task

        for task in plan
    }

    states = resolve_unified_task_readiness(

        initialize_unified_task_states()
    )

    sources = {}

    task_results = {}

    task_summaries = {}

    task_errors = {}

    execution_trace = []

    combined_results = None

    decision_result = None

    reconciliation = None

    started = time.perf_counter()

    while True:

        ready = [

            task_id

            for task_id in UNIFIED_TASK_EXECUTION_ORDER

            if states[task_id]["status"] == "READY"
        ]

        if not ready:

            break

        for task_id in ready:

            task = plan_lookup[task_id]

            task_started = time.perf_counter()

            states = transition_unified_task(

                states,

                task_id,

                "RUNNING",

                "TASK_EXECUTION_STARTED"
            )

            try:

                if task["evaluator_family"] == (
                    "DECISION_AGGREGATION"
                ):

                    reconciliation = (
                        reconcile_unified_execution(

                            task_summaries,

                            plan,

                            context
                        )
                    )

                    if not reconciliation[
                        "complete_coverage_verified"
                    ]:

                        raise UnifiedCoverageError(
                            "Global coverage is incomplete"
                        )

                    combined_results = union_engine_results(

                        list(task_results.values())
                    )

                    decision_result = decision_adapter(

                        combined_results,

                        deepcopy(context),

                        deepcopy(reconciliation)
                    )

                    if decision_result is None:

                        raise UnifiedEngineError(
                            "Decision adapter returned no result"
                        )

                    completion = {

                        "status": "SUCCEEDED",

                        "reason_code":
                            "DECISION_AGGREGATION_COMPLETED"
                    }

                else:

                    entity = task["entity"]

                    if entity not in sources:

                        sources[entity] = source_provider(

                            entity,

                            deepcopy(context)
                        )

                    result = dispatch_unified_evaluation_task(

                        task,

                        sources[entity],

                        context,

                        adapters
                    )

                    task_results[task_id] = (
                        result["result_df"]
                    )

                    task_summaries[task_id] = (
                        result["summary"]
                    )

                    completion = result["summary"][
                        "completion"
                    ]

            except Exception as exc:

                task_errors[task_id] = {

                    "error_type":
                        type(exc).__name__,

                    "error_message":
                        str(exc)[:2000]
                }

                completion = {

                    "status": "FAILED",

                    "reason_code":
                        "TASK_EXECUTION_EXCEPTION"
                }

            states = transition_unified_task(

                states,

                task_id,

                completion["status"],

                completion["reason_code"]
            )

            execution_trace.append({

                "task_id": task_id,

                "status": completion["status"],

                "reason_code":
                    completion["reason_code"],

                "duration_seconds": round(

                    time.perf_counter() - task_started,

                    4
                )
            })

    if any(

        state["status"]

        not in UNIFIED_PLANNER_TERMINAL_STATES

        for state in states.values()
    ):

        raise UnifiedEngineError(
            "Execution ended with unresolved tasks"
        )

    status_counts = dict(

        Counter(

            state["status"]

            for state in states.values()
        )
    )

    execution_completed = (

        status_counts.get("SUCCEEDED", 0)

        == len(plan)

        and reconciliation is not None

        and reconciliation["complete_coverage_verified"]
    )

    return {

        "execution_id":
            context["execution_id"],

        "execution_mode":
            context["execution_mode"],

        "task_states":
            states,

        "task_results":
            task_results,

        "task_summaries":
            task_summaries,

        "task_errors":
            task_errors,

        "execution_trace":
            execution_trace,

        "task_status_counts":
            status_counts,

        "combined_results":
            combined_results,

        "decision_result":
            decision_result,

        "reconciliation":
            reconciliation,

        "execution_completed":
            execution_completed,

        "final_acceptance_allowed": False,

        "persistent_writes_requested": 0,

        "quarantine_records_written": 0,

        "enforcement_applied": False,

        "duration_seconds": round(

            time.perf_counter() - started,

            4
        )
    }

def financial_count_condition(condition):

    return F.coalesce(
        F.sum(
            F.when(condition, 1).otherwise(0)
        ),
        F.lit(0)
    ).cast("long")

def get_consolidated_quarantine_table(role):

    if not verify_consolidated_quarantine_registry()["valid"]:

        raise QuarantineInfrastructureError(
            "Consolidated registry integrity failure"
        )

    if role not in CONSOLIDATED_QUARANTINE_TABLE_REGISTRY:

        raise QuarantineInfrastructureError(
            f"Unknown quarantine role: {role}"
        )

    return deepcopy(

        CONSOLIDATED_QUARANTINE_TABLE_REGISTRY[role]
    )

def get_creation_catalog_metadata(table_name):

    quoted_name = quote_quarantine_table_name(
        table_name
    )

    rows = spark.sql(

        f"DESCRIBE TABLE EXTENDED {quoted_name}"

    ).collect()

    metadata = {}

    for row in rows:

        item = row.asDict(recursive=True)

        key = str(
            item.get("col_name") or ""
        ).strip()

        value = str(
            item.get("data_type") or ""
        ).strip()

        if key:

            metadata[key.lower()] = value

    return {

        "table_type":
            metadata.get("type", "").upper(),

        "provider":
            metadata.get("provider", "").lower(),

        "comment":
            metadata.get("comment"),

        "catalog":
            metadata.get("catalog"),

        "database":
            metadata.get("database"),

        "table":
            metadata.get("table")
    }

def get_dataset_schema_contract(entity):

    if entity not in DATASET_SCHEMA_RULE_BY_ENTITY:

        raise DatasetSchemaContractError(
            f"Unknown schema entity: {entity}"
        )

    if not verify_dataset_schema_registry_integrity()[
        "valid"
    ]:

        raise DatasetSchemaContractError(
            "Schema registry integrity failed"
        )

    rule_id = DATASET_SCHEMA_RULE_BY_ENTITY[
        entity
    ]

    return deepcopy(
        DATASET_SCHEMA_RULE_REGISTRY[rule_id]
    )

def get_dataset_uniqueness_contract(rule_id):

    if rule_id not in DATASET_UNIQUENESS_RULE_REGISTRY:

        raise DatasetUniquenessContractError(

            f"Unknown uniqueness rule: {rule_id}"
        )

    if not verify_dataset_uniqueness_registry_integrity()[
        "valid"
    ]:

        raise DatasetUniquenessContractError(
            "Uniqueness registry integrity failed"
        )

    return deepcopy(

        DATASET_UNIQUENESS_RULE_REGISTRY[
            rule_id
        ]
    )

def get_financial_dispatch_route(route_id):

    if not isinstance(route_id, str):

        raise FinancialDispatchError(
            "Route ID must be a string"
        )

    if route_id not in FINANCIAL_DISPATCH_ROUTES:

        raise FinancialDispatchError(
            f"Unknown financial route: {route_id}"
        )

    return deepcopy(
        FINANCIAL_DISPATCH_ROUTES[route_id]
    )

def get_financial_formula_contract(formula_id):

    if formula_id not in FINANCIAL_FORMULA_CONTRACTS:

        raise FinancialCalculationError(
            f"Unknown financial formula: {formula_id}"
        )

    return deepcopy(
        FINANCIAL_FORMULA_CONTRACTS[formula_id]
    )

def get_payment_lifecycle_overlay(rule_id):

    if rule_id not in PAYMENT_LIFECYCLE_OVERLAY:

        raise PaymentContractAlignmentError(
            f"Unknown overlay rule: {rule_id}"
        )

    overlay = deepcopy(
        PAYMENT_LIFECYCLE_OVERLAY[rule_id]
    )

    validation = validate_payment_lifecycle_overlay(
        overlay
    )

    if not validation["valid"]:

        raise PaymentContractAlignmentError(
            "Invalid payment lifecycle overlay",
            validation
        )

    return overlay

def get_quality_evaluation_context(entity):

    if entity not in QUALITY_EVALUATION_CONTEXTS:

        raise QualityContextError(
            f"Unknown evaluation context: {entity}"
        )

    return deepcopy(
        QUALITY_EVALUATION_CONTEXTS[entity]
    )

def get_quality_rule(rule_id):

    if rule_id not in QUALITY_RULE_INDEX:

        raise KeyError(
            f"Unknown quality rule: {rule_id}"
        )

    return deepcopy(
        QUALITY_RULE_INDEX[rule_id]
    )

def get_quality_rules(
    entity=None,
    rule_type=None,
    severity=None,
    scope=None,
    dimension=None,
    failure_action=None,
    lifecycle_state=None,
    enabled_only=False
):

    if type(enabled_only) is not bool:

        raise ValueError(
            "enabled_only must be boolean"
        )

    filters = {
        "by_entity": entity,
        "by_type": rule_type,
        "by_severity": severity,
        "by_scope": scope,
        "by_dimension": dimension,
        "by_action": failure_action,
        "by_lifecycle": lifecycle_state
    }

    selected_ids = set(
        QUALITY_RULE_INDEX
    )

    for index_name, value in filters.items():

        if value is not None:

            matching_ids = QUALITY_RULE_INDEXES[
                index_name
            ].get(value, [])

            selected_ids.intersection_update(
                matching_ids
            )

    selected_rules = [
        deepcopy(QUALITY_RULE_INDEX[rule_id])

        for rule_id in selected_ids

        if (
            not enabled_only
            or QUALITY_RULE_INDEX[rule_id]["enabled"]
        )
    ]

    return sorted(
        selected_rules,
        key=quality_rule_sort_key
    )

def get_quarantine_physical_schema(role):

    validation = (
        verify_quarantine_physical_schema_registry()
    )

    if not validation["valid"]:

        raise QuarantinePhysicalSchemaError(
            str(validation["errors"])
        )

    if role not in QUARANTINE_PHYSICAL_SCHEMAS:

        raise QuarantinePhysicalSchemaError(
            "Unknown quarantine table role"
        )

    return T.StructType.fromJson(

        deepcopy(

            QUARANTINE_PHYSICAL_SCHEMA_REGISTRY[
                role
            ]["schema_json"]
        )
    )

def get_relationship_contract(
    relationship_id
):

    if relationship_id not in RELATIONSHIP_REGISTRY:

        raise KeyError(

            f"Unknown relationship: {relationship_id}"
        )

    return deepcopy(

        RELATIONSHIP_REGISTRY[
            relationship_id
        ]
    )

def get_relationship_contracts(
    child_entity=None,
    parent_entity=None
):

    relationships = []

    for contract in RELATIONSHIP_REGISTRY.values():

        if (

            child_entity is not None

            and contract["child_entity"] != child_entity
        ):

            continue

        if (

            parent_entity is not None

            and contract["parent_entity"] != parent_entity
        ):

            continue

        relationships.append(

            deepcopy(contract)
        )

    return sorted(

        relationships,

        key=lambda item: (

            QUALITY_ENTITY_EXECUTION_ORDER.index(

                item["child_entity"]
            ),

            item["relationship_id"]
        )
    )

def get_relationship_execution_context(
    relationship_id
):

    if relationship_id not in (
        RELATIONSHIP_EXECUTION_CONTEXTS
    ):

        raise KeyError(

            f"Unknown relationship context: "
            f"{relationship_id}"
        )

    return deepcopy(

        RELATIONSHIP_EXECUTION_CONTEXTS[
            relationship_id
        ]
    )

def get_unified_execution_plan():

    if not verify_unified_execution_plan_integrity()[
        "valid"
    ]:

        raise UnifiedPlannerError(
            "Execution plan integrity failure"
        )

    return deepcopy(UNIFIED_EXECUTION_PLAN)

def get_unified_route(rule_id):

    if rule_id not in UNIFIED_ROUTE_REGISTRY:

        raise UnifiedRoutingError(
            f"Unknown unified route: {rule_id}"
        )

    route = deepcopy(
        UNIFIED_ROUTE_REGISTRY[rule_id]
    )

    validation = validate_unified_route_contract(
        route
    )

    if not validation["valid"]:

        raise UnifiedRoutingError(

            "Invalid unified route",

            validation
        )

    return route

def initialize_unified_task_states():

    return {

        task["task_id"]: {

            "status": "PENDING",

            "reason_code": "AWAITING_EXECUTION",

            "blocked_by": []
        }

        for task in get_unified_execution_plan()
    }

def inspect_quarantine_delta_table(role):

    if role not in CREATION_EXPECTED_NAMES:

        raise QuarantineTableCreationError(
            "Unknown quarantine table role"
        )

    table_name = CREATION_EXPECTED_NAMES[role]

    quoted_name = quote_quarantine_table_name(
        table_name
    )

    catalog_metadata = (
        get_creation_catalog_metadata(table_name)
    )

    if catalog_metadata["table_type"] != "MANAGED":

        raise QuarantineTableCreationError(

            f"Target is not a managed table: {table_name}"
        )

    if catalog_metadata["provider"] != "delta":

        raise QuarantineTableCreationError(

            f"Target is not a Delta table: {table_name}"
        )

    detail = spark.sql(

        f"DESCRIBE DETAIL {quoted_name}"

    ).first().asDict(recursive=True)

    history_before = spark.sql(

        f"DESCRIBE HISTORY {quoted_name} LIMIT 1"

    ).first().asDict(recursive=True)

    version_before = int(
        history_before["version"]
    )

    # Read the exact inspected Delta snapshot.

    df = (

        spark.read

        .option(
            "versionAsOf",
            version_before
        )

        .table(table_name)
    )

    actual_schema = df.schema

    record_count = df.count()

    expected_schema = get_quarantine_physical_schema(
        role
    )

    schema_comparison = compare_created_table_schema(

        expected_schema,

        actual_schema
    )

    actual_properties = dict(

        detail.get("properties") or {}
    )

    expected_properties = (

        QUARANTINE_PHYSICAL_TABLE_PROPERTIES[role]
    )

    property_mismatches = {

        key: {

            "expected": expected_value,

            "actual": actual_properties.get(key)
        }

        for key, expected_value
        in expected_properties.items()

        if actual_properties.get(key)
        != expected_value
    }

    detail_after = spark.sql(

        f"DESCRIBE DETAIL {quoted_name}"

    ).first().asDict(recursive=True)

    history_after = spark.sql(

        f"DESCRIBE HISTORY {quoted_name} LIMIT 1"

    ).first().asDict(recursive=True)

    version_after = int(
        history_after["version"]
    )

    state_stable = (

        detail["id"] == detail_after["id"]

        and version_before == version_after

        and detail.get("properties")
        == detail_after.get("properties")
    )

    expected_comment = (

        QUARANTINE_PHYSICAL_TABLE_COMMENTS[role]
    )

    return {

        "role": role,

        "table_name": table_name,

        "table_id": detail["id"],

        "format":

            str(
                detail.get("format", "")
            ).lower(),

        "table_type":

            catalog_metadata["table_type"],

        "delta_version": version_after,

        "latest_operation":

            history_after["operation"],

        "record_count": record_count,

        "field_count":

            len(actual_schema.fields),

        "required_field_count":

            sum(
                not field.nullable
                for field in actual_schema.fields
            ),

        "nullable_field_count":

            sum(
                field.nullable
                for field in actual_schema.fields
            ),

        "schema_json":

            actual_schema.jsonValue(),

        "schema_comparison":

            schema_comparison,

        "expected_schema_checksum":

            QUARANTINE_PHYSICAL_SCHEMA_REGISTRY[
                role
            ]["schema_checksum"],

        "actual_schema_signature_checksum":

            calculate_unified_checksum(
                creation_schema_signature(actual_schema)
            ),

        "property_mismatches":

            property_mismatches,

        "properties_match":

            len(property_mismatches) == 0,

        "comment_matches":

            detail.get("description") == expected_comment,

        "partition_columns":

            list(
                detail.get("partitionColumns") or []
            ),

        "clustering_columns":

            list(
                detail.get("clusteringColumns") or []
            ),

        "active_files":

            int(
                detail.get("numFiles") or 0
            ),

        "size_bytes":

            int(
                detail.get("sizeInBytes") or 0
            ),

        "state_stable":

            state_stable,

        "data_classification":

            actual_properties.get(
                "commercelake.data_classification"
            )
    }

def is_valid_quality_uuid(value):

    if not isinstance(value, str):
        return False

    try:
        UUID(value)
        return True

    except (ValueError, TypeError, AttributeError):
        return False

def normalize_financial_decimal(value):

    if isinstance(value, bool):

        raise FinancialCalculationError(
            "Boolean values are not financial decimals"
        )

    if not isinstance(value, (str, int, Decimal)):

        raise FinancialCalculationError(
            "Use string, integer or Decimal values. "
            "Floating-point inputs are not supported."
        )

    try:

        result = Decimal(value)

    except (InvalidOperation, ValueError, TypeError) as exc:

        raise FinancialCalculationError(
            f"Invalid decimal value: {value}"
        ) from exc

    if not result.is_finite():

        raise FinancialCalculationError(
            "Non-finite financial values are unsupported"
        )

    return result

def normalize_financial_tolerance(value):

    tolerance = normalize_financial_decimal(value)

    if tolerance < Decimal("0.00"):

        raise FinancialCalculationError(
            "Financial tolerance cannot be negative"
        )

    if tolerance > FINANCIAL_MAX_MONEY:

        raise FinancialCalculationError(
            "Financial tolerance exceeds supported range"
        )

    if tolerance != tolerance.quantize(Decimal("0.01")):

        raise FinancialCalculationError(
            "Financial tolerance must be representable "
            "at monetary scale 2"
        )

    return tolerance.quantize(Decimal("0.01"))

def normalize_full_financial_route(
    route_id,
    entity,
    evaluated_df
):

    identity_column = (
        "order_item_id"
        if entity == "order_items"
        else "payment_id"
    )

    if route_id == "PAYMENT_BUSINESS_SUITE":

        normalized = normalize_payment_business_results(
            evaluated_df,
            identity_column=identity_column
        )

    elif route_id == "FIN_ORDER_PAYMENT_RECON":

        normalized = evaluated_df.select(

            F.col(identity_column).alias(
                "record_identity"
            ),

            F.lit(route_id).alias("rule_id"),

            F.col("_fr_outcome").alias(
                "outcome"
            ),

            F.col("_fr_reason_code").alias(
                "reason_code"
            )
        )

    else:

        normalized = evaluated_df.select(

            F.col(identity_column).alias(
                "record_identity"
            ),

            F.lit(route_id).alias("rule_id"),

            F.col(
                "_financial_dispatch_result.outcome"
            ).alias("outcome"),

            F.col(
                "_financial_dispatch_result.reason_code"
            ).alias("reason_code")
        )

    return (
        normalized
        .withColumn(
            "entity",
            F.lit(entity)
        )
        .withColumn(
            "route_id",
            F.lit(route_id)
        )
        .withColumn(
            "rule_source",
            F.when(
                F.col("rule_id").startswith("DIAG_"),
                F.lit("SHADOW_DIAGNOSTIC")
            )
            .otherwise(
                F.lit("REGISTERED_RULE")
            )
        )
        .select(
            "entity",
            "record_identity",
            "route_id",
            "rule_id",
            "rule_source",
            "outcome",
            "reason_code"
        )
    )

def normalize_payment_business_results(
    evaluated_df,
    identity_column="payment_id"
):

    if identity_column not in evaluated_df.columns:

        raise FinancialRegressionError(
            f"Missing identity column: {identity_column}"
        )

    result_expression = (
        discover_payment_rule_result_expression(
            evaluated_df
        )
    )

    return evaluated_df.select(
        F.col(identity_column).alias("record_identity"),
        F.explode(result_expression).alias("rule_result")
    ).select(
        "record_identity",
        F.col("rule_result.rule_id").alias("rule_id"),
        F.col("rule_result.outcome").alias("outcome"),
        F.col("rule_result.reason_code").alias(
            "reason_code"
        )
    )

def normalize_quality_comparison_operator(operator):

    if not isinstance(operator, str):

        raise QualityEvaluationError(
            "Comparison operator must be a string"
        )

    operator = operator.strip().upper()

    operator = QUALITY_OPERATOR_ALIASES.get(
        operator,
        operator
    )

    if operator not in QUALITY_COMPARISON_OPERATORS:

        raise QualityEvaluationError(
            f"Unsupported comparison operator: {operator}"
        )

    return operator

def normalize_quality_numeric_boundary(value):

    if value is None:
        return None

    if isinstance(value, bool):

        raise QualityEvaluationError(
            "Boolean numerical boundary is invalid"
        )

    if not isinstance(
        value,
        (int, float, Decimal, str)
    ):

        raise QualityEvaluationError(
            "Unsupported numerical boundary type"
        )

    try:

        normalized = Decimal(str(value))

    except (
        InvalidOperation,
        ValueError,
        TypeError
    ) as exc:

        raise QualityEvaluationError(
            "Invalid numerical boundary"
        ) from exc

    if not normalized.is_finite():

        raise QualityEvaluationError(
            "Non-finite numerical boundary"
        )

    return normalized

def normalize_quality_reference_time(value):

    if isinstance(value, str):

        try:
            value = datetime.fromisoformat(
                value.replace("Z", "+00:00")
            )

        except ValueError as exc:

            raise QualityContextError(
                "Invalid reference timestamp"
            ) from exc

    if not isinstance(value, datetime):

        raise QualityContextError(
            "Reference time must be datetime or ISO string"
        )

    if value.tzinfo is None or value.utcoffset() is None:

        raise QualityContextError(
            "Reference time must be timezone-aware"
        )

    return value.astimezone(
        timezone.utc
    ).isoformat()

def normalize_registered_operator(operator):

    aliases = {
        "GTE": "GE",
        "LTE": "LE"
    }

    if not isinstance(operator, str):

        raise QualityDispatchError(
            "Comparison operator must be a string"
        )

    normalized = operator.strip().upper()

    return normalize_quality_comparison_operator(
        aliases.get(normalized, normalized)
    )

def normalize_temporal_reference_time(
    reference_time
):

    try:

        normalized = normalize_quality_reference_time(
            reference_time
        )

        return datetime.fromisoformat(
            normalized
        )

    except QualityContextError as exc:

        raise QualityEvaluationError(
            str(exc)
        ) from exc

def parent_key_count_condition(
    condition
):

    return F.coalesce(

        F.sum(

            F.when(

                condition,

                F.lit(1)

            ).otherwise(F.lit(0))
        ),

        F.lit(0)

    ).cast("long")

def persistence_checksum(value):

    serialized = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str
    )

    return hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()

def preparation_digest(value):

    return preparation_sha256(
        canonical_preparation_json(value)
    )

def preparation_json_default(value):

    if isinstance(value, datetime):

        if value.tzinfo is None:

            raise QuarantinePreparationError(
                "Timezone-aware datetime required"
            )

        return value.astimezone(
            timezone.utc
        ).isoformat()

    if isinstance(value, Decimal):

        if not value.is_finite():

            raise QuarantinePreparationError(
                "Non-finite decimal is not supported"
            )

        return format(value, "f")

    raise QuarantinePreparationError(
        f"Unsupported payload type: {type(value).__name__}"
    )

def preparation_sha256(value):

    if not isinstance(value, str):

        raise QuarantinePreparationError(
            "Checksum input must be a string"
        )

    return hashlib.sha256(
        value.encode("utf-8")
    ).hexdigest()

def prepare_quarantine_batch(
    candidates,
    context,
    prepared_at=None
):

    if not isinstance(candidates, list):

        raise QuarantinePreparationError(
            "Candidates must be a list"
        )

    authorize_quarantine_operation(

        "PREPARE_RECORDS",

        context,

        "records"
    )

    prepared_at = (

        prepared_at

        if prepared_at is not None

        else datetime.now(timezone.utc)
    )

    records = []

    violations = []

    seen_record_ids = set()

    seen_source_identities = set()

    seen_violation_ids = set()

    for candidate in candidates:

        result = prepare_quarantine_record(

            entity=candidate["entity"],

            payload=candidate["payload"],

            provenance=candidate["provenance"],

            violations=candidate["violations"],

            context=context,

            prepared_at=prepared_at
        )

        record = result["record"]

        quarantine_id = record["quarantine_id"]

        source_identity = record[
            "source_record_identity"
        ]

        if quarantine_id in seen_record_ids:

            raise QuarantinePreparationError(
                "Duplicate quarantine record in batch"
            )

        if source_identity in seen_source_identities:

            raise QuarantinePreparationError(
                "Duplicate source occurrence in batch"
            )

        seen_record_ids.add(quarantine_id)

        seen_source_identities.add(source_identity)

        records.append(record)

        for violation in result["violations"]:

            violation_id = violation["violation_id"]

            if violation_id in seen_violation_ids:

                raise QuarantinePreparationError(
                    "Duplicate violation in batch"
                )

            seen_violation_ids.add(violation_id)

            violations.append(violation)

    records_df = create_prepared_dataframe(

        records,

        "records"
    )

    violations_df = create_prepared_dataframe(

        violations,

        "violations"
    )

    return {

        "records_df": records_df,

        "violations_df": violations_df,

        "record_count": len(records),

        "violation_count": len(violations),

        "execution_mode": context["execution_mode"],

        "synthetic_only": True,

        "persistent_writes_requested": 0,

        "production_enforcement_applied": False
    }

def prepare_quarantine_business_key(
    entity,
    payload
):

    keys = BUSINESS_KEY_REQUIREMENTS[entity]

    business_key = {

        key: payload.get(key)

        for key in keys
    }

    if all(
        value is None
        for value in business_key.values()
    ):

        return None

    return canonical_preparation_json(
        business_key
    )

def prepare_quarantine_payload(payload):

    if not isinstance(payload, dict):

        raise QuarantinePreparationError(
            "Original payload must be a dictionary"
        )

    if not payload:

        raise QuarantinePreparationError(
            "Original payload cannot be empty"
        )

    serialized = canonical_preparation_json(
        payload
    )

    return {

        "original_payload": serialized,

        "payload_checksum":

            preparation_sha256(serialized)
    }

def prepare_quarantine_record(
    entity,
    payload,
    provenance,
    violations,
    context,
    prepared_at=None
):

    authorize_quarantine_operation(

        "PREPARE_RECORDS",

        context,

        "records"
    )

    if entity not in ENTITIES:

        raise QuarantinePreparationError(
            "Unsupported entity"
        )

    if not isinstance(violations, list):

        raise QuarantinePreparationError(
            "Violations must be a list"
        )

    if not violations:

        raise QuarantinePreparationError(
            "At least one eligible violation is required"
        )

    prepared_at = (

        prepared_at

        if prepared_at is not None

        else datetime.now(timezone.utc)
    )

    if (

        not isinstance(prepared_at, datetime)

        or prepared_at.tzinfo is None
    ):

        raise QuarantinePreparationError(
            "Timezone-aware preparation timestamp required"
        )

    identity = build_preparation_test_identity(

        entity,

        provenance
    )

    payload_result = prepare_quarantine_payload(
        payload
    )

    supplied_checksum = provenance.get(
        "payload_checksum"
    )

    if supplied_checksum is not None:

        if supplied_checksum != (
            payload_result["payload_checksum"]
        ):

            raise QuarantinePreparationError(
                "Original payload checksum mismatch"
            )

    quarantine_id = build_preparation_quarantine_id(

        entity,

        identity["source_record_identity"]
    )

    prepared_violations = [

        prepare_quarantine_violation(

            quarantine_id,

            entity,

            violation,

            context,

            prepared_at
        )

        for violation in violations
    ]

    violation_ids = [

        row["violation_id"]

        for row in prepared_violations
    ]

    if len(violation_ids) != len(set(violation_ids)):

        raise QuarantinePreparationError(
            "Duplicate violation identity"
        )

    highest_severity = max(

        [

            row["severity"]

            for row in prepared_violations
        ],

        key=lambda value:

            PREPARATION_SEVERITY_RANK[value]
    )

    row = {

        "quarantine_id": quarantine_id,

        "source_record_identity":

            identity["source_record_identity"],

        "entity": entity,

        "business_key_json":

            prepare_quarantine_business_key(

                entity,

                payload
            ),

        "original_payload":

            payload_result["original_payload"],

        "payload_checksum":

            payload_result["payload_checksum"],

        "source_file":

            provenance.get("source_file"),

        "source_file_identity":

            provenance.get("source_file_identity"),

        "source_row_ordinal":

            provenance.get("source_row_ordinal"),

        "source_event_id":

            provenance.get("source_event_id"),

        "source_identity_version":

            identity["source_identity_version"],

        "source_identity_strategy": identity["identity_mode"],
        "source_namespace": identity["source_namespace"],

        "source_batch_id":

            provenance.get("source_batch_id"),

        "source_pipeline_run_id":

            provenance.get("source_pipeline_run_id"),

        "source_record_hash":

            provenance.get("source_record_hash"),

        "source_ingestion_timestamp":

            provenance.get("source_ingestion_timestamp"),

        "first_quality_run_id":

            context["quality_run_id"],

        "first_execution_id":

            context["execution_id"],

        "first_registry_checksum":

            QUALITY_REGISTRY_CHECKSUM,

        "last_quality_run_id":

            context["quality_run_id"],

        "quarantine_status": "QUARANTINED",

        "highest_severity": highest_severity,

        "violation_count":

            len(prepared_violations),

        "attempt_count": 0,

        "active_attempt_id": None,

        "state_version": 0,

        "first_quarantined_at": prepared_at,

        "last_updated_at": prepared_at,

        "closed_at": None,

        "closure_reason_code": None,

        "closure_actor": None,

        "model_version": "1.1.0"
    }

    return {

        "record":

            project_prepared_row(
                row,
                "records"
            ),

        "violations":

            prepared_violations,

        "identity":

            identity,

        "synthetic": True,

        "persistent_writes_requested": 0,

        "production_enforcement_applied": False
    }

def prepare_quarantine_reprocessing_attempt(
    record,
    request,
    context,
    prepared_at=None
):

    validation = (
        validate_quarantine_correction_request(

            record,

            request,

            context
        )
    )

    if prepared_at is None:

        prepared_at = datetime.now(
            timezone.utc
        )

    if (
        not isinstance(prepared_at, datetime)

        or prepared_at.tzinfo is None

        or prepared_at.utcoffset() is None
    ):

        raise QuarantineReprocessingError(
            "Preparation timestamp must be timezone-aware"
        )

    prepared_at = prepared_at.astimezone(
        timezone.utc
    )

    attempt_id = build_quarantine_attempt_id(

        record["quarantine_id"],

        request["correction_request_id"]
    )

    request_fingerprint = (
        build_correction_request_fingerprint(

            record,

            request,

            validation
        )
    )

    # PREPARED is a synthetic staging outcome.
    # It is not an authorized persistent lifecycle state.

    attempt = {

        "attempt_id": attempt_id,

        "quarantine_id":
            record["quarantine_id"],

        "attempt_number":
            validation["next_attempt_number"],

        "correction_request_id":
            request["correction_request_id"],

        "corrected_payload":
            validation["corrected_payload"],

        "corrected_payload_checksum":
            validation["corrected_payload_checksum"],

        "correction_actor":
            request["correction_actor"],

        "correction_reason_code":
            request["correction_reason_code"],

        "quality_run_id": None,

        "execution_id": None,

        "registry_checksum": None,

        "quality_outcome": None,

        "attempt_outcome": "PREPARED",

        "failure_reason_code": None,

        "target_table": None,

        "target_table_id": None,

        "merge_execution_id": None,

        "merge_commit_version": None,

        "verified_target_version": None,

        "merge_reconciliation_checksum": None,

        "merge_verified": False,

        "started_at": prepared_at,

        "completed_at": None,

        "model_version":
            record["model_version"]
    }

    expected_schema = get_quarantine_physical_schema(
        "reprocessing_history"
    )

    if set(attempt) != set(expected_schema.fieldNames()):

        raise QuarantineReprocessingError(
            "Prepared attempt schema mismatch"
        )

    for field in expected_schema.fields:

        if not field.nullable and attempt[field.name] is None:

            raise QuarantineReprocessingError(
                f"Required attempt field missing: {field.name}"
            )

    contract = {

        "framework_version":
            QUARANTINE_REPROCESSING_VERSION,

        "attempt_id": attempt_id,

        "quarantine_id":
            record["quarantine_id"],

        "entity":
            record["entity"],

        "attempt_number":
            attempt["attempt_number"],

        "request_fingerprint":
            request_fingerprint,

        "expected_state_version":
            request["expected_state_version"],

        "original_payload_checksum":
            record["payload_checksum"],

        "corrected_payload_checksum":
            attempt["corrected_payload_checksum"],

        "changed_columns":
            validation["changed_columns"],

        "execution_mode": "DRY_RUN",

        "synthetic_only": True,

        "quality_validation_required": True,

        "quality_validation_performed": False,

        "lifecycle_update_applied": False,

        "physical_write_authorized": False,

        "silver_merge_authorized": False,

        "persistent_writes_requested": 0
    }

    return {

        "attempt": attempt,

        "contract": contract,

        "preparation_checksum":
            calculate_unified_checksum(contract)
    }

def prepare_quarantine_violation(
    quarantine_id,
    entity,
    violation,
    context,
    detected_at
):

    authorize_quarantine_operation(

        "PREPARE_VIOLATIONS",

        context,

        "violations"
    )

    normalized = validate_preparation_violation(

        violation,

        entity
    )

    violation_id = build_preparation_violation_id(

        quarantine_id=quarantine_id,

        rule_id=normalized["rule_id"],

        rule_version=normalized["rule_version"],

        effective_policy_checksum=

            PREPARATION_EFFECTIVE_POLICY_CHECKSUM,

        reason_code=normalized["reason_code"],

        attempt_id=None
    )

    row = {

        "violation_id": violation_id,

        "quarantine_id": quarantine_id,

        "attempt_id": None,

        "entity": entity,

        "rule_id": normalized["rule_id"],

        "rule_version": normalized["rule_version"],

        "rule_source": normalized["rule_source"],

        "evaluator_family":

            normalized["evaluator_family"],

        "severity": normalized["severity"],

        "failure_action":

            normalized["failure_action"],

        "outcome": "FAIL",

        "reason_code": normalized["reason_code"],

        "affected_columns_json":

            canonical_preparation_json(

                normalized["affected_columns"]
            ),

        "registry_checksum":

            QUALITY_REGISTRY_CHECKSUM,

        "route_registry_checksum":

            UNIFIED_ROUTE_REGISTRY_CHECKSUM,

        "effective_policy_checksum":

            PREPARATION_EFFECTIVE_POLICY_CHECKSUM,

        "quality_run_id":

            context["quality_run_id"],

        "execution_id":

            context["execution_id"],

        "evaluation_id":

            normalized["evaluation_id"],

        "detected_at": detected_at,

        "model_version": "1.1.0"
    }

    return project_prepared_row(
        row,
        "violations"
    )

def profile_parent_key_integrity(
    df,
    key_columns,
    entity_name,
    allow_empty=False
):

    started = time.perf_counter()

    if (

        not isinstance(entity_name, str)

        or not entity_name.strip()
    ):

        raise ParentKeyIntegrityError(
            "Entity name must be non-empty"
        )

    if type(allow_empty) is not bool:

        raise ParentKeyIntegrityError(
            "allow_empty must be boolean"
        )

    fields = validate_parent_key_columns(
        df,
        key_columns
    )

    null_expression = (
        build_parent_null_key_expression(
            df,
            key_columns
        )
    )

    blank_expression = (
        build_parent_blank_key_expression(
            df,
            key_columns
        )
    )

    valid_expression = (
        ~null_expression & ~blank_expression
    )

    # --------------------------------------------------------
    # Profile all input rows.
    # --------------------------------------------------------

    base_metrics = df.agg(

        F.count(F.lit(1)).alias(
            "total_records"
        ),

        parent_key_count_condition(

            null_expression

        ).alias("null_key_records"),

        parent_key_count_condition(

            blank_expression

        ).alias("blank_key_records"),

        parent_key_count_condition(

            null_expression & blank_expression

        ).alias("null_and_blank_key_records"),

        parent_key_count_condition(

            null_expression | blank_expression

        ).alias("invalid_key_records"),

        parent_key_count_condition(

            valid_expression

        ).alias("valid_key_records")

    ).first().asDict()

    # --------------------------------------------------------
    # Group only valid key tuples.
    #
    # No concatenation is used for composite keys.
    # --------------------------------------------------------

    valid_keys_df = (

        df.filter(valid_expression)

        .select(*[

            resolve_parent_key_column(
                df,
                column
            ).alias(f"_pk_{index}")

            for index, column in enumerate(key_columns)
        ])
    )

    internal_key_columns = [

        f"_pk_{index}"

        for index in range(len(key_columns))
    ]

    grouped_keys_df = (

        valid_keys_df

        .groupBy(*internal_key_columns)

        .agg(

            F.count(F.lit(1)).alias(
                "_key_occurrences"
            )
        )
    )

    occurrence = F.col("_key_occurrences")

    uniqueness_metrics = grouped_keys_df.agg(

        F.count(F.lit(1)).alias(
            "distinct_valid_keys"
        ),

        parent_key_count_condition(

            occurrence > 1

        ).alias("duplicate_key_groups"),

        F.coalesce(

            F.sum(

                F.when(

                    occurrence > 1,

                    occurrence

                ).otherwise(F.lit(0))
            ),

            F.lit(0)

        ).alias("duplicate_key_records"),

        F.coalesce(

            F.sum(

                F.when(

                    occurrence > 1,

                    occurrence - 1

                ).otherwise(F.lit(0))
            ),

            F.lit(0)

        ).alias("duplicate_excess_records"),

        F.coalesce(

            F.sum(occurrence),

            F.lit(0)

        ).alias("grouped_valid_records"),

        F.coalesce(

            F.max(occurrence),

            F.lit(0)

        ).alias("maximum_key_occurrences")

    ).first().asDict()

    metrics = {

        key: int(value)

        for key, value in {

            **base_metrics,

            **uniqueness_metrics

        }.items()
    }

    # --------------------------------------------------------
    # Reconcile parent key metrics.
    # --------------------------------------------------------

    reconciliation = {

        "record_partition": (

            metrics["valid_key_records"]

            + metrics["invalid_key_records"]

            == metrics["total_records"]
        ),

        "invalid_key_overlap": (

            metrics["null_key_records"]

            + metrics["blank_key_records"]

            - metrics["null_and_blank_key_records"]

            == metrics["invalid_key_records"]
        ),

        "grouped_record_count": (

            metrics["grouped_valid_records"]

            == metrics["valid_key_records"]
        ),

        "duplicate_excess_reconciliation": (

            metrics["valid_key_records"]

            - metrics["distinct_valid_keys"]

            == metrics["duplicate_excess_records"]
        ),

        "duplicate_group_reconciliation": (

            metrics["duplicate_key_records"]

            - metrics["duplicate_key_groups"]

            == metrics["duplicate_excess_records"]
        ),

        "duplicate_record_bounds": (

            0 <= metrics["duplicate_key_records"]

            <= metrics["valid_key_records"]
        ),

        "nonnegative_metrics": all(

            value >= 0

            for value in metrics.values()
        )
    }

    if not all(reconciliation.values()):

        raise ParentKeyIntegrityError(

            f"Parent key reconciliation failed: "
            f"{entity_name}",

            report={

                "metrics": metrics,

                "reconciliation": reconciliation
            }
        )

    integrity_valid = (

        metrics["invalid_key_records"] == 0

        and metrics["duplicate_key_groups"] == 0

        and (

            metrics["total_records"] > 0

            or allow_empty
        )
    )

    failure_reasons = []

    if metrics["null_key_records"] > 0:

        failure_reasons.append(
            "NULL_PARENT_KEYS"
        )

    if metrics["blank_key_records"] > 0:

        failure_reasons.append(
            "BLANK_PARENT_KEYS"
        )

    if metrics["duplicate_key_groups"] > 0:

        failure_reasons.append(
            "DUPLICATE_PARENT_KEYS"
        )

    if (

        metrics["total_records"] == 0

        and not allow_empty
    ):

        failure_reasons.append(
            "EMPTY_PARENT_STATE"
        )

    return {

        "entity": entity_name,

        "key_columns": deepcopy(key_columns),

        "key_data_types": [

            field.dataType.simpleString()

            for field in fields
        ],

        "key_arity": len(key_columns),

        "allow_empty": allow_empty,

        "metrics": metrics,

        "reconciliation": reconciliation,

        "integrity_valid": integrity_valid,

        "failure_reasons": failure_reasons,

        "status": (

            "PASS"

            if integrity_valid

            else "FAIL"
        ),

        "duration_seconds": round(

            time.perf_counter() - started,

            4
        ),

        "persistent_writes_requested": 0,

        "enforcement_applied": False
    }

def profile_quarantine_table_integrity(df, role):

    if role not in QUARANTINE_CROSS_TABLE_KEYS:

        raise QuarantineCrossTableError(
            f"Unsupported role: {role}"
        )

    schema = QUARANTINE_CROSS_TABLE_SCHEMAS[role]

    expected_types = {

        field.name: field.dataType

        for field in schema.fields
    }

    actual_types = {

        field.name: field.dataType

        for field in df.schema.fields
    }

    if (
        expected_types != actual_types

        or len(df.columns) != len(set(df.columns))
    ):

        raise QuarantineCrossTableError(
            f"{role}: incompatible logical schema"
        )

    key = QUARANTINE_CROSS_TABLE_KEYS[role]

    required_null = F.lit(False)

    for field in schema.fields:

        if not field.nullable:

            required_null = (
                required_null
                | F.col(field.name).isNull()
            )

    blank_key = (

        F.col(key).isNull()

        | (
            F.length(
                F.regexp_replace(
                    F.col(key),
                    r"[\s\p{Z}\u0085]+",
                    ""
                )
            ) == 0
        )
    )

    expressions = [

        F.count("*").alias("record_count"),

        F.countDistinct(key).alias(
            "distinct_primary_keys"
        ),

        count_condition(
            blank_key,
            "invalid_primary_keys"
        ),

        count_condition(
            required_null,
            "required_field_null_rows"
        )
    ]

    if role == "records":

        expressions.extend([

            F.countDistinct(
                "source_record_identity"
            ).alias(
                "distinct_source_identities"
            ),

            count_condition(

                ~F.col(
                    "source_record_identity"
                ).rlike("^[0-9a-f]{64}$")

                | F.col(
                    "source_record_identity"
                ).isNull(),

                "invalid_source_identities"
            ),

            count_condition(

                ~F.sha2(
                    F.col("original_payload"),
                    256
                ).eqNullSafe(
                    F.col("payload_checksum")
                ),

                "payload_checksum_mismatches"
            ),

            count_condition(

                (F.col("violation_count") < 0)

                | (F.col("attempt_count") < 0)

                | (F.col("state_version") < 0),

                "negative_state_values"
            )
        ])

    if role == "reprocessing_history":

        expressions.extend([

            count_condition(

                ~F.sha2(
                    F.col("corrected_payload"),
                    256
                ).eqNullSafe(
                    F.col("corrected_payload_checksum")
                ),

                "payload_checksum_mismatches"
            ),

            count_condition(

                F.col("attempt_number") <= 0,

                "invalid_attempt_numbers"
            )
        ])

    metrics = df.agg(
        *expressions
    ).first().asDict()

    metrics["duplicate_primary_key_rows"] = (

        metrics["record_count"]

        - metrics["distinct_primary_keys"]
    )

    if role == "records":

        metrics["duplicate_source_identity_rows"] = (

            metrics["record_count"]

            - metrics["distinct_source_identities"]
        )

    if role == "reprocessing_history":

        duplicate_attempt_numbers = (

            df.groupBy(
                "quarantine_id",
                "attempt_number"
            )

            .count()

            .filter(F.col("count") > 1)

            .count()
        )

        metrics["duplicate_attempt_number_groups"] = (
            duplicate_attempt_numbers
        )

    informational_fields = {

        "record_count",

        "distinct_primary_keys",

        "distinct_source_identities"
    }

    valid = all(

        value == 0

        for name, value in metrics.items()

        if name not in informational_fields
    )

    return {

        "role": role,

        "metrics": metrics,

        "valid": valid
    }

def project_effective_parent_keys(
    df,
    key_columns
):

    validate_parent_key_columns(

        df,

        key_columns
    )

    return df.select(*[

        resolve_parent_key_column(

            df,

            column
        )

        for column in key_columns
    ])

def project_prepared_row(row, role):
    if role not in PREPARATION_PHYSICAL_SCHEMAS:
        raise QuarantinePreparationError(f"Unsupported physical schema role: {role}")
    schema = PREPARATION_PHYSICAL_SCHEMAS[role]
    missing = [field.name for field in schema.fields
               if not field.nullable and row.get(field.name) is None]
    if missing:
        raise QuarantinePreparationError(
            f"Missing required physical fields for {role}: {missing}"
        )
    return {field.name: row.get(field.name) for field in schema.fields}

def quality_rule_sort_key(rule):

    # Schema compatibility must precede record validation.
    stage = (
        10
        if rule["rule_type"] == "DATA_TYPE"
        else QUALITY_SCOPE_PRIORITY[rule["scope"]]
    )

    return (
        stage,
        QUALITY_RULE_TYPE_PRIORITY[rule["rule_type"]],
        -QUALITY_SEVERITY_PRIORITY[rule["severity"]],
        rule["rule_id"]
    )

def quote_quarantine_identifier(value):

    return (

        "`"

        + validate_quarantine_sql_identifier(value)

        + "`"
    )

def quote_quarantine_sql_string(value):

    if not isinstance(value, str):

        raise QuarantinePhysicalSchemaError(
            "SQL string value required"
        )

    # Generated properties and comments use only
    # controlled project metadata.
    # Reject escape-sensitive characters.

    if any(

        character in value

        for character in ("'", "\\", "\x00", "\n", "\r")
    ):

        raise QuarantinePhysicalSchemaError(
            "Unsupported SQL string characters"
        )

    return "'" + value + "'"

def quote_quarantine_table_name(table_name):

    if table_name not in (
        QUARANTINE_PHYSICAL_TABLE_NAMES.values()
    ):

        raise QuarantinePhysicalSchemaError(
            "Unapproved quarantine table name"
        )

    return ".".join(

        quote_quarantine_identifier(part)

        for part in table_name.split(".")
    )

def read_full_record_snapshot(entity):

    baseline = SILVER_BASELINE_REPORTS[entity]

    context = get_quality_evaluation_context(entity)

    snapshot = (
        spark.read
        .format("delta")
        .option(
            "versionAsOf",
            baseline["delta_version"]
        )
        .table(baseline["table_name"])
    )

    # Normalize both schemas to dictionaries.

    expected_schema = baseline["schema_json"]

    if isinstance(expected_schema, str):

        expected_schema = json.loads(expected_schema)

    elif not isinstance(expected_schema, dict):

        raise QualityEvaluationError(
            f"Unsupported baseline schema representation: {entity}"
        )

    actual_schema = snapshot.schema.jsonValue()

    # Preserve strict structural schema validation.

    if actual_schema != expected_schema:

        raise QualityEvaluationError(
            f"Snapshot schema mismatch: {entity}"
        )

    if context["delta_version"] != baseline["delta_version"]:

        raise QualityEvaluationError(
            f"Context snapshot mismatch: {entity}"
        )

    return snapshot

def read_quarantine_planning_target(
    role,
    context
):

    require_planning_context(context)

    authorize_quarantine_operation(

        "INSPECT_TARGET",

        context,

        role
    )

    target = QUARANTINE_PERSISTENCE_TARGET_REGISTRY[
        role
    ]

    state = inspect_quarantine_delta_table(role)

    if state["table_id"] != target["table_id"]:

        raise QuarantineWritePlanningError(
            "Target table identity changed"
        )

    if state["delta_version"] != target["baseline_version"]:

        raise QuarantineWritePlanningError(
            "Target baseline version changed"
        )

    df = (

        spark.read

        .format("delta")

        .option(
            "versionAsOf",
            state["delta_version"]
        )

        .table(state["table_name"])
    )

    validate_planning_dataframe(

        df,

        role,

        "persistent_target"
    )

    final_state = inspect_quarantine_delta_table(
        role
    )

    if (

        final_state["table_id"] != state["table_id"]

        or final_state["delta_version"]
        != state["delta_version"]
    ):

        raise QuarantineWritePlanningError(
            "Target changed during snapshot discovery"
        )

    return {

        "df": df,

        "role": role,

        "table_name": state["table_name"],

        "table_id": state["table_id"],

        "delta_version": state["delta_version"],

        "record_count": state["record_count"],

        "snapshot_type": "PINNED_DELTA",

        "persistent_writes_requested": 0
    }

def reconcile_expected_insert_population(
    expected_df,
    observed_df,
    role
):

    validate_planning_dataframe(
        expected_df,
        role,
        "expected_insert_population"
    )

    validate_planning_dataframe(
        observed_df,
        role,
        "observed_insert_population"
    )

    key = QUARANTINE_PLANNING_KEYS[role]

    expected_keys = expected_df.select(key)

    observed_keys = observed_df.select(key)

    missing_df = expected_df.join(
        observed_keys,
        on=key,
        how="left_anti"
    )

    unexpected_df = observed_df.join(
        expected_keys,
        on=key,
        how="left_anti"
    )

    matched_expected_df = expected_df.join(
        observed_keys,
        on=key,
        how="left_semi"
    )

    matched_observed_df = observed_df.join(
        expected_keys,
        on=key,
        how="left_semi"
    )

    comparison = compare_quarantine_dataframes(
        matched_expected_df,
        matched_observed_df,
        role
    )

    expected_count = expected_df.count()

    observed_count = observed_df.count()

    missing_count = missing_df.count()

    unexpected_count = unexpected_df.count()

    matched_count = matched_expected_df.count()

    content_conflicts = comparison["missing_rows"]

    population_reconciled = (

        expected_count == matched_count + missing_count

        and observed_count == matched_count + unexpected_count
    )

    if not population_reconciled:

        raise QuarantineDeltaPersistenceError(
            "Observed population reconciliation failed"
        )

    report = {

        "role": role,

        "expected_count": expected_count,

        "observed_count": observed_count,

        "matched_count": matched_count,

        "missing_count": missing_count,

        "unexpected_count": unexpected_count,

        "content_conflicts": content_conflicts,

        "matched_content_verified":
            comparison["exact_match"],

        "population_reconciled":
            population_reconciled,

        "complete":

            missing_count == 0

            and unexpected_count == 0

            and content_conflicts == 0
    }

    return {

        "report": report,

        "missing_df": missing_df,

        "unexpected_df": unexpected_df,

        "matched_expected_df": matched_expected_df,

        "matched_observed_df": matched_observed_df
    }

def reconcile_quarantine_child_counts(
    records_df,
    violations_df,
    attempts_df
):

    violation_counts = (

        violations_df

        .groupBy("quarantine_id")

        .agg(
            F.count("*").alias(
                "_actual_violation_count"
            )
        )
    )

    attempt_counts = (

        attempts_df

        .groupBy("quarantine_id")

        .agg(

            F.count("*").alias(
                "_actual_attempt_count"
            ),

            F.max("attempt_number").alias(
                "_maximum_attempt_number"
            )
        )
    )

    reconciled = (

        records_df

        .join(
            violation_counts,
            on="quarantine_id",
            how="left"
        )

        .join(
            attempt_counts,
            on="quarantine_id",
            how="left"
        )

        .fillna({

            "_actual_violation_count": 0,

            "_actual_attempt_count": 0,

            "_maximum_attempt_number": 0
        })
    )

    metrics = reconciled.agg(

        F.count("*").alias(
            "parent_records"
        ),

        count_condition(

            F.col("violation_count")
            != F.col("_actual_violation_count"),

            "violation_count_mismatches"
        ),

        count_condition(

            F.col("attempt_count")
            != F.col("_actual_attempt_count"),

            "attempt_count_mismatches"
        ),

        count_condition(

            F.col("_actual_attempt_count")
            != F.col("_maximum_attempt_number"),

            "attempt_sequence_mismatches"
        ),

        F.coalesce(

            F.sum("violation_count"),

            F.lit(0)

        ).alias("stored_violation_count"),

        F.coalesce(

            F.sum("_actual_violation_count"),

            F.lit(0)

        ).alias("referenced_violation_count"),

        F.coalesce(

            F.sum("attempt_count"),

            F.lit(0)

        ).alias("stored_attempt_count"),

        F.coalesce(

            F.sum("_actual_attempt_count"),

            F.lit(0)

        ).alias("referenced_attempt_count")

    ).first().asDict()

    return {

        "metrics": metrics,

        "valid":

            metrics["violation_count_mismatches"] == 0

            and metrics["attempt_count_mismatches"] == 0

            and metrics["attempt_sequence_mismatches"] == 0
    }

def reconcile_unified_execution(
    task_summaries,
    plan,
    context
):

    evaluator_tasks = {

        task["task_id"]: task

        for task in plan

        if task["evaluator_family"]
            != "DECISION_AGGREGATION"
    }

    complete_task_inventory = (

        set(task_summaries)

        == set(evaluator_tasks)
    )

    total_expected = sum(

        summary["expected_evaluations"]

        for summary in task_summaries.values()
    )

    total_actual = sum(

        summary["actual_evaluations"]

        for summary in task_summaries.values()
    )

    registered = sum(

        summary["registered_evaluations"]

        for summary in task_summaries.values()
    )

    diagnostics = sum(

        summary["diagnostic_evaluations"]

        for summary in task_summaries.values()
    )

    outcomes = {

        outcome: sum(

            summary[outcome]

            for summary in task_summaries.values()
        )

        for outcome in ENGINE_OUTCOMES
    }

    coverage_verified = (

        complete_task_inventory

        and all(

            summary["coverage_verified"]

            for summary in task_summaries.values()
        )

        and total_expected == total_actual

        and registered + diagnostics == total_actual

        and sum(outcomes.values()) == total_actual
    )

    if context["execution_mode"] == "SHADOW":

        coverage_verified = (

            coverage_verified

            and total_actual
                == PLANNED_TOTAL_EVALUATIONS

            and registered
                == PLANNED_REGISTERED_EVALUATIONS

            and diagnostics
                == PLANNED_DIAGNOSTIC_EVALUATIONS
        )

    return {

        "complete_task_inventory":
            complete_task_inventory,

        "expected_evaluations":
            total_expected,

        "actual_evaluations":
            total_actual,

        "registered_evaluations":
            registered,

        "diagnostic_evaluations":
            diagnostics,

        "outcomes":
            outcomes,

        "complete_coverage_verified":
            coverage_verified
    }

def reprocessing_sha256(value):

    return hashlib.sha256(
        value.encode("utf-8")
    ).hexdigest()

def require_delta_execution_context(context):

    require_planning_context(context)

    if context["execution_mode"] != "DRY_RUN":

        raise QuarantineDeltaPersistenceError(
            "Only DRY_RUN execution is authorized"
        )

    if calculate_unified_checksum(
        QUARANTINE_DELTA_EXECUTION_POLICY
    ) != QUARANTINE_DELTA_EXECUTION_POLICY_CHECKSUM:

        raise QuarantineDeltaPersistenceError(
            "Delta execution policy integrity failure"
        )

    if not verify_quarantine_write_planning_integration()[
        "valid"
    ]:

        raise QuarantineDeltaPersistenceError(
            "Write planning integration integrity failure"
        )

def require_engine_context(context):

    validation = validate_unified_execution_context(
        context
    )

    if not validation["valid"]:

        raise UnifiedEngineError(
            f"Invalid execution context: {validation}"
        )

    if context["execution_mode"] not in {
        "SHADOW", "TEST"
    }:

        raise UnifiedEngineError(
            "Unsupported execution mode"
        )

    if any(

        context[field]

        for field in [

            "enforcement_allowed",

            "persistent_writes_allowed",

            "quarantine_writes_allowed"
        ]
    ):

        raise UnifiedEngineError(
            "Write or enforcement permission is forbidden"
        )

    return True

def require_financial_unique_identity(
    df,
    key_column,
    entity,
    allow_empty=False
):

    report = profile_parent_key_integrity(
        df,
        [key_column],
        entity,
        allow_empty=allow_empty
    )

    if not report["integrity_valid"]:

        raise FinancialReconciliationError(
            f"Invalid financial identity: {entity}",
            report
        )

    return report

def require_planning_context(context):

    validation = validate_quarantine_persistence_context(
        context
    )

    if not validation["valid"]:

        raise QuarantineWritePlanningError(
            "Invalid persistence context"
        )

    if context["execution_mode"] != "DRY_RUN":

        raise QuarantineWritePlanningError(
            "Only DRY_RUN planning is authorized"
        )

    if not verify_quarantine_planning_registry()["valid"]:

        raise QuarantineWritePlanningError(
            "Planning registry integrity failure"
        )

    if calculate_unified_checksum(

        QUARANTINE_WRITE_PLANNING_POLICY

    ) != QUARANTINE_WRITE_PLANNING_POLICY_CHECKSUM:

        raise QuarantineWritePlanningError(
            "Planning policy integrity failure"
        )

    authorize_quarantine_operation(

        "VALIDATE_WRITE_PLAN",

        context
    )

def require_preparation_checksum(value, field):

    if not valid_preparation_checksum(value):

        raise QuarantinePreparationError(
            f"Invalid SHA-256 field: {field}"
        )

    return value

def require_preparation_text(value, field):

    if not valid_preparation_text(value):

        raise QuarantinePreparationError(
            f"Invalid required text field: {field}"
        )

    return value

def require_reprocessing_context(context):

    require_delta_execution_context(context)

    if not verify_quarantine_reprocessing_registry()[
        "valid"
    ]:

        raise QuarantineReprocessingError(
            "Reprocessing registry integrity failure"
        )

    if not verify_quarantine_cross_table_integration()[
        "valid"
    ]:

        raise QuarantineReprocessingError(
            "Cross-table integration integrity failure"
        )

def require_valid_parent_key_integrity(
    report
):

    if not isinstance(report, dict):

        raise ParentKeyIntegrityError(

            "Parent integrity report must be a dictionary"
        )

    if (

        report.get("integrity_valid") is not True

        or report.get("status") != "PASS"

        or not report.get("reconciliation")

        or not all(

            value is True

            for value in report[
                "reconciliation"
            ].values()
        )
    ):

        raise ParentKeyIntegrityError(

            "Parent key integrity validation failed",

            report=deepcopy(report)
        )

    return True

def resolve_cross_entity_dispatch_inputs(
    context,
    child_df=None,
    parent_df=None,
    accepted_parent_df=None
):

    validation = (
        validate_cross_entity_dispatch_context(
            context
        )
    )

    if not validation["valid"]:

        raise CrossEntityDispatchError(

            "Dispatcher context validation failed",

            report=validation
        )

    relationship = (
        resolve_cross_entity_relationship(
            context["relationship_id"]
        )
    )["contract"]

    mode = context["execution_mode"]
    scope = context["reference_scope"]

    if mode == "SHADOW":

        # Prevent arbitrary DataFrames from being attributed
        # to actual Silver snapshots.

        if any(

            value is not None

            for value in [
                child_df,
                parent_df,
                accepted_parent_df
            ]
        ):

            raise CrossEntityDispatchError(
                "SHADOW execution does not accept "
                "external DataFrames"
            )

        child_entity = relationship["child_entity"]
        parent_entity = relationship["parent_entity"]

        for entity in {
            child_entity,
            parent_entity
        }:

            state = verify_full_record_table_state(
                entity
            )

            if not state["state_preserved"]:

                raise CrossEntityDispatchError(
                    f"Silver snapshot changed: {entity}"
                )

        child_df = read_full_record_snapshot(
            child_entity
        )

        parent_df = read_full_record_snapshot(
            parent_entity
        )

    else:

        # TEST mode uses explicitly supplied synthetic data.

        if not isinstance(child_df, DataFrame):

            raise CrossEntityDispatchError(
                "TEST mode requires a child DataFrame"
            )

        if not isinstance(parent_df, DataFrame):

            raise CrossEntityDispatchError(
                "TEST mode requires a parent DataFrame"
            )

    if scope == "PINNED_PARENT_SNAPSHOT":

        if accepted_parent_df is not None:

            raise CrossEntityDispatchError(
                "Pinned scope does not accept "
                "incoming parent candidates"
            )

    elif scope == "EFFECTIVE_PARENT_STATE":

        if not isinstance(
            accepted_parent_df,
            DataFrame
        ):

            raise CrossEntityDispatchError(
                "Effective scope requires accepted "
                "parent candidates"
            )

    try:

        compatibility = (
            validate_relationship_key_compatibility(

                child_df,

                parent_df,

                relationship["child_columns"],

                relationship["parent_columns"]
            )
        )

    except ParentKeyIntegrityError as exc:

        raise CrossEntityDispatchError(
            str(exc)
        ) from exc

    if not compatibility["compatible"]:

        raise CrossEntityDispatchError(

            "Incompatible child-parent key schemas",

            report=compatibility
        )

    # TEST fixtures must still conform to the registered
    # relationship key data types.

    for role, df, columns in [

        (
            "child",
            child_df,
            relationship["child_columns"]
        ),

        (
            "parent",
            parent_df,
            relationship["parent_columns"]
        )
    ]:

        entity = relationship[f"{role}_entity"]

        registered_schema = (
            SILVER_PROFILE_DFS[entity].schema
        )

        for column in columns:

            if (
                df.schema[column].dataType

                != registered_schema[column].dataType
            ):

                raise CrossEntityDispatchError(
                    f"Registered key type mismatch: "
                    f"{entity}.{column}"
                )

    return {

        "child_df":
            child_df,

        "parent_df":
            parent_df,

        "accepted_parent_df":
            accepted_parent_df,

        "relationship":
            relationship,

        "compatibility":
            compatibility
    }

def resolve_cross_entity_relationship(
    relationship_id
):

    if (
        not isinstance(relationship_id, str)
        or not relationship_id.strip()
    ):

        raise CrossEntityDispatchError(
            "Invalid relationship ID"
        )

    try:

        contract = get_relationship_contract(
            relationship_id
        )

    except KeyError as exc:

        raise CrossEntityDispatchError(
            f"Unknown relationship: {relationship_id}"
        ) from exc

    validation = validate_relationship_contract(
        contract
    )

    if not validation["valid"]:

        raise CrossEntityDispatchError(

            "Invalid relationship contract",

            report=validation
        )

    rule = resolve_cross_entity_rule(
        contract["rule_id"]
    )

    if (
        rule["entity"] != contract["child_entity"]

        or rule["related_entity"]
        != contract["parent_entity"]

        or rule["columns"]
        != contract["child_columns"]

        or rule["related_columns"]
        != contract["parent_columns"]

        or rule["null_policy"]
        != contract["null_policy"]

        or rule["failure_action"]
        != contract["failure_action"]
    ):

        raise CrossEntityDispatchError(
            "Rule and relationship contract mismatch"
        )

    return {
        "rule": rule,
        "contract": contract
    }

def resolve_cross_entity_rule(rule_id):

    if (
        not isinstance(rule_id, str)
        or not rule_id.strip()
    ):

        raise CrossEntityDispatchError(
            "Invalid cross-entity rule ID"
        )

    try:

        rule = get_quality_rule(rule_id)

    except KeyError as exc:

        raise CrossEntityDispatchError(
            f"Unknown quality rule: {rule_id}"
        ) from exc

    # Independently locate the canonical registry entry.

    canonical_matches = [

        registered_rule

        for entity_rules in QUALITY_RULE_REGISTRY.values()

        for registered_rule in entity_rules

        if registered_rule["rule_id"] == rule_id
    ]

    if (
        len(canonical_matches) != 1
        or canonical_matches[0] != rule
    ):

        raise CrossEntityDispatchError(
            "Quality rule index integrity mismatch"
        )

    validation = validate_quality_rule_contract(
        rule
    )

    if not validation["valid"]:

        raise CrossEntityDispatchError(

            "Invalid quality rule contract",

            report=validation
        )

    if rule["scope"] != "CROSS_ENTITY":

        raise CrossEntityDispatchError(
            "Rule is not a cross-entity rule"
        )

    if (
        rule["rule_type"]
        not in CROSS_ENTITY_SUPPORTED_RULE_TYPES
    ):

        raise CrossEntityDispatchError(
            f"Unsupported cross-entity rule type: "
            f"{rule['rule_type']}"
        )

    if (
        rule["enabled"] is not False
        or rule["lifecycle_state"] != "DRAFT"
    ):

        raise CrossEntityDispatchError(
            "Only disabled draft rules are supported"
        )

    return deepcopy(rule)

def resolve_dependency_order(graph):

    return [

        node

        for wave in resolve_dependency_waves(graph)

        for node in wave
    ]

def resolve_dependency_waves(graph):

    validate_dependency_graph(graph)

    remaining = set(graph)

    completed = set()

    waves = []

    while remaining:

        ready = sorted(

            node

            for node in remaining

            if set(graph[node]).issubset(completed)
        )

        if not ready:

            raise UnifiedPlannerError(

                "Circular dependency detected: "

                + str(sorted(remaining))
            )

        waves.append(ready)

        completed.update(ready)

        remaining.difference_update(ready)

    return waves

def resolve_effective_parent_state(
    committed_parent_df,
    accepted_parent_df,
    key_columns,
    entity_name,
    allow_empty_committed=False,
    allow_empty_effective=False
):

    started = time.perf_counter()

    compatibility = validate_effective_parent_inputs(

        committed_parent_df,

        accepted_parent_df,

        key_columns,

        entity_name,

        allow_empty_committed,

        allow_empty_effective
    )

    committed_report = (
        validate_effective_parent_component(

            df=committed_parent_df,

            key_columns=key_columns,

            entity_name=entity_name,

            component="committed",

            allow_empty=allow_empty_committed
        )
    )

    accepted_report = (
        validate_effective_parent_component(

            df=accepted_parent_df,

            key_columns=key_columns,

            entity_name=entity_name,

            component="accepted",

            allow_empty=True
        )
    )

    committed_keys_df = (
        project_effective_parent_keys(

            committed_parent_df,

            key_columns
        )
    )

    accepted_keys_df = (
        project_effective_parent_keys(

            accepted_parent_df,

            key_columns
        )
    )

    components = _build_effective_key_components(

        committed_keys_df,

        accepted_keys_df,

        key_columns
    )

    effective_keys_df = components[
        "effective_keys_df"
    ]

    effective_report = (
        validate_effective_parent_component(

            df=effective_keys_df,

            key_columns=key_columns,

            entity_name=entity_name,

            component="effective",

            allow_empty=allow_empty_effective
        )
    )

    committed_count = committed_report[
        "metrics"
    ]["total_records"]

    accepted_count = accepted_report[
        "metrics"
    ]["total_records"]

    effective_count = effective_report[
        "metrics"
    ]["total_records"]

    overlap_count = components[
        "overlapping_keys_df"
    ].count()

    new_count = components[
        "new_keys_df"
    ].count()

    unchanged_count = components[
        "unchanged_keys_df"
    ].count()

    missing_committed_count = (

        committed_keys_df.join(

            effective_keys_df,

            on=key_columns,

            how="left_anti"

        ).count()
    )

    missing_accepted_count = (

        accepted_keys_df.join(

            effective_keys_df,

            on=key_columns,

            how="left_anti"

        ).count()
    )

    metrics = {

        "committed_parent_records":
            committed_count,

        "accepted_parent_records":
            accepted_count,

        "overlapping_parent_keys":
            overlap_count,

        "new_parent_keys":
            new_count,

        "unchanged_parent_keys":
            unchanged_count,

        "effective_parent_keys":
            effective_count,

        "missing_committed_keys":
            missing_committed_count,

        "missing_accepted_keys":
            missing_accepted_count
    }

    reconciliation = {

        "accepted_key_partition":

            accepted_count
            == overlap_count + new_count,

        "committed_key_partition":

            committed_count
            == overlap_count + unchanged_count,

        "effective_key_count":

            effective_count
            == committed_count + new_count,

        "effective_union_reconciliation":

            effective_count
            == committed_count
            + accepted_count
            - overlap_count,

        "all_committed_keys_preserved":

            missing_committed_count == 0,

        "all_accepted_keys_preserved":

            missing_accepted_count == 0,

        "effective_key_uniqueness":

            effective_report[
                "metrics"
            ]["distinct_valid_keys"]
            == effective_count,

        "no_invalid_effective_keys":

            effective_report[
                "metrics"
            ]["invalid_key_records"] == 0,

        "nonnegative_metrics":

            all(
                value >= 0
                for value in metrics.values()
            )
    }

    if not all(reconciliation.values()):

        raise EffectiveParentStateError(

            "Effective parent reconciliation failed",

            report={

                "entity": entity_name,

                "metrics": metrics,

                "reconciliation": reconciliation
            }
        )

    report = {

        "entity":
            entity_name,

        "key_columns":
            deepcopy(key_columns),

        "reference_scope":
            EFFECTIVE_STATE_REFERENCE_SCOPE,

        "metrics":
            metrics,

        "compatibility":
            compatibility,

        "committed_integrity":
            committed_report,

        "accepted_integrity":
            accepted_report,

        "effective_integrity":
            effective_report,

        "reconciliation":
            reconciliation,

        "duration_seconds":

            round(
                time.perf_counter() - started,
                4
            ),

        "delete_operations_supported":
            False,

        "execution_mode":
            "SHADOW",

        "persistent_writes_requested":
            0,

        "enforcement_applied":
            False,

        "status":
            "SUCCESS"
    }

    return {

        "effective_keys_df":
            effective_keys_df,

        "new_keys_df":
            components["new_keys_df"],

        "overlapping_keys_df":
            components["overlapping_keys_df"],

        "unchanged_keys_df":
            components["unchanged_keys_df"],

        "report":
            report
    }

def resolve_financial_column(
    df,
    column_name,
    expected_type
):

    validate_financial_column(
        df,
        column_name,
        expected_type
    )

    escaped_name = column_name.replace("`", "``")

    return F.col(f"`{escaped_name}`")

def resolve_financial_dispatch_inputs(
    context,
    input_dfs=None
):

    validation = (
        validate_financial_dispatch_context(
            context
        )
    )

    if not validation["valid"]:

        raise FinancialDispatchError(
            "Invalid financial execution context",
            validation
        )

    route = get_financial_dispatch_route(
        context["route_id"]
    )

    required_entities = set(
        route["required_entities"]
    )

    if context["execution_mode"] == "SHADOW":

        if input_dfs is not None:

            raise FinancialDispatchError(
                "SHADOW mode rejects caller-supplied "
                "DataFrames"
            )

        resolved = {
            entity: read_full_record_snapshot(entity)

            for entity in route["required_entities"]
        }

    else:

        if not isinstance(input_dfs, dict):

            raise FinancialDispatchError(
                "TEST requires an entity-to-DataFrame "
                "dictionary"
            )

        if set(input_dfs) != required_entities:

            raise FinancialDispatchError(
                "TEST input entity mismatch",
                {
                    "expected": sorted(required_entities),
                    "actual": sorted(
                        map(str, input_dfs)
                    )
                }
            )

        resolved = dict(input_dfs)

    for entity, df in resolved.items():

        if not isinstance(df, DataFrame):

            raise FinancialDispatchError(
                f"Invalid DataFrame: {entity}"
            )

    return resolved

def resolve_gate_quarantine_eligibility(
    decision,
    batch_blocked
):

    valid_decisions = {

        "ACCEPT",

        "ACCEPT_WITH_WARNING",

        "QUARANTINE",

        "BLOCK_BATCH"
    }

    if decision not in valid_decisions:

        raise QualityGateError(
            f"Unknown quality decision: {decision}"
        )

    if type(batch_blocked) is not bool:

        raise QualityGateError(
            "batch_blocked must be boolean"
        )

    if batch_blocked:

        eligible = False

        reason = "BATCH_BLOCKED"

    elif decision == "QUARANTINE":

        eligible = True

        reason = "REJECTED_RECORD_ELIGIBLE"

    else:

        eligible = False

        reason = "DECISION_NOT_QUARANTINE"

    return {

        "decision": decision,

        "batch_blocked": batch_blocked,

        "quarantine_preparation_allowed":
            eligible,

        "reason_code": reason,

        "persistent_writes_requested": 0,

        "enforcement_applied": False
    }

def resolve_parent_key_column(
    df,
    column_name
):

    validate_parent_key_columns(
        df,
        [column_name]
    )

    escaped_name = column_name.replace(
        "`",
        "``"
    )

    return F.col(
        f"`{escaped_name}`"
    )

def resolve_qualified_fk_column(
    alias_name,
    column_name
):

    escaped_alias = alias_name.replace(
        "`", "``"
    )

    escaped_column = column_name.replace(
        "`", "``"
    )

    return F.col(

        f"`{escaped_alias}`."

        f"`{escaped_column}`"
    )

def resolve_quality_column(
    df,
    column_name,
    require_string=False
):

    validate_quality_dataframe_column(
        df=df,
        column_name=column_name,
        require_string=require_string
    )

    escaped_name = column_name.replace(
        "`", "``"
    )

    return F.col(
        f"`{escaped_name}`"
    )

def resolve_quality_gate_batch(
    record_decisions,
    expected_record_count,
    context
):

    authorize_quality_gate_operation(
        "PLAN_QUALITY_DECISIONS",
        context
    )

    if not isinstance(record_decisions, list):

        raise QualityGateDecisionError(
            "Record decisions must be a list"
        )

    if (
        type(expected_record_count) is not int
        or expected_record_count < 0
    ):

        raise QualityGateDecisionError(
            "Invalid expected record count"
        )

    counts = {
        decision: 0
        for decision
        in QUALITY_GATE_DECISION_REGISTRY
    }

    identities = set()

    errors = []

    for decision in record_decisions:

        if not isinstance(decision, dict):

            errors.append(
                "INVALID_RECORD_DECISION"
            )

            continue

        decision_name = decision.get("decision")

        if decision_name not in counts:

            errors.append(
                "UNKNOWN_RECORD_DECISION"
            )

            continue

        counts[decision_name] += 1

        entity = decision.get("entity")

        identity = decision.get("record_identity")

        if (
            entity not in ENTITIES
            or not isinstance(identity, str)
            or not identity.strip()
        ):

            errors.append(
                "INVALID_RECORD_IDENTITY"
            )

            continue

        identity_key = (
            entity,
            identity
        )

        if identity_key in identities:

            errors.append(
                "DUPLICATE_RECORD_DECISION"
            )

        identities.add(identity_key)

        if decision.get("gate_execution_id") != (
            context["gate_execution_id"]
        ):

            errors.append(
                "EXECUTION_CONTEXT_MISMATCH"
            )

        if decision.get(
            "decision_registry_checksum"
        ) != QUALITY_GATE_DECISION_REGISTRY_CHECKSUM:

            errors.append(
                "DECISION_REGISTRY_MISMATCH"
            )

        if decision.get("enforcement_applied") is not False:

            errors.append(
                "UNAUTHORIZED_ENFORCEMENT"
            )

        if decision.get(
            "persistent_writes_requested"
        ) != 0:

            errors.append(
                "UNAUTHORIZED_WRITE_REQUEST"
            )

        route = QUALITY_GATE_DECISION_REGISTRY[
            decision_name
        ]

        if (
            decision.get(
                "silver_merge_planning_allowed"
            ) is not route["silver_merge_planning"]

            or decision.get(
                "quarantine_preparation_allowed"
            ) is not route["quarantine_preparation"]

            or decision.get(
                "batch_blocked"
            ) is not route["batch_blocked"]
        ):

            errors.append(
                "DECISION_ROUTE_MISMATCH"
            )

    if len(record_decisions) != expected_record_count:

        errors.append(
            "RECORD_POPULATION_MISMATCH"
        )

    batch_blocked = (
        bool(errors)
        or counts["BLOCK_BATCH"] > 0
    )

    potential_accepted = (
        counts["ACCEPT"]
        + counts["ACCEPT_WITH_WARNING"]
    )

    potential_quarantine = (
        counts["QUARANTINE"]
    )

    return {
        "gate_execution_id":
            context["gate_execution_id"],

        "expected_records":
            expected_record_count,

        "observed_records":
            len(record_decisions),

        "decision_counts":
            counts,

        "batch_decision": (
            "BLOCK_BATCH"
            if batch_blocked
            else "ALLOW_SHADOW_ROUTING"
        ),

        "batch_blocked":
            batch_blocked,

        "potential_accepted_records":
            potential_accepted,

        "potential_quarantine_records":
            potential_quarantine,

        "merge_eligible_records": (
            0 if batch_blocked
            else potential_accepted
        ),

        "quarantine_eligible_records": (
            0 if batch_blocked
            else potential_quarantine
        ),

        "routing_errors":
            sorted(set(errors)),

        "persistent_writes_requested": 0,

        "enforcement_applied": False
    }

def resolve_quality_gate_record(
    entity,
    record_identity,
    rule_results,
    expected_rule_ids,
    context
):

    authorize_quality_gate_operation(
        "PLAN_QUALITY_DECISIONS",
        context
    )

    if entity not in ENTITIES:

        raise QualityGateDecisionError(
            "Unknown entity"
        )

    if (
        not isinstance(record_identity, str)
        or not record_identity.strip()
    ):

        raise QualityGateDecisionError(
            "Invalid record identity"
        )

    if calculate_gate_checksum(
        QUALITY_GATE_DECISION_REGISTRY
    ) != QUALITY_GATE_DECISION_REGISTRY_CHECKSUM:

        raise QualityGateDecisionError(
            "Decision registry changed"
        )

    if not isinstance(rule_results, list):

        raise QualityGateDecisionError(
            "Rule results must be a list"
        )

    if not isinstance(
        expected_rule_ids,
        (list, tuple, set)
    ):

        raise QualityGateDecisionError(
            "Invalid expected rule collection"
        )

    expected_ids = list(expected_rule_ids)

    if not all(
        isinstance(rule_id, str)
        and rule_id.strip()
        for rule_id in expected_ids
    ):

        raise QualityGateDecisionError(
            "Invalid expected rule identity"
        )

    if len(expected_ids) != len(set(expected_ids)):

        raise QualityGateDecisionError(
            "Duplicate expected rule identities"
        )

    expected_ids = set(expected_ids)

    observed_ids = []

    invalid_results = False

    identity_conflict = False

    for result in rule_results:

        validation = validate_gate_rule_result(
            result
        )

        if not validation["valid"]:

            invalid_results = True
            continue

        observed_ids.append(
            result["rule_id"]
        )

        if (
            result["entity"] != entity
            or result["record_identity"]
            != record_identity
        ):

            identity_conflict = True

    blocking_reasons = []

    if not expected_ids:

        blocking_reasons.append(
            "EMPTY_EXPECTED_RULE_SET"
        )

    if invalid_results:

        blocking_reasons.append(
            "INVALID_RULE_RESULT"
        )

    if identity_conflict:

        blocking_reasons.append(
            "RECORD_IDENTITY_CONFLICT"
        )

    if len(observed_ids) != len(set(observed_ids)):

        blocking_reasons.append(
            "DUPLICATE_RULE_RESULT"
        )

    missing_ids = expected_ids - set(observed_ids)

    unexpected_ids = set(observed_ids) - expected_ids

    if missing_ids:

        blocking_reasons.append(
            "MISSING_RULE_RESULTS"
        )

    if unexpected_ids:

        blocking_reasons.append(
            "UNEXPECTED_RULE_RESULTS"
        )

    if blocking_reasons:

        return build_gate_record_decision(
            entity=entity,
            record_identity=record_identity,
            decision="BLOCK_BATCH",
            reason_codes=blocking_reasons,
            failed_rule_ids=[],
            warning_rule_ids=[],
            evaluation_count=len(rule_results),
            expected_rule_count=len(expected_ids),
            context=context
        )

    selected_decision = "ACCEPT"

    reason_codes = []

    failed_rule_ids = []

    warning_rule_ids = []

    for result in rule_results:

        resolution = resolve_single_quality_outcome(
            result
        )

        candidate = resolution["decision"]

        if (
            QUALITY_GATE_DECISION_REGISTRY[
                candidate
            ]["priority"]
            >
            QUALITY_GATE_DECISION_REGISTRY[
                selected_decision
            ]["priority"]
        ):

            selected_decision = candidate

        if result["outcome"] in {"FAIL", "ERROR"}:

            failed_rule_ids.append(
                result["rule_id"]
            )

            reason_codes.append(
                resolution["reason_code"]
            )

        if (
            result["outcome"] == "FAIL"
            and result["severity"] == "WARNING"
        ):

            warning_rule_ids.append(
                result["rule_id"]
            )

    if not reason_codes:

        reason_codes.append(
            "NO_BLOCKING_QUALITY_VIOLATIONS"
        )

    return build_gate_record_decision(
        entity=entity,
        record_identity=record_identity,
        decision=selected_decision,
        reason_codes=reason_codes,
        failed_rule_ids=failed_rule_ids,
        warning_rule_ids=warning_rule_ids,
        evaluation_count=len(rule_results),
        expected_rule_count=len(expected_ids),
        context=context
    )

def resolve_quarantine_logical_type(field):

    if not isinstance(field, dict):

        raise QuarantinePhysicalSchemaError(
            "Logical field must be a dictionary"
        )

    candidates = []

    for key in (
        "logical_type",
        "data_type",
        "field_type",
        "type"
    ):

        if key in field:

            candidates.append(field[key])

    if not candidates:

        raise QuarantinePhysicalSchemaError(

            f"Missing logical type for "

            f"{field.get('name')}"
        )

    if any(

        not isinstance(value, str)

        for value in candidates
    ):

        raise QuarantinePhysicalSchemaError(
            "Logical type must be a string"
        )

    if len(set(candidates)) != 1:

        raise QuarantinePhysicalSchemaError(
            "Conflicting logical field types"
        )

    logical_type = candidates[0]

    if logical_type not in QUARANTINE_SPARK_TYPE_REGISTRY:

        raise QuarantinePhysicalSchemaError(

            f"Unsupported logical type: {logical_type}"
        )

    return logical_type

def resolve_single_quality_outcome(result):

    validation = validate_gate_rule_result(result)

    if not validation["valid"]:

        return {
            "decision": "BLOCK_BATCH",
            "reason_code": "INVALID_RULE_RESULT",
            "validation_errors": validation["errors"]
        }

    outcome = result["outcome"]

    if outcome == "ERROR":

        return {
            "decision": "BLOCK_BATCH",
            "reason_code": "RULE_EVALUATION_ERROR",
            "validation_errors": []
        }

    if outcome in {"PASS", "SKIP"}:

        return {
            "decision": "ACCEPT",
            "reason_code": (
                "RULE_PASSED"
                if outcome == "PASS"
                else "RULE_SKIPPED"
            ),
            "validation_errors": []
        }

    return {
        "decision": (
            QUALITY_GATE_FAILURE_ACTION_MAPPING[
                result["failure_action"]
            ]
        ),
        "reason_code": result["reason_code"],
        "validation_errors": []
    }

def resolve_unified_task_readiness(
    states,
    graph=None
):

    if graph is None:

        graph = UNIFIED_TASK_DEPENDENCY_GRAPH

    order = resolve_dependency_order(graph)

    # Validate structural integrity before refreshing
    # dependency-derived state.

    if not isinstance(states, dict):

        raise UnifiedPlannerError(
            "Invalid task state registry"
        )

    if set(states) != set(graph):

        raise UnifiedPlannerError(
            "Task state inventory mismatch"
        )

    updated = deepcopy(states)

    for task_id, state in updated.items():

        if not isinstance(state, dict):

            raise UnifiedPlannerError(
                f"Invalid task state: {task_id}"
            )

        if state.get("status") not in (
            UNIFIED_PLANNER_TASK_STATES
        ):

            raise UnifiedPlannerError(
                f"Unknown task status: {task_id}"
            )

        if not isinstance(
            state.get("blocked_by"),
            list
        ):

            raise UnifiedPlannerError(
                f"Invalid blocker list: {task_id}"
            )

        if not isinstance(
            state.get("reason_code"),
            str
        ):

            raise UnifiedPlannerError(
                f"Invalid reason code: {task_id}"
            )

        if not set(state["blocked_by"]).issubset(
            set(graph[task_id])
        ):

            raise UnifiedPlannerError(
                f"Unknown blocker: {task_id}"
            )

        # Preserve strict prerequisite validation for
        # running and terminal execution states.

        if state["status"] in {

            "RUNNING",
            "SUCCEEDED",
            "FAILED"
        }:

            if any(

                updated[dependency]["status"]
                != "SUCCEEDED"

                for dependency in graph[task_id]
            ):

                raise UnifiedPlannerError(
                    f"Unsatisfied task prerequisite: "
                    f"{task_id}"
                )

    # Refresh dependency-derived states in
    # topological order before strict validation.

    for task_id in order:

        state = updated[task_id]

        if state["status"] in {

            "SUCCEEDED",
            "FAILED",
            "RUNNING"
        }:

            continue

        dependencies = graph[task_id]

        blockers = sorted(

            dependency

            for dependency in dependencies

            if updated[dependency]["status"]
            in {"FAILED", "BLOCKED"}
        )

        if blockers:

            updated[task_id] = {

                "status": "BLOCKED",

                "reason_code":
                    "DEPENDENCY_FAILED_OR_BLOCKED",

                "blocked_by": blockers
            }

        elif all(

            updated[dependency]["status"]
            == "SUCCEEDED"

            for dependency in dependencies
        ):

            updated[task_id] = {

                "status": "READY",

                "reason_code":
                    "ALL_DEPENDENCIES_SATISFIED",

                "blocked_by": []
            }

        else:

            updated[task_id] = {

                "status": "PENDING",

                "reason_code":
                    "AWAITING_DEPENDENCIES",

                "blocked_by": []
            }

    # Retain the original strict validator.
    # Every refreshed state must satisfy it.

    validate_unified_task_states(
        updated,
        graph
    )

    return updated

def route_gate_populations(
    results_df,
    identities_df,
    expected_execution_id,
    context
):

    provenance = validate_gate_canonical_results(
        results_df,
        expected_execution_id,
        context
    )

    coverage = validate_gate_rule_coverage(
        results_df,
        identities_df
    )

    if not provenance["valid"] or not coverage["valid"]:

        raise QualityGateRoutingError(
            json.dumps({
                "decision": "BLOCK_BATCH",
                "provenance": provenance,
                "coverage": coverage
            })
        )

    decisions_df = aggregate_gate_record_decisions(
        results_df
    )

    dataset_results_df = (
        results_df
        .filter(F.col("result_grain") == "DATASET")
        .withColumn(
            "_priority",
            build_gate_priority_expression()
        )
    )

    # Dataset failures cannot be routed to an individual
    # quarantine record. Block conservatively.

    blocking_dataset_results = (
        dataset_results_df
        .filter(
            (F.col("_priority") >= 3)
            | F.col("outcome").isin("FAIL", "ERROR")
        )
        .count()
    )

    counts = {
        name: 0
        for name in QUALITY_GATE_DECISION_REGISTRY
    }

    for row in decisions_df.groupBy(
        "decision"
    ).count().collect():

        counts[row["decision"]] = row["count"]

    expected_records = identities_df.count()

    observed_records = sum(counts.values())

    decision_identities = decisions_df.select(
        "entity",
        "record_identity"
    )

    identity_preserved = (
        identities_df
        .exceptAll(decision_identities)
        .count() == 0
        and decision_identities
        .exceptAll(identities_df)
        .count() == 0
    )

    batch_blocked = (
        counts["BLOCK_BATCH"] > 0
        or blocking_dataset_results > 0
        or observed_records != expected_records
        or not identity_preserved
    )

    potential_accepted_df = decisions_df.filter(
        F.col("decision").isin(
            "ACCEPT",
            "ACCEPT_WITH_WARNING"
        )
    )

    potential_rejected_df = decisions_df.filter(
        F.col("decision") == "QUARANTINE"
    )

    accepted_df = (
        potential_accepted_df.limit(0)
        if batch_blocked
        else potential_accepted_df
    )

    rejected_df = (
        potential_rejected_df.limit(0)
        if batch_blocked
        else potential_rejected_df
    )

    return {
        "decisions_df": decisions_df,
        "accepted_df": accepted_df,
        "rejected_df": rejected_df,
        "dataset_results_df": dataset_results_df,

        "report": {
            "gate_execution_id":
                context["gate_execution_id"],

            "source_execution_id":
                expected_execution_id,

            "expected_records":
                expected_records,

            "observed_records":
                observed_records,

            "decision_counts":
                counts,

            "identity_preserved":
                identity_preserved,

            "blocking_dataset_results":
                blocking_dataset_results,

            "batch_blocked":
                batch_blocked,

            "merge_eligible_records":
                accepted_df.count(),

            "quarantine_eligible_records":
                rejected_df.count(),

            "provenance":
                provenance,

            "coverage":
                coverage,

            "persistent_writes_requested": 0,

            "enforcement_applied": False
        }
    }

def summarize_dataset_uniqueness(
    evaluated_df,
    key_columns,
    rule_id
):

    if not UNIQUENESS_OUTPUT_COLUMNS.issubset(

        set(evaluated_df.columns)
    ):

        raise DatasetUniquenessError(
            "Missing uniqueness result columns"
        )

    valid_key = (

        ~F.col("_uq_null_key")

        & ~F.col("_uq_blank_key")
    )

    duplicate_key = (

        valid_key

        & (F.col("_uq_key_occurrences") > 1)
    )

    metrics = evaluated_df.agg(

        F.count("*").alias("total_records"),

        *[

            uniqueness_count(

                F.col("_uq_outcome") == outcome

            ).alias(outcome.lower())

            for outcome in
            ["PASS", "FAIL", "SKIP", "ERROR"]
        ],

        uniqueness_count(

            F.col("_uq_null_key")

        ).alias("null_key_records"),

        uniqueness_count(

            F.col("_uq_blank_key")

        ).alias("blank_key_records"),

        uniqueness_count(

            F.col("_uq_null_key")

            & F.col("_uq_blank_key")

        ).alias("null_and_blank_key_records"),

        uniqueness_count(

            ~valid_key

        ).alias("invalid_key_records"),

        uniqueness_count(

            valid_key

        ).alias("valid_key_records"),

        uniqueness_count(

            duplicate_key

        ).alias("duplicate_key_records"),

        uniqueness_count(

            valid_key

            & (F.col("_uq_key_occurrences") == 1)

        ).alias("unique_key_records"),

        uniqueness_count(

            F.col("_uq_rule_id").isNull()

            | (F.col("_uq_rule_id") != rule_id)

        ).alias("incorrect_rule_records"),

        uniqueness_count(

            F.col("_uq_enforcement_applied").isNull()

            | F.col("_uq_enforcement_applied")

        ).alias("enforced_records")

    ).first().asDict()

    grouped = (

        evaluated_df

        .filter(valid_key)

        .groupBy(

            *[
                uniqueness_column(column)

                for column in key_columns
            ]
        )

        .agg(

            F.count("*").alias("occurrences")
        )
    )

    grouped_metrics = grouped.agg(

        F.count("*").alias("distinct_valid_keys"),

        uniqueness_count(

            F.col("occurrences") > 1

        ).alias("duplicate_key_groups"),

        F.coalesce(

            F.sum(

                F.col("occurrences") - 1
            ),

            F.lit(0)

        ).alias("duplicate_excess_records"),

        F.coalesce(

            F.sum("occurrences"),

            F.lit(0)

        ).alias("grouped_valid_records"),

        F.coalesce(

            F.max("occurrences"),

            F.lit(0)

        ).alias("maximum_key_occurrences")

    ).first().asDict()

    metrics.update(grouped_metrics)

    outcome_counts = {

        outcome: metrics[outcome.lower()]

        for outcome in
        ["PASS", "FAIL", "SKIP", "ERROR"]
    }

    reason_counts = {

        row["_uq_reason_code"]: row["count"]

        for row in (

            evaluated_df

            .groupBy("_uq_reason_code")

            .count()

            .collect()
        )
    }

    reconciliation = {

        "outcome_partition":

            sum(outcome_counts.values())

            == metrics["total_records"],

        "reason_partition":

            sum(reason_counts.values())

            == metrics["total_records"],

        "key_validity_partition":

            metrics["valid_key_records"]

            + metrics["invalid_key_records"]

            == metrics["total_records"],

        "invalid_key_overlap_reconciled":

            metrics["null_key_records"]

            + metrics["blank_key_records"]

            - metrics["null_and_blank_key_records"]

            == metrics["invalid_key_records"],

        "valid_key_partition":

            metrics["unique_key_records"]

            + metrics["duplicate_key_records"]

            == metrics["valid_key_records"],

        "grouped_record_population":

            metrics["grouped_valid_records"]

            == metrics["valid_key_records"],

        "duplicate_excess_reconciled":

            metrics["valid_key_records"]

            - metrics["distinct_valid_keys"]

            == metrics["duplicate_excess_records"],

        "duplicate_group_population":

            metrics["duplicate_key_records"]

            - metrics["duplicate_key_groups"]

            == metrics["duplicate_excess_records"],

        "correct_rule_identity":

            metrics["incorrect_rule_records"] == 0,

        "no_enforcement":

            metrics["enforced_records"] == 0
    }

    total = metrics["total_records"]

    evaluated_count = (

        outcome_counts["PASS"]

        + outcome_counts["FAIL"]
    )

    status = (

        "ERROR"

        if outcome_counts["ERROR"]

        else "FAIL"

        if outcome_counts["FAIL"]

        else "PASS"

        if outcome_counts["PASS"]

        else "SKIP"
    )

    return {

        "rule_id": rule_id,

        "key_columns": list(key_columns),

        "metrics": metrics,

        "outcome_counts": outcome_counts,

        "reason_counts": reason_counts,

        "reconciliation": reconciliation,

        "reconciled": all(
            reconciliation.values()
        ),

        "status": status,

        "pass_percentage": (

            round(

                outcome_counts["PASS"]

                / evaluated_count * 100,

                4
            )

            if evaluated_count else None
        ),

        "evaluation_coverage_percentage": (

            round(

                evaluated_count / total * 100,

                4
            )

            if total else None
        ),

        "persistent_writes_requested": 0,

        "quarantine_records_written": 0,

        "enforcement_applied": False
    }

def summarize_dispatched_financial_result(
    evaluated_df,
    result_format
):

    if result_format == "FORMULA_RESULT_STRUCT":

        outcome_column = F.col(
            "_financial_dispatch_result.outcome"
        )

        reason_column = F.col(
            "_financial_dispatch_result.reason_code"
        )

    elif result_format == "CROSS_ENTITY_NATIVE":

        outcome_column = F.col("_fr_outcome")
        reason_column = F.col("_fr_reason_code")

    elif result_format == "PAYMENT_BUSINESS_NATIVE":

        # Preserve the existing multi-rule result format.
        # Do not incorrectly count 14 rule outcomes
        # as 14 independent payment records.

        return {
            "summary_type": "NATIVE_MULTI_RULE_SUITE",
            "total_records": evaluated_df.count(),
            "rule_evaluations_per_record": len(
                PAYMENT_BUSINESS_RULE_IDS
            ),
            "outcome_summary_available": False
        }

    else:

        raise FinancialDispatchError(
            f"Unsupported result format: {result_format}"
        )

    rows = evaluated_df.select(
        outcome_column.alias("outcome"),
        reason_column.alias("reason_code")
    ).groupBy(
        "outcome",
        "reason_code"
    ).count().collect()

    outcomes = {
        "PASS": 0,
        "FAIL": 0,
        "SKIP": 0,
        "ERROR": 0
    }

    reasons = {}

    for row in rows:

        outcome = row["outcome"]
        reason = row["reason_code"]

        if outcome not in outcomes:

            raise FinancialDispatchError(
                f"Unknown financial outcome: {outcome}"
            )

        if not isinstance(reason, str) or not reason:

            raise FinancialDispatchError(
                "Invalid financial reason code"
            )

        outcomes[outcome] += row["count"]

        reasons[reason] = (
            reasons.get(reason, 0)
            + row["count"]
        )

    total = sum(outcomes.values())

    if total != sum(reasons.values()):

        raise FinancialDispatchError(
            "Financial outcome reconciliation failed"
        )

    return {
        "summary_type": "SINGLE_RULE",
        "total_records": total,
        "outcome_counts": outcomes,
        "reason_counts": reasons,
        "outcome_summary_available": True,
        "data_quality_status": (
            "ERROR" if outcomes["ERROR"]
            else "FAIL" if outcomes["FAIL"]
            else "PASS" if outcomes["PASS"]
            else "SKIP"
        )
    }

def summarize_engine_task(
    task,
    source_df,
    result_df,
    context
):

    validate_engine_task_results(

        task,

        result_df,

        context
    )

    coverage = verify_exact_task_coverage(

        task,

        source_df,

        result_df,

        context
    )

    rows = (

        result_df

        .groupBy(

            "outcome",

            "failure_action",

            "rule_source"
        )

        .count()

        .collect()
    )

    counts = {

        outcome: 0

        for outcome in ENGINE_OUTCOMES
    }

    batch_blocking_failures = 0

    registered_evaluations = 0

    diagnostic_evaluations = 0

    for row in rows:

        counts[row["outcome"]] += row["count"]

        if row["rule_source"] == "REGISTERED_RULE":

            registered_evaluations += row["count"]

        else:

            diagnostic_evaluations += row["count"]

        if (

            row["outcome"] == "FAIL"

            and row["failure_action"] == "FAIL_BATCH"

            and row["rule_source"] == "REGISTERED_RULE"
        ):

            batch_blocking_failures += row["count"]

    summary = {

        **counts,

        **coverage,

        "batch_blocking_failures":
            batch_blocking_failures,

        "registered_evaluations":
            registered_evaluations,

        "diagnostic_evaluations":
            diagnostic_evaluations
    }

    summary["completion"] = (
        classify_quality_task_completion(

            task["evaluator_family"],

            summary
        )
    )

    return summary

def summarize_foreign_key_evaluation(
    evaluated_df,
    relationship_id,
    expected_records=None
):

    if not isinstance(evaluated_df, DataFrame):

        raise ForeignKeyInputError(
            "Expected an evaluated DataFrame"
        )

    if not set(
        FOREIGN_KEY_RESULT_COLUMNS
    ).issubset(evaluated_df.columns):

        raise ForeignKeyInputError(
            "Missing foreign key result columns"
        )

    if expected_records is not None:

        if (
            type(expected_records) is not int
            or expected_records < 0
        ):

            raise ForeignKeyInputError(
                "Invalid expected record count"
            )

    outcome_column = F.col("_fk_outcome")

    reason_column = F.col("_fk_reason_code")

    valid_outcome_reason = reduce(

        lambda left, right: left | right,

        [

            (reason_column == reason)

            & (outcome_column == outcome)

            for reason, outcome in
            FOREIGN_KEY_REASON_OUTCOME_MAP.items()
        ],

        F.lit(False)
    )

    expressions = [

        F.count(F.lit(1)).alias(
            "total_records"
        ),

        parent_key_count_condition(

            ~F.coalesce(

                valid_outcome_reason,

                F.lit(False)
            )

        ).alias("invalid_outcome_reason_records"),

        parent_key_count_condition(

            ~F.col(
                "_fk_relationship_id"
            ).eqNullSafe(F.lit(relationship_id))

        ).alias("wrong_relationship_records"),

        parent_key_count_condition(

            ~F.col(
                "_fk_enforcement_applied"
            ).eqNullSafe(F.lit(False))

        ).alias("enforcement_metadata_errors")
    ]

    for outcome in sorted(
        FOREIGN_KEY_OUTCOMES
    ):

        expressions.append(

            parent_key_count_condition(

                outcome_column == outcome

            ).alias(f"outcome_{outcome}")
        )

    for reason in sorted(
        FOREIGN_KEY_REASON_OUTCOME_MAP
    ):

        expressions.append(

            parent_key_count_condition(

                reason_column == reason

            ).alias(f"reason_{reason}")
        )

    aggregate = evaluated_df.agg(

        *expressions

    ).first().asDict()

    total_records = int(
        aggregate["total_records"]
    )

    outcome_counts = {

        outcome: int(
            aggregate[f"outcome_{outcome}"]
        )

        for outcome in sorted(
            FOREIGN_KEY_OUTCOMES
        )
    }

    reason_counts = {

        reason: int(
            aggregate[f"reason_{reason}"]
        )

        for reason in sorted(
            FOREIGN_KEY_REASON_OUTCOME_MAP
        )
    }

    matched_records = reason_counts[
        "PARENT_KEY_FOUND"
    ]

    orphan_records = reason_counts[
        "PARENT_KEY_NOT_FOUND"
    ]

    blank_records = reason_counts[
        "BLANK_CHILD_KEY"
    ]

    null_records = sum(

        count

        for reason, count in reason_counts.items()

        if reason.startswith("NULL_CHILD_KEY")
    )

    join_evaluated_records = (

        matched_records

        + orphan_records
    )

    applicable_records = (

        outcome_counts["PASS"]

        + outcome_counts["FAIL"]
    )

    reconciliation = {

        "outcome_count_reconciliation": (

            sum(outcome_counts.values())

            == total_records
        ),

        "reason_count_reconciliation": (

            sum(reason_counts.values())

            == total_records
        ),

        "child_partition_reconciliation": (

            matched_records

            + orphan_records

            + null_records

            + blank_records

            == total_records
        ),

        "valid_outcome_reason_pairs": (

            aggregate[
                "invalid_outcome_reason_records"
            ] == 0
        ),

        "relationship_identity_preserved": (

            aggregate[
                "wrong_relationship_records"
            ] == 0
        ),

        "enforcement_metadata_preserved": (

            aggregate[
                "enforcement_metadata_errors"
            ] == 0
        ),

        "expected_record_count": (

            expected_records is None

            or total_records == expected_records
        )
    }

    if not all(reconciliation.values()):

        raise ForeignKeyEvaluationError(

            "Foreign key result reconciliation failed",

            report={

                "relationship_id":
                    relationship_id,

                "aggregate":
                    aggregate,

                "reconciliation":
                    reconciliation
            }
        )

    if outcome_counts["ERROR"] > 0:

        status = "ERROR"

    elif outcome_counts["FAIL"] > 0:

        status = "FAIL"

    elif outcome_counts["PASS"] > 0:

        status = "PASS"

    else:

        status = "SKIP"

    return {

        "relationship_id":
            relationship_id,

        "total_records":
            total_records,

        "matched_records":
            matched_records,

        "orphan_records":
            orphan_records,

        "null_key_records":
            null_records,

        "blank_key_records":
            blank_records,

        "join_evaluated_records":
            join_evaluated_records,

        "outcome_counts":
            outcome_counts,

        "reason_counts":
            reason_counts,

        "evaluation_coverage_percentage":
            calculate_percentage(

                applicable_records,

                total_records
            ),

        "pass_percentage":
            calculate_percentage(

                outcome_counts["PASS"],

                applicable_records
            ),

        "reference_match_percentage":
            calculate_percentage(

                matched_records,

                join_evaluated_records
            ),

        "orphan_percentage":
            calculate_percentage(

                orphan_records,

                join_evaluated_records
            ),

        "reconciliation":
            reconciliation,

        "status":
            status,

        "enforcement_applied":
            False,

        "persistent_writes_requested":
            0
    }

def summarize_quarantine_write_actions(
    classified_df,
    expected_count
):

    action_counts = {

        "INSERT": 0,

        "NO_CHANGES": 0,

        "CONFLICT": 0
    }

    rows = (

        classified_df

        .groupBy("_planned_action")

        .count()

        .collect()
    )

    for row in rows:

        action = row["_planned_action"]

        if action not in action_counts:

            raise QuarantineWritePlanningError(
                "Unknown planned action"
            )

        action_counts[action] = row["count"]

    total = sum(action_counts.values())

    if total != expected_count:

        raise QuarantineWritePlanningError(
            "Planned action population mismatch"
        )

    reason_counts = [

        row.asDict()

        for row in

        classified_df

        .groupBy(

            "_planned_action",

            "_planning_reason_code"
        )

        .count()

        .orderBy(

            "_planned_action",

            "_planning_reason_code"
        )

        .collect()
    ]

    return {

        "source_records": expected_count,

        "planned_inserts": action_counts["INSERT"],

        "planned_no_changes":
            action_counts["NO_CHANGES"],

        "planned_conflicts":
            action_counts["CONFLICT"],

        "planned_updates": 0,

        "planned_deletes": 0,

        "action_counts": action_counts,

        "reason_counts": reason_counts,

        "population_reconciled": True
    }

def transition_unified_task(
    states,
    task_id,
    new_status,
    reason_code,
    graph=None
):

    if graph is None:

        graph = UNIFIED_TASK_DEPENDENCY_GRAPH

    validate_unified_task_states(states, graph)

    if task_id not in states:

        raise UnifiedPlannerError(
            f"Unknown task: {task_id}"
        )

    if not isinstance(reason_code, str):

        raise UnifiedPlannerError(
            "Invalid transition reason"
        )

    if not reason_code.strip():

        raise UnifiedPlannerError(
            "Empty transition reason"
        )

    current_status = states[task_id]["status"]

    allowed = UNIFIED_TASK_TRANSITIONS.get(
        current_status,
        set()
    )

    if new_status not in allowed:

        raise UnifiedPlannerError(

            f"Invalid transition: "

            f"{current_status} -> {new_status}"
        )

    updated = deepcopy(states)

    updated[task_id] = {

        "status": new_status,

        "reason_code": reason_code,

        "blocked_by": []
    }

    return resolve_unified_task_readiness(
        updated,
        graph
    )

def union_engine_results(dataframes):

    if not dataframes:

        return spark.createDataFrame(

            [],

            ENGINE_RESULT_SCHEMA
        )

    for df in dataframes:

        if not isinstance(df, DataFrame):

            raise UnifiedAdapterError(
                "Invalid evaluator result DataFrame"
            )

        if set(df.columns) != set(ENGINE_RESULT_COLUMNS):

            raise UnifiedAdapterError(
                "Canonical result column mismatch"
            )

        if len(df.columns) != len(ENGINE_RESULT_COLUMNS):

            raise UnifiedAdapterError(
                "Duplicate canonical result columns"
            )

    return reduce(

        lambda left, right:

            left.unionByName(right),

        [

            df.select(*ENGINE_RESULT_COLUMNS)

            for df in dataframes
        ]
    )

def uniqueness_column(column_name):

    escaped = column_name.replace("`", "``")

    return F.col(f"`{escaped}`")

def uniqueness_count(condition):

    return F.coalesce(

        F.sum(

            F.when(condition, 1).otherwise(0)
        ),

        F.lit(0)

    ).cast("long")

def valid_preparation_checksum(value):

    return (

        isinstance(value, str)

        and len(value) == 64

        and all(

            character in "0123456789abcdef"

            for character in value
        )
    )

def valid_preparation_text(value):

    return (

        isinstance(value, str)

        and bool(value.strip())
    )

def validate_conditional_target_columns(
    df,
    target_columns
):

    if (
        not isinstance(target_columns, (list, tuple))
        or not target_columns
    ):

        raise QualityEvaluationError(
            "Conditional target columns are required"
        )

    if any(

        not isinstance(column, str)
        or not column.strip()

        for column in target_columns
    ):

        raise QualityEvaluationError(
            "Invalid conditional target column"
        )

    if len(target_columns) != len(set(target_columns)):

        raise QualityEvaluationError(
            "Duplicate conditional target columns"
        )

    for column in target_columns:

        validate_quality_dataframe_column(
            df,
            column
        )

    return list(target_columns)

def validate_correction_text(value, field):

    if not isinstance(value, str) or not value.strip():

        raise QuarantineReprocessingError(
            f"Invalid correction field: {field}"
        )

    if len(value) > 256:

        raise QuarantineReprocessingError(
            f"Correction field exceeds maximum length: {field}"
        )

def validate_cross_entity_dispatch_context(
    context
):

    errors = []

    if not isinstance(context, dict):

        return {
            "valid": False,
            "errors": ["Context must be a dictionary"]
        }

    if (
        set(context)
        != CROSS_ENTITY_DISPATCH_CONTEXT_FIELDS
    ):

        return {
            "valid": False,
            "errors": ["Invalid dispatcher context fields"]
        }

    if not is_valid_quality_uuid(
        context["dispatch_id"]
    ):

        errors.append("Invalid dispatch ID")

    if context["quality_run_id"] != QUALITY_RUN_ID:

        errors.append("Quality run mismatch")

    mode = context["execution_mode"]
    scope = context["reference_scope"]

    if (
        not isinstance(mode, str)
        or mode not in CROSS_ENTITY_DISPATCH_MODES
    ):

        errors.append("Unsupported execution mode")

    if (
        not isinstance(scope, str)
        or scope not in CROSS_ENTITY_REFERENCE_SCOPES
    ):

        errors.append("Unsupported reference scope")

    # Actual Silver execution is restricted to pinned snapshots.
    # Effective state is available only for isolated testing.

    if (
        mode == "SHADOW"
        and scope != "PINNED_PARENT_SNAPSHOT"
    ):

        errors.append(
            "Effective state is not enabled for SHADOW execution"
        )

    if (
        context["quality_registry_checksum"]
        != QUALITY_REGISTRY_CHECKSUM
    ):

        errors.append("Quality registry checksum mismatch")

    if (
        context["relationship_registry_checksum"]
        != RELATIONSHIP_REGISTRY_CHECKSUM
    ):

        errors.append(
            "Relationship registry checksum mismatch"
        )

    if (
        context["dispatcher_version"]
        != CROSS_ENTITY_DISPATCHER_VERSION
    ):

        errors.append("Dispatcher version mismatch")

    try:

        registry_validation = (
            verify_parent_integrity_registries()
        )

        if not registry_validation["valid"]:

            errors.append("Registry integrity failure")

        resolve_cross_entity_relationship(
            context["relationship_id"]
        )

        nested_context = context[
            "relationship_context"
        ]

        nested_validation = (
            validate_relationship_execution_context(
                nested_context
            )
        )

        if not nested_validation["valid"]:

            errors.append(
                "Invalid nested relationship context"
            )

        expected_context = (
            get_relationship_execution_context(
                context["relationship_id"]
            )
        )

        if nested_context != expected_context:

            errors.append(
                "Relationship context identity mismatch"
            )

    except (
        CrossEntityDispatchError,
        RelationshipContextError,
        RelationshipContractError,
        KeyError,
        TypeError,
        ValueError
    ) as exc:

        errors.append(str(exc))

    try:

        json.dumps(
            context,
            allow_nan=False
        )

    except (TypeError, ValueError):

        errors.append(
            "Context is not JSON serializable"
        )

    return {
        "valid": len(errors) == 0,
        "errors": errors
    }

def validate_dataset_schema_result(
    result,
    context
):

    errors = []

    if not isinstance(result, dict):

        return {

            "valid": False,

            "errors": ["Result must be a dictionary"]
        }

    if set(result) != DATASET_SCHEMA_RESULT_REQUIRED_FIELDS:

        return {

            "valid": False,

            "errors": ["Incorrect result fields"]
        }

    if not validate_unified_execution_context(
        context
    )["valid"]:

        errors.append("Invalid execution context")

    entity = result["entity"]

    if entity not in ENTITIES:

        return {

            "valid": False,

            "errors": ["Unknown result entity"]
        }

    contract = get_dataset_schema_contract(entity)

    comparison = result["comparison"]

    if not isinstance(comparison, dict):

        return {

            "valid": False,

            "errors": ["Invalid schema comparison"]
        }

    expected_fields = {

        "execution_id":
            context["execution_id"],

        "quality_run_id":
            context["quality_run_id"],

        "execution_mode":
            context["execution_mode"],

        "rule_id":
            contract["rule_id"],

        "rule_version":
            contract["rule_version"],

        "rule_source":
            "REGISTERED_RULE",

        "rule_type":
            "DATA_TYPE",

        "scope":
            "DATASET",

        "result_grain":
            "DATASET",

        "evaluator_family":
            "SCHEMA_VALIDATION",

        "severity":
            contract["severity"],

        "configured_failure_action":
            contract["configured_failure_action"],

        "expected_schema_checksum":
            contract["expected_schema_checksum"],

        "schema_registry_checksum":
            DATASET_SCHEMA_REGISTRY_CHECKSUM,

        "schema_policy_checksum":
            DATASET_SCHEMA_POLICY_CHECKSUM,

        "registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,

        "route_registry_checksum":
            UNIFIED_ROUTE_REGISTRY_CHECKSUM
    }

    for field, expected in expected_fields.items():

        if result[field] != expected:

            errors.append(
                f"Result field mismatch: {field}"
            )

    issues = comparison.get("issues")

    if not isinstance(issues, list):

        errors.append("Invalid issue collection")

        issues = []

    if any(

        not isinstance(issue, dict)

        or type(issue.get("blocking")) is not bool

        for issue in issues
    ):

        errors.append("Invalid schema issue contract")

    blocking_count = sum(

        issue.get("blocking") is True

        for issue in issues

        if isinstance(issue, dict)
    )

    diagnostic_count = len(issues) - blocking_count

    compatible = blocking_count == 0

    if comparison.get(
        "blocking_issue_count"
    ) != blocking_count:

        errors.append(
            "Blocking issue population mismatch"
        )

    if comparison.get(
        "diagnostic_issue_count"
    ) != diagnostic_count:

        errors.append(
            "Diagnostic issue population mismatch"
        )

    expected_outcome = (

        "PASS" if compatible else "FAIL"
    )

    expected_reason = (

        "SCHEMA_INCOMPATIBLE"

        if not compatible

        else (

            "SCHEMA_COMPATIBLE_WITH_DIAGNOSTICS"

            if diagnostic_count

            else "SCHEMA_COMPATIBLE"
        )
    )

    expected_decision = (

        "POTENTIAL_ACCEPT"

        if compatible

        else "POTENTIAL_BLOCK"
    )

    if result["outcome"] != expected_outcome:

        errors.append("Invalid schema outcome")

    if comparison.get("outcome") != expected_outcome:

        errors.append("Invalid comparison outcome")

    if result["reason_code"] != expected_reason:

        errors.append("Invalid schema reason code")

    if result["schema_compatible"] is not compatible:

        errors.append("Invalid compatibility flag")

    if comparison.get(
        "schema_compatible"
    ) is not compatible:

        errors.append(
            "Invalid comparison compatibility flag"
        )

    if result[
        "dependent_execution_allowed"
    ] is not compatible:

        errors.append(
            "Invalid dependent execution permission"
        )

    if result[
        "potential_batch_decision"
    ] != expected_decision:

        errors.append("Invalid potential batch decision")

    if context["execution_mode"] == "SHADOW":

        expected_provenance = (

            context["snapshot_provenance"][entity]
        )

    else:

        expected_provenance = None

    if result[
        "snapshot_provenance"
    ] != expected_provenance:

        errors.append("Invalid snapshot provenance")

    if result["persistent_writes_requested"] != 0:

        errors.append("Persistent writes prohibited")

    if result["quarantine_records_written"] != 0:

        errors.append("Quarantine writes prohibited")

    if result["enforcement_applied"] is not False:

        errors.append("Enforcement prohibited")

    return {

        "valid": not errors,

        "errors": errors
    }

def validate_dependency_graph(graph):

    if not isinstance(graph, dict) or not graph:

        raise UnifiedPlannerError(
            "Dependency graph must be a nonempty dictionary"
        )

    nodes = set(graph)

    for node, dependencies in graph.items():

        if not isinstance(node, str) or not node.strip():

            raise UnifiedPlannerError(
                "Invalid dependency node"
            )

        if not isinstance(dependencies, list):

            raise UnifiedPlannerError(
                f"Invalid dependency list: {node}"
            )

        if any(
            not isinstance(dep, str)
            for dep in dependencies
        ):

            raise UnifiedPlannerError(
                f"Invalid dependency identity: {node}"
            )

        if len(dependencies) != len(set(dependencies)):

            raise UnifiedPlannerError(
                f"Duplicate dependencies: {node}"
            )

        if node in dependencies:

            raise UnifiedPlannerError(
                f"Self dependency: {node}"
            )

        unknown = set(dependencies) - nodes

        if unknown:

            raise UnifiedPlannerError(
                f"Unknown dependencies: {sorted(unknown)}"
            )

    return True

def validate_effective_parent_component(
    df,
    key_columns,
    entity_name,
    component,
    allow_empty
):

    report = profile_parent_key_integrity(

        df=df,

        key_columns=key_columns,

        entity_name=f"{entity_name}_{component}",

        allow_empty=allow_empty
    )

    try:

        require_valid_parent_key_integrity(
            report
        )

    except ParentKeyIntegrityError as exc:

        raise EffectiveParentStateError(

            f"Invalid {component} parent state",

            report={

                "entity": entity_name,

                "component": component,

                "integrity_report": report,

                "evaluation_blocked": True,

                "effective_state_created": False
            }

        ) from exc

    return report

def validate_effective_parent_inputs(
    committed_parent_df,
    accepted_parent_df,
    key_columns,
    entity_name,
    allow_empty_committed=False,
    allow_empty_effective=False
):

    if not isinstance(
        committed_parent_df,
        DataFrame
    ):

        raise EffectiveParentStateError(
            "Committed parent must be a DataFrame"
        )

    if not isinstance(
        accepted_parent_df,
        DataFrame
    ):

        raise EffectiveParentStateError(
            "Accepted parent must be a DataFrame"
        )

    if (
        not isinstance(entity_name, str)
        or not entity_name.strip()
    ):

        raise EffectiveParentStateError(
            "Invalid parent entity name"
        )

    for flag in [

        allow_empty_committed,

        allow_empty_effective
    ]:

        if type(flag) is not bool:

            raise EffectiveParentStateError(
                "Empty-state flags must be boolean"
            )

    try:

        compatibility = (
            validate_relationship_key_compatibility(

                accepted_parent_df,

                committed_parent_df,

                key_columns,

                key_columns
            )
        )

    except ParentKeyIntegrityError as exc:

        raise EffectiveParentStateError(
            str(exc)
        ) from exc

    if not compatibility["compatible"]:

        raise EffectiveParentStateError(

            "Incompatible parent key schemas",

            report=compatibility
        )

    for df in [

        committed_parent_df,

        accepted_parent_df
    ]:

        names = [
            name.casefold()
            for name in df.columns
        ]

        if len(names) != len(set(names)):

            raise EffectiveParentStateError(
                "Ambiguous parent column names"
            )

    return compatibility

def validate_effective_parent_operations(
    operations
):

    if not isinstance(operations, list):

        raise EffectiveParentStateError(
            "Operations must be a list"
        )

    for operation in operations:

        if (

            not isinstance(operation, str)

            or operation not in
            EFFECTIVE_STATE_SUPPORTED_OPERATIONS
        ):

            raise EffectiveParentStateError(
                f"Unsupported operation: {operation}"
            )

    return True

def validate_engine_task_results(
    task,
    result_df,
    context
):

    require_engine_context(context)

    if not isinstance(result_df, DataFrame):

        raise UnifiedAdapterError(
            "Expected a Spark DataFrame"
        )

    if (

        set(result_df.columns)
            != set(ENGINE_RESULT_COLUMNS)

        or len(result_df.columns)
            != len(ENGINE_RESULT_COLUMNS)
    ):

        raise UnifiedAdapterError(
            "Invalid canonical result schema"
        )

    actual_types = {

        field.name: field.dataType

        for field in result_df.schema.fields
    }

    expected_types = {

        field.name: field.dataType

        for field in ENGINE_RESULT_SCHEMA.fields
    }

    if actual_types != expected_types:

        raise UnifiedAdapterError(
            "Canonical result data types do not match"
        )

    nonnullable_columns = [

        field.name

        for field in ENGINE_RESULT_SCHEMA.fields

        if not field.nullable
    ]

    invalid = reduce(

        lambda a, b: a | b,

        [

            F.col(column).isNull()

            for column in nonnullable_columns
        ]
    )

    invalid = (

        invalid

        | (~F.col("outcome").isin(*ENGINE_OUTCOMES))

        | (F.col("execution_id")
            != context["execution_id"])

        | (F.col("quality_run_id")
            != context["quality_run_id"])

        | (F.col("execution_mode")
            != context["execution_mode"])

        | (F.col("entity") != task["entity"])

        | (F.col("registry_checksum")
            != context["registry_checksum"])

        | (F.col("route_registry_checksum")
            != context["route_registry_checksum"])

        | F.col("enforcement_applied")

        | (

            F.length(

                F.regexp_replace(

                    F.col("reason_code"),

                    r"[\s\p{Z}\u0085\u000B\u000C]+",

                    ""
                )

            ) == 0
        )

        | (

            (F.col("result_grain") == "RECORD")

            & (

                F.col("record_identity").isNull()

                | (

                    F.length(

                        F.regexp_replace(

                            F.col("record_identity"),

                            r"[\s\p{Z}\u0085\u000B\u000C]+",

                            ""
                        )

                    ) == 0
                )
            )
        )

        | (

            (F.col("result_grain") == "DATASET")

            & F.col("record_identity").isNotNull()
        )
    )

    invalid_count = result_df.filter(

        F.coalesce(invalid, F.lit(True))

    ).count()

    if invalid_count:

        raise UnifiedAdapterError(

            f"Invalid canonical results: {invalid_count}"
        )

    route_columns = [

        "rule_id",

        "rule_source",

        "evaluator_family",

        "result_grain",

        "severity",

        "failure_action"
    ]

    actual_routes = (

        result_df

        .select(*route_columns)

        .distinct()

        .collect()
    )

    for row in actual_routes:

        values = row.asDict()

        rule_id = values["rule_id"]

        if rule_id not in task["rule_ids"]:

            raise UnifiedAdapterError(
                f"Unexpected rule: {rule_id}"
            )

        route = get_unified_route(rule_id)

        expected = {

            "rule_id": rule_id,

            "rule_source":
                route["rule_source"],

            "evaluator_family":
                route["evaluator_family"],

            "result_grain":
                route["result_grain"],

            "severity":
                route["severity"],

            "failure_action":
                route["configured_failure_action"]
        }

        if values != expected:

            raise UnifiedAdapterError(
                f"Route metadata mismatch: {rule_id}"
            )

    return True

def validate_financial_arithmetic_policy(
    rounding_mode,
    absolute_tolerance
):

    if rounding_mode not in (
        FINANCIAL_SUPPORTED_ROUNDING_MODES
    ):

        raise FinancialCalculationError(
            f"Unsupported rounding mode: {rounding_mode}"
        )

    tolerance = normalize_financial_tolerance(
        absolute_tolerance
    )

    return {
        "rounding_mode": rounding_mode,
        "absolute_tolerance": str(tolerance),
        "comparison_scale": 2,
        "relative_tolerance": "0",
        "currency_conversion_enabled": False,
        "policy_status": "DIAGNOSTIC_ONLY"
    }

def validate_financial_column(
    df,
    column_name,
    expected_type
):

    if not isinstance(df, DataFrame):

        raise FinancialCalculationError(
            "Expected a Spark DataFrame"
        )

    if not isinstance(column_name, str):

        raise FinancialCalculationError(
            "Column name must be a string"
        )

    matching_fields = [
        field
        for field in df.schema.fields
        if field.name.casefold() == column_name.casefold()
    ]

    if (
        len(matching_fields) != 1
        or matching_fields[0].name != column_name
    ):

        raise FinancialCalculationError(
            f"Missing or ambiguous column: {column_name}"
        )

    field = matching_fields[0]

    if field.dataType != expected_type:

        raise FinancialCalculationError(
            f"Invalid financial type for {column_name}: "
            f"expected {expected_type.simpleString()}, "
            f"received {field.dataType.simpleString()}"
        )

    return field

def validate_financial_dispatch_context(context):

    errors = []

    if not isinstance(context, dict):

        return {
            "valid": False,
            "errors": ["Context must be a dictionary"]
        }

    if set(context) != FINANCIAL_DISPATCH_CONTEXT_FIELDS:

        errors.append("Invalid context fields")

        return {
            "valid": False,
            "errors": errors
        }

    if not is_valid_quality_uuid(
        context["dispatch_id"]
    ):

        errors.append("Invalid dispatch identity")

    if context["quality_run_id"] != QUALITY_RUN_ID:

        errors.append("Quality run identity mismatch")

    route_id = context["route_id"]

    if (
        not isinstance(route_id, str)
        or route_id not in FINANCIAL_DISPATCH_ROUTES
    ):

        errors.append("Unknown route")

        return {
            "valid": False,
            "errors": errors
        }

    route = get_financial_dispatch_route(
        route_id
    )

    if context["entity"] != route["entity"]:

        errors.append("Entity mismatch")

    mode = context["execution_mode"]

    if mode not in FINANCIAL_DISPATCH_SUPPORTED_MODES:

        errors.append("Unsupported execution mode")

    if context["registry_checksum"] != (
        QUALITY_REGISTRY_CHECKSUM
    ):

        errors.append("Registry checksum mismatch")

    if context["route_checksum"] != (
        FINANCIAL_DISPATCH_ROUTE_CHECKSUM
    ):

        errors.append("Route checksum mismatch")

    if context["policy_checksum"] != (
        FINANCIAL_DISPATCH_POLICY_CHECKSUM
    ):

        errors.append("Policy checksum mismatch")

    if context["dispatcher_version"] != (
        FINANCIAL_DISPATCHER_VERSION
    ):

        errors.append("Dispatcher version mismatch")

    if context["enforcement_allowed"] is not False:

        errors.append("Enforcement is prohibited")

    if mode == "SHADOW":

        if context["reference_scope"] != (
            "PINNED_SILVER_SNAPSHOT"
        ):

            errors.append("Invalid SHADOW reference scope")

        expected_contexts = {
            entity:
                get_quality_evaluation_context(entity)

            for entity in route["required_entities"]
        }

        if context["snapshot_contexts"] != (
            expected_contexts
        ):

            errors.append("Snapshot context mismatch")

    elif mode == "TEST":

        if context["reference_scope"] != (
            "CALLER_SUPPLIED_TEST_FIXTURES"
        ):

            errors.append("Invalid TEST reference scope")

        if context["snapshot_contexts"] != {}:

            errors.append(
                "TEST must not claim Silver provenance"
            )

    return {
        "valid": not errors,
        "errors": errors
    }

def validate_financial_recon_schema(df, entity):

    if entity not in FINANCIAL_RECON_REQUIRED_SCHEMAS:

        raise FinancialReconciliationError(
            f"Unsupported financial entity: {entity}"
        )

    if not isinstance(df, DataFrame):

        raise FinancialReconciliationError(
            f"{entity}: expected Spark DataFrame"
        )

    errors = []

    for column_name, expected_type in (
        FINANCIAL_RECON_REQUIRED_SCHEMAS[entity].items()
    ):

        matches = [
            field
            for field in df.schema.fields
            if field.name.lower() == column_name.lower()
        ]

        if len(matches) != 1:

            errors.append(
                f"Missing or ambiguous column: {column_name}"
            )

            continue

        field = matches[0]

        if field.name != column_name:

            errors.append(
                f"Incorrect column name: {field.name}"
            )

        if field.dataType != expected_type:

            errors.append(
                f"{column_name}: expected "
                f"{expected_type.simpleString()}, "
                f"received {field.dataType.simpleString()}"
            )

    reserved = {
        name.lower()
        for name in FINANCIAL_RECON_RESERVED_COLUMNS
    }

    collisions = [
        name for name in df.columns
        if name.lower() in reserved
    ]

    if collisions:

        errors.append(
            f"Reserved result columns: {collisions}"
        )

    if errors:

        raise FinancialReconciliationError(
            f"Invalid financial schema: {entity}",
            {"errors": errors}
        )

    return {
        "entity": entity,
        "valid": True,
        "required_columns": list(
            FINANCIAL_RECON_REQUIRED_SCHEMAS[entity]
        )
    }

def validate_foreign_key_inputs(
    child_df,
    parent_df,
    child_columns,
    parent_columns,
    relationship_id,
    null_policy="FAIL",
    allow_empty_parent=False
):

    if not isinstance(child_df, DataFrame):

        raise ForeignKeyInputError(
            "Child must be a Spark DataFrame"
        )

    if not isinstance(parent_df, DataFrame):

        raise ForeignKeyInputError(
            "Parent must be a Spark DataFrame"
        )

    if (
        not isinstance(relationship_id, str)
        or not relationship_id.strip()
    ):

        raise ForeignKeyInputError(
            "Relationship ID must be non-empty"
        )

    if (
        not isinstance(null_policy, str)
        or null_policy not in
        FOREIGN_KEY_SUPPORTED_NULL_POLICIES
    ):

        raise ForeignKeyInputError(
            f"Unsupported null policy: {null_policy}"
        )

    if type(allow_empty_parent) is not bool:

        raise ForeignKeyInputError(
            "allow_empty_parent must be boolean"
        )

    # Prevent ambiguous column references.

    if len(child_df.columns) != len(
        set(child_df.columns)
    ):

        raise ForeignKeyInputError(
            "Duplicate child column names"
        )

    if len(parent_df.columns) != len(
        set(parent_df.columns)
    ):

        raise ForeignKeyInputError(
            "Duplicate parent column names"
        )

    # Conservatively reject case-insensitive ambiguity.

    for role, df in [
        ("child", child_df),
        ("parent", parent_df)
    ]:

        normalized_names = [
            column.casefold()
            for column in df.columns
        ]

        if len(normalized_names) != len(
            set(normalized_names)
        ):

            raise ForeignKeyInputError(
                f"Case-ambiguous {role} columns"
            )

    reserved_names = {
        name.casefold()
        for name in FOREIGN_KEY_RESULT_COLUMNS
    }

    collisions = [

        column

        for column in child_df.columns

        if column.casefold() in reserved_names
    ]

    if collisions:

        raise ForeignKeyInputError(
            f"Reserved result column collision: "
            f"{collisions}"
        )

    try:

        compatibility = (
            validate_relationship_key_compatibility(

                child_df,

                parent_df,

                child_columns,

                parent_columns
            )
        )

    except ParentKeyIntegrityError as exc:

        raise ForeignKeyInputError(
            str(exc)
        ) from exc

    if not compatibility["compatible"]:

        raise ForeignKeyInputError(

            "Child-parent key data types "
            "are incompatible",

            report=compatibility
        )

    return compatibility

def validate_future_tolerance(
    tolerance_seconds
):

    if (
        type(tolerance_seconds) is not int
        or tolerance_seconds < 0
    ):

        raise QualityEvaluationError(
            "Tolerance must be a non-negative integer"
        )

    return tolerance_seconds

def validate_gate_canonical_results(
    results_df,
    expected_execution_id,
    context
):

    authorize_quality_gate_operation(
        "PLAN_QUALITY_DECISIONS",
        context
    )

    missing_columns = (
        set(GATE_CANONICAL_COLUMNS)
        - set(results_df.columns)
    )

    if missing_columns:

        raise QualityGateRoutingError(
            f"Missing canonical columns: {missing_columns}"
        )

    expected = GATE_AUTHORITATIVE_ROUTES_DF.select(
        F.col("rule_id").alias("_expected_rule_id"),
        *[
            F.col(column).alias(f"_expected_{column}")
            for column in [
                "entity",
                "rule_source",
                "evaluator_family",
                "result_grain",
                "severity",
                "failure_action"
            ]
        ]
    )

    joined = results_df.join(
        F.broadcast(expected),
        results_df["rule_id"]
        == expected["_expected_rule_id"],
        "left"
    )

    invalid = (
        F.col("_expected_rule_id").isNull()
        | ~F.col("execution_id").eqNullSafe(
            F.lit(expected_execution_id)
        )
        | ~F.col("quality_run_id").eqNullSafe(
            F.lit(QUALITY_RUN_ID)
        )
        | ~F.col("registry_checksum").eqNullSafe(
            F.lit(QUALITY_REGISTRY_CHECKSUM)
        )
        | ~F.col("route_registry_checksum").eqNullSafe(
            F.lit(UNIFIED_ROUTE_REGISTRY_CHECKSUM)
        )
        | ~F.col("execution_mode").eqNullSafe(
            F.lit(context["execution_mode"])
        )
        | ~F.col("enforcement_applied").eqNullSafe(
            F.lit(False)
        )
        | ~F.coalesce(
            F.col("outcome").isin(
                *sorted(QUALITY_GATE_VALID_OUTCOMES)
            ),
            F.lit(False)
        )
        | F.col("reason_code").isNull()
        | (F.length(F.trim("reason_code")) == 0)
    )

    for column in [
        "entity",
        "rule_source",
        "evaluator_family",
        "result_grain",
        "severity",
        "failure_action"
    ]:

        invalid = invalid | (
            ~F.col(column).eqNullSafe(
                F.col(f"_expected_{column}")
            )
        )

    invalid_count = joined.filter(
        invalid
    ).count()

    return {
        "valid": invalid_count == 0,
        "invalid_results": invalid_count
    }

def validate_gate_merge_classification(
    entity,
    result,
    expected_records
):

    metrics = result["metrics"]

    reconciliation = result["reconciliation"]

    actions = metrics["action_counts"]

    checks = {

        "entity_matches":
            result["entity"] == entity,

        "known_actions_only":
            set(actions) == GATE_EXPECTED_MERGE_ACTIONS,

        "action_counts_nonnegative":
            all(
                type(value) is int and value >= 0
                for value in actions.values()
            ),

        "source_population_matches":
            metrics["classified_records"]
            == expected_records,

        "action_population_reconciled":
            sum(actions.values())
            == expected_records,

        "action_metrics_reconciled":
            all(
                actions[action] == metrics[metric]
                for action, metric in
                GATE_ACTION_METRIC_MAPPING.items()
            ),

        "write_population_reconciled":
            metrics["write_eligible_records"]
            == actions["INSERT"] + actions["UPDATE"],

        "skip_population_reconciled":
            metrics["skipped_records"]
            == actions["SKIP_STALE"]
            + actions["SKIP_UNCHANGED"],

        "zero_unknown_actions":
            metrics["unknown_records"] == 0,

        "zero_version_conflicts":
            metrics["conflict_records"] == 0,

        "original_reconciliation_passed":
            reconciliation["is_reconciled"] is True,

        "original_source_population_matches":
            reconciliation["source_records"]
            == expected_records,

        "zero_missing_records":
            reconciliation["missing_records"] == 0,

        "zero_unexpected_records":
            reconciliation["unexpected_records"] == 0,

        "all_original_checks_passed":
            all(reconciliation["checks"].values())
            and reconciliation["passed_checks"]
            == reconciliation["total_checks"]
            == len(reconciliation["checks"])
    }

    return {

        "entity": entity,

        "valid": all(checks.values()),

        "checks": checks,

        "metrics": deepcopy(metrics),

        "reconciliation": deepcopy(reconciliation)
    }

def validate_gate_rule_coverage(
    results_df,
    identities_df
):

    record_routes = (
        GATE_AUTHORITATIVE_ROUTES_DF
        .filter(F.col("result_grain") == "RECORD")
        .select("entity", "rule_id")
    )

    expected_record_results = identities_df.join(
        F.broadcast(record_routes),
        "entity",
        "inner"
    ).select(
        "entity",
        "record_identity",
        "rule_id"
    )

    observed_record_results = (
        results_df
        .filter(F.col("result_grain") == "RECORD")
        .select(
            "entity",
            "record_identity",
            "rule_id"
        )
    )

    missing_record_results = (
        expected_record_results
        .exceptAll(observed_record_results)
        .count()
    )

    unexpected_record_results = (
        observed_record_results
        .exceptAll(expected_record_results)
        .count()
    )

    expected_dataset_results = (
        GATE_AUTHORITATIVE_ROUTES_DF
        .filter(F.col("result_grain") == "DATASET")
        .select("entity", "rule_id")
    )

    observed_dataset_results = (
        results_df
        .filter(F.col("result_grain") == "DATASET")
        .select("entity", "rule_id")
    )

    missing_dataset_results = (
        expected_dataset_results
        .exceptAll(observed_dataset_results)
        .count()
    )

    unexpected_dataset_results = (
        observed_dataset_results
        .exceptAll(expected_dataset_results)
        .count()
    )

    report = {
        "missing_record_results":
            missing_record_results,

        "unexpected_record_results":
            unexpected_record_results,

        "missing_dataset_results":
            missing_dataset_results,

        "unexpected_dataset_results":
            unexpected_dataset_results
    }

    report["valid"] = all(
        value == 0
        for value in report.values()
    )

    return report

def validate_gate_rule_result(result):

    errors = []

    if not isinstance(result, dict):

        return {
            "valid": False,
            "errors": ["INVALID_RESULT_TYPE"]
        }

    missing_fields = (
        QUALITY_GATE_REQUIRED_RESULT_FIELDS
        - set(result)
    )

    if missing_fields:

        errors.append(
            "MISSING_FIELDS:"
            + ",".join(sorted(missing_fields))
        )

        return {
            "valid": False,
            "errors": errors
        }

    for field in [
        "entity",
        "record_identity",
        "rule_id",
        "reason_code"
    ]:

        if (
            not isinstance(result[field], str)
            or not result[field].strip()
        ):

            errors.append(
                f"INVALID_{field.upper()}"
            )

    if result["entity"] not in ENTITIES:

        errors.append("UNKNOWN_ENTITY")

    if result["outcome"] not in (
        QUALITY_GATE_VALID_OUTCOMES
    ):

        errors.append("INVALID_OUTCOME")

    if result["severity"] not in (
        QUALITY_GATE_VALID_SEVERITIES
    ):

        errors.append("INVALID_SEVERITY")

    if result["failure_action"] not in (
        QUALITY_GATE_FAILURE_ACTION_MAPPING
    ):

        errors.append("INVALID_FAILURE_ACTION")

    if result["failure_action"] not in (
        QUALITY_GATE_SEVERITY_ACTIONS.get(
            result["severity"],
            set()
        )
    ):

        errors.append(
            "SEVERITY_ACTION_MISMATCH"
        )

    if result["enforcement_applied"] is not False:

        errors.append(
            "UNAUTHORIZED_ENFORCEMENT"
        )

    return {
        "valid": len(errors) == 0,
        "errors": errors
    }

def validate_parent_key_columns(
    df,
    key_columns
):

    if not isinstance(df, DataFrame):

        raise ParentKeyIntegrityError(
            "Expected a Spark DataFrame"
        )

    if (

        not isinstance(key_columns, list)

        or not key_columns

        or not all(

            isinstance(column, str)

            and column.strip()

            for column in key_columns
        )
    ):

        raise ParentKeyIntegrityError(

            "Key columns must be a non-empty "
            "list of strings"
        )

    if len(key_columns) != len(set(key_columns)):

        raise ParentKeyIntegrityError(
            "Duplicate key column specification"
        )

    fields = []

    for column in key_columns:

        matching_fields = [

            field

            for field in df.schema.fields

            if field.name == column
        ]

        if len(matching_fields) != 1:

            raise ParentKeyIntegrityError(

                f"Key column missing or ambiguous: "
                f"{column}"
            )

        field = matching_fields[0]

        if not isinstance(

            field.dataType,

            SUPPORTED_RELATIONSHIP_KEY_TYPES
        ):

            raise ParentKeyIntegrityError(

                f"Unsupported key data type: "
                f"{column} - "
                f"{field.dataType.simpleString()}"
            )

        fields.append(field)

    return fields

def validate_payment_business_dataframe(df):

    if not isinstance(df, DataFrame):

        raise PaymentBusinessConsistencyError(
            "Expected a Spark DataFrame"
        )

    required_types = {
        "payment_status": T.StringType(),
        "order_amount": FINANCIAL_MONEY_TYPE,
        "paid_amount": FINANCIAL_MONEY_TYPE,
        "refund_amount": FINANCIAL_MONEY_TYPE,
        "net_payment_amount": FINANCIAL_MONEY_TYPE,
        "payment_date": T.TimestampType(),
        "refund_date": T.TimestampType()
    }

    errors = []

    for column_name, expected_type in (
        required_types.items()
    ):

        matches = [
            field
            for field in df.schema.fields
            if field.name.lower() == column_name.lower()
        ]

        if len(matches) != 1:

            errors.append(
                f"Missing or ambiguous column: {column_name}"
            )

            continue

        field = matches[0]

        if field.name != column_name:

            errors.append(
                f"Incorrect column name: {field.name}"
            )

        if field.dataType != expected_type:

            errors.append(
                f"{column_name}: expected "
                f"{expected_type.simpleString()}, "
                f"received {field.dataType.simpleString()}"
            )

    if errors:

        raise PaymentBusinessConsistencyError(
            "Invalid payment business schema",
            {"errors": errors}
        )

    return {
        "valid": True,
        "required_columns": list(required_types),
        "required_column_count": len(required_types)
    }

def validate_payment_lifecycle_overlay(
    overlay
):

    errors = []

    if not isinstance(overlay, dict):

        return {
            "valid": False,
            "errors": ["Overlay must be a dictionary"]
        }

    rule_id = overlay.get("rule_id")

    if rule_id not in PAYMENT_ALIGNED_REQUIREMENTS:

        return {
            "valid": False,
            "errors": ["Unknown payment lifecycle rule"]
        }

    expected = PAYMENT_ALIGNED_REQUIREMENTS[rule_id]

    original = PAYMENT_ORIGINAL_RULES[rule_id]

    expected_fields = {
        "rule_id": rule_id,
        "entity": "payments",
        "base_rule_version": original["rule_version"],
        "overlay_version": "1.1.0",
        "base_registry_checksum": QUALITY_REGISTRY_CHECKSUM,
        "business_model": PAYMENT_ALIGNED_BUSINESS_MODEL,
        "condition": {
            "column": "payment_status",
            "operator": "EQ",
            "value": expected["status"]
        },
        "assertions": expected["assertions"],
        "required_non_null": expected["required_non_null"],
        "logical_operator": "AND",
        "absolute_tolerance": "0.00",
        "null_policy": "EVALUATE",
        "severity": original["severity"],
        "failure_action": original["failure_action"],
        "enabled": False,
        "lifecycle_state": "DRAFT",
        "overlay_status": "SHADOW_ONLY",
        "requirement_source": (
            "ORIGINAL_BUSINESS_QUALITY_REQUIREMENTS"
        )
    }

    if set(overlay) != set(expected_fields):

        errors.append("Unexpected or missing overlay fields")

    for name, value in expected_fields.items():

        if overlay.get(name) != value:

            errors.append(
                f"Invalid overlay field: {name}"
            )

    if overlay.get("enabled") is not False:

        errors.append(
            "Overlay cannot enable enforcement"
        )

    return {
        "valid": not errors,
        "errors": errors
    }

def validate_planning_dataframe(df, role, label):

    # --------------------------------------------------------
    # 1. Validate supported role
    # --------------------------------------------------------

    if role not in QUARANTINE_PLANNING_KEYS:

        raise QuarantineWritePlanningError(
            f"Unsupported planning role: {role}"
        )

    expected_schema = PREPARATION_PHYSICAL_SCHEMAS[role]

    # --------------------------------------------------------
    # 2. Validate logical schema compatibility
    # --------------------------------------------------------

    expected_fields = {
        field.name: field.dataType
        for field in expected_schema.fields
    }

    actual_fields = {
        field.name: field.dataType
        for field in df.schema.fields
    }

    missing_fields = sorted(
        set(expected_fields) - set(actual_fields)
    )

    unexpected_fields = sorted(
        set(actual_fields) - set(expected_fields)
    )

    type_mismatches = [
        {
            "column": name,
            "expected": expected_fields[name].simpleString(),
            "actual": actual_fields[name].simpleString()
        }
        for name in sorted(
            set(expected_fields) & set(actual_fields)
        )
        if expected_fields[name] != actual_fields[name]
    ]

    duplicate_columns = (
        len(df.columns) != len(set(df.columns))
    )

    if (
        missing_fields
        or unexpected_fields
        or type_mismatches
        or duplicate_columns
    ):

        raise QuarantineWritePlanningError(
            f"{label}: physical schema mismatch | "
            f"Missing fields: {missing_fields} | "
            f"Unexpected fields: {unexpected_fields} | "
            f"Type mismatches: {type_mismatches} | "
            f"Duplicate columns: {duplicate_columns}"
        )

    # --------------------------------------------------------
    # 3. Validate primary key
    # --------------------------------------------------------

    key = QUARANTINE_PLANNING_KEYS[role]

    invalid_keys = (
        df.filter(
            F.col(key).isNull()
            | (
                F.length(
                    F.regexp_replace(
                        F.col(key),
                        r"[\s\p{Z}\u0085]+",
                        ""
                    )
                ) == 0
            )
        )
        .limit(1)
        .count()
    )

    if invalid_keys:

        raise QuarantineWritePlanningError(
            f"{label}: null or blank planning key"
        )

    # --------------------------------------------------------
    # 4. Detect duplicate primary keys
    # --------------------------------------------------------

    duplicate_keys = (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate_keys:

        raise QuarantineWritePlanningError(
            f"{label}: duplicate planning key"
        )

    # --------------------------------------------------------
    # 5. Validate required fields
    # --------------------------------------------------------

    required_fields = [
        field.name
        for field in expected_schema.fields
        if not field.nullable
    ]

    null_condition = F.lit(False)

    for field in required_fields:

        null_condition = (
            null_condition | F.col(field).isNull()
        )

    if df.filter(null_condition).limit(1).count():

        raise QuarantineWritePlanningError(
            f"{label}: required field contains null"
        )

    # --------------------------------------------------------
    # 6. Record-specific validation
    # --------------------------------------------------------

    if role == "records":

        invalid_identity = (
            df.filter(
                F.col("source_record_identity").isNull()
                | (
                    ~F.col(
                        "source_record_identity"
                    ).rlike("^[0-9a-f]{64}$")
                )
            )
            .limit(1)
            .count()
        )

        if invalid_identity:

            raise QuarantineWritePlanningError(
                f"{label}: invalid source identity"
            )

        duplicate_identities = (
            df.groupBy("source_record_identity")
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count()
        )

        if duplicate_identities:

            raise QuarantineWritePlanningError(
                f"{label}: duplicate source identity"
            )

        invalid_payloads = (
            df.filter(
                F.col("original_payload").isNull()
                | F.col("payload_checksum").isNull()
                | (
                    ~F.sha2(
                        F.col("original_payload"),
                        256
                    ).eqNullSafe(
                        F.col("payload_checksum")
                    )
                )
            )
            .limit(1)
            .count()
        )

        if invalid_payloads:

            raise QuarantineWritePlanningError(
                f"{label}: invalid payload checksum"
            )

    # --------------------------------------------------------
    # 7. Return validation result
    # --------------------------------------------------------

    return {
        "valid": True,
        "role": role,
        "label": label,
        "persistent_writes_requested": 0
    }

def validate_preparation_violation(
    violation,
    entity
):

    if not isinstance(violation, dict):

        raise QuarantinePreparationError(
            "Violation must be a dictionary"
        )

    rule_id = require_preparation_text(

        violation.get("rule_id"),

        "rule_id"
    )

    try:

        route = get_unified_route(rule_id)

        rule = get_quality_rule(rule_id)

    except (KeyError, UnifiedRoutingError) as exc:

        raise QuarantinePreparationError(
            f"Unknown or invalid registered quality rule: {rule_id}"
        ) from exc

    if route["entity"] != entity:

        raise QuarantinePreparationError(
            "Rule entity mismatch"
        )

    if route["rule_source"] != "REGISTERED_RULE":

        raise QuarantinePreparationError(
            "Diagnostic violations are not eligible"
        )

    if route["result_grain"] != "RECORD":

        raise QuarantinePreparationError(
            "Only record-grain failures are eligible"
        )

    if violation.get("outcome") != "FAIL":

        raise QuarantinePreparationError(
            "Only failed evaluations are eligible"
        )

    if route["severity"] not in {

        "ERROR",
        "CRITICAL"
    }:

        raise QuarantinePreparationError(
            "Violation severity is not quarantinable"
        )

    if route["configured_failure_action"] != (
        "QUARANTINE"
    ):

        raise QuarantinePreparationError(
            "Rule failure action is not QUARANTINE"
        )

    reason_code = require_preparation_text(

        violation.get("reason_code"),

        "reason_code"
    )

    evaluation_id = require_preparation_text(

        violation.get("evaluation_id"),

        "evaluation_id"
    )

    return {

        "rule_id": rule_id,

        "rule_version": rule["rule_version"],

        "rule_source": route["rule_source"],

        "evaluator_family":

            route["evaluator_family"],

        "severity": route["severity"],

        "failure_action":

            route["configured_failure_action"],

        "outcome": "FAIL",

        "reason_code": reason_code,

        "evaluation_id": evaluation_id,

        "affected_columns":

            list(rule["columns"])
    }

def validate_prepared_quarantine_batch(batch):

    records_df = batch["records_df"]

    violations_df = batch["violations_df"]

    record_count = records_df.count()

    violation_count = violations_df.count()

    duplicate_records = (

        records_df

        .groupBy("quarantine_id")

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    duplicate_source_identities = (

        records_df

        .groupBy("source_record_identity")

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    duplicate_violations = (

        violations_df

        .groupBy("violation_id")

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    orphan_violations = (

        violations_df

        .join(

            records_df.select("quarantine_id"),

            on="quarantine_id",

            how="left_anti"
        )

        .count()
    )

    entity_mismatches = (

        violations_df.alias("v")

        .join(

            records_df.alias("r"),

            F.col("v.quarantine_id")

            == F.col("r.quarantine_id")
        )

        .filter(

            F.col("v.entity")

            != F.col("r.entity")
        )

        .count()
    )

    invalid_payload_checksums = (

        records_df

        .filter(

            F.col("payload_checksum").isNull()

            | (

                F.sha2(
                    F.col("original_payload"),
                    256
                )

                != F.col("payload_checksum")
            )
        )

        .count()
    )

    child_counts = (

        violations_df

        .groupBy("quarantine_id")

        .agg(

            F.count("*").alias(
                "actual_violation_count"
            )
        )
    )

    violation_count_mismatches = (

        records_df

        .join(

            child_counts,

            on="quarantine_id",

            how="left"
        )

        .filter(

            F.col("violation_count")

            != F.coalesce(

                F.col("actual_violation_count"),

                F.lit(0)
            )
        )

        .count()
    )

    invalid_initial_states = (

        records_df

        .filter(

            (F.col("quarantine_status") != "QUARANTINED")

            | (F.col("attempt_count") != 0)

            | (F.col("state_version") != 0)

            | F.col("active_attempt_id").isNotNull()

            | F.col("closed_at").isNotNull()

            | F.col("closure_reason_code").isNotNull()

            | F.col("closure_actor").isNotNull()
        )

        .count()
    )

    invalid_violation_states = (

        violations_df

        .filter(

            (F.col("outcome") != "FAIL")

            | (F.col("failure_action") != "QUARANTINE")

            | (~F.col("severity").isin("ERROR", "CRITICAL"))

            | F.col("attempt_id").isNotNull()
        )

        .count()
    )

    metrics = {

        "record_count": record_count,

        "violation_count": violation_count,

        "duplicate_records": duplicate_records,

        "duplicate_source_identities":

            duplicate_source_identities,

        "duplicate_violations":

            duplicate_violations,

        "orphan_violations": orphan_violations,

        "entity_mismatches": entity_mismatches,

        "invalid_payload_checksums":

            invalid_payload_checksums,

        "violation_count_mismatches":

            violation_count_mismatches,

        "invalid_initial_states":

            invalid_initial_states,

        "invalid_violation_states":

            invalid_violation_states
    }

    checks = {

        "record_schema_matches":

            records_df.schema

            == PREPARATION_PHYSICAL_SCHEMAS[
                "records"
            ],

        "violation_schema_matches":

            violations_df.schema

            == PREPARATION_PHYSICAL_SCHEMAS[
                "violations"
            ],

        "record_count_matches":

            record_count == batch["record_count"],

        "violation_count_matches":

            violation_count == batch["violation_count"]
    }

    for name, value in metrics.items():

        if name not in {

            "record_count",

            "violation_count"
        }:

            checks[name] = value == 0

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "metrics": metrics,

        "persistent_writes_requested": 0
    }

def validate_quality_allowed_values(
    allowed_values,
    data_type,
    case_sensitive=True
):

    if type(case_sensitive) is not bool:

        raise QualityEvaluationError(
            "case_sensitive must be boolean"
        )

    if (
        not isinstance(
            allowed_values,
            (list, tuple)
        )
        or not allowed_values
    ):

        raise QualityEvaluationError(
            "Allowed values must be a non-empty list or tuple"
        )

    normalized_values = []

    integral_bounds = {
        T.ByteType: (-128, 127),
        T.ShortType: (-32768, 32767),
        T.IntegerType: (
            -(2 ** 31),
            2 ** 31 - 1
        ),
        T.LongType: (
            -(2 ** 63),
            2 ** 63 - 1
        )
    }

    for value in allowed_values:

        if value is None:

            raise QualityEvaluationError(
                "Null must be handled through null policy"
            )

        if isinstance(data_type, T.StringType):

            if not isinstance(value, str):

                raise QualityEvaluationError(
                    "String domain requires string values"
                )

            normalized = (
                value
                if case_sensitive
                else value.lower()
            )

        elif isinstance(
            data_type,
            T.BooleanType
        ):

            if type(value) is not bool:

                raise QualityEvaluationError(
                    "Boolean domain requires boolean values"
                )

            normalized = value

        elif isinstance(
            data_type,
            T.IntegralType
        ):

            if type(value) is not int:

                raise QualityEvaluationError(
                    "Integral domain requires integer values"
                )

            lower, upper = integral_bounds[
                type(data_type)
            ]

            if not lower <= value <= upper:

                raise QualityEvaluationError(
                    "Allowed value exceeds column type range"
                )

            normalized = value

        else:

            raise QualityEvaluationError(
                "Unsupported categorical data type"
            )

        normalized_values.append(normalized)

    if (
        len(normalized_values)
        != len(set(normalized_values))
    ):

        raise QualityEvaluationError(
            "Duplicate allowed values"
        )

    return normalized_values

def validate_quality_boolean_expression(
    df,
    expression
):

    if not isinstance(df, DataFrame):

        raise QualityEvaluationError(
            "Input must be a PySpark DataFrame"
        )

    if not isinstance(expression, Column):

        raise QualityEvaluationError(
            "Expected a PySpark Column expression"
        )

    try:

        result_type = df.select(
            expression.alias("_quality_expression")
        ).schema["_quality_expression"].dataType

    except Exception as exc:

        raise QualityEvaluationError(
            "Expression cannot be resolved against input schema"
        ) from exc

    if not isinstance(result_type, T.BooleanType):

        raise QualityEvaluationError(
            "Quality expression must return BooleanType"
        )

    return expression

def validate_quality_categorical_column(
    df,
    column_name
):

    field = validate_quality_dataframe_column(
        df,
        column_name
    )

    if not isinstance(
        field.dataType,
        (
            T.StringType,
            T.BooleanType,
            T.IntegralType
        )
    ):

        raise QualityEvaluationError(
            f"Unsupported categorical type: "
            f"{field.dataType.simpleString()}"
        )

    return field

def validate_quality_column_list(columns):

    return (

        isinstance(columns, list)

        and len(columns) > 0

        and all(

            isinstance(column, str)

            and bool(column.strip())

            for column in columns
        )

        and len(columns) == len(set(columns))
    )

def validate_quality_comparison_types(
    left_type,
    right_type,
    operator
):

    operator = normalize_quality_comparison_operator(
        operator
    )

    numeric_pair = (

        isinstance(left_type, T.NumericType)

        and isinstance(right_type, T.NumericType)
    )

    temporal_pair = (

        isinstance(
            left_type,
            (
                T.DateType,
                T.TimestampType,
                T.TimestampNTZType
            )
        )

        and left_type == right_type
    )

    string_pair = (

        isinstance(left_type, T.StringType)

        and isinstance(right_type, T.StringType)

        and left_type == right_type
    )

    boolean_pair = (

        isinstance(left_type, T.BooleanType)

        and isinstance(right_type, T.BooleanType)
    )

    if numeric_pair:

        left_float = isinstance(
            left_type,
            (T.FloatType, T.DoubleType)
        )

        right_float = isinstance(
            right_type,
            (T.FloatType, T.DoubleType)
        )

        if left_float != right_float:

            raise QualityEvaluationError(
                "Exact and floating-point numerical "
                "types cannot be mixed"
            )

        return True

    if temporal_pair or string_pair:

        return True

    if boolean_pair:

        if operator not in {"EQ", "NE"}:

            raise QualityEvaluationError(
                "Boolean columns support equality comparisons only"
            )

        return True

    raise QualityEvaluationError(
        "Incompatible comparison data types: "
        f"{left_type.simpleString()} and "
        f"{right_type.simpleString()}"
    )

def validate_quality_dataframe_column(
    df,
    column_name,
    require_string=False
):

    if not isinstance(df, DataFrame):

        raise QualityEvaluationError(
            "Input must be a PySpark DataFrame"
        )

    if (
        not isinstance(column_name, str)
        or not column_name.strip()
    ):

        raise QualityEvaluationError(
            "Invalid column name"
        )

    matching_fields = [
        field
        for field in df.schema.fields
        if field.name == column_name
    ]

    if not matching_fields:

        raise QualityEvaluationError(
            f"Column does not exist: {column_name}"
        )

    if len(matching_fields) != 1:

        raise QualityEvaluationError(
            f"Ambiguous column: {column_name}"
        )

    field = matching_fields[0]

    if require_string:

        if not isinstance(
            field.dataType,
            T.StringType
        ):

            raise QualityEvaluationError(
                f"String column required: {column_name}"
            )

    return field

def validate_quality_evaluation_context(context):

    errors = []

    if not isinstance(context, dict):

        return {
            "valid": False,
            "errors": ["Context must be a dictionary"]
        }

    missing = (
        QUALITY_CONTEXT_REQUIRED_FIELDS
        - set(context)
    )

    unexpected = (
        set(context)
        - QUALITY_CONTEXT_REQUIRED_FIELDS
    )

    if missing:
        errors.append(
            f"Missing context fields: {sorted(missing)}"
        )

    if unexpected:
        errors.append(
            f"Unexpected context fields: {sorted(unexpected)}"
        )

    if errors:

        return {
            "valid": False,
            "errors": errors
        }

    for field in [
        "evaluation_id",
        "quality_run_id"
    ]:

        if not is_valid_quality_uuid(context[field]):

            errors.append(
                f"Invalid UUID: {field}"
            )

    entity = context["entity"]

    if entity not in ENTITIES:

        errors.append("Unsupported entity")

    else:

        baseline = SILVER_BASELINE_REPORTS[entity]

        if (
            context["business_keys"]
            != QUALITY_EVALUATION_BUSINESS_KEYS[entity]
        ):
            errors.append("Business key mismatch")

        if (
            context["table_name"]
            != SILVER_TABLE_REGISTRY[entity]
        ):
            errors.append("Table name mismatch")

        if (
            context["table_id"]
            != str(baseline["table_id"])
        ):
            errors.append("Table identity mismatch")

        if (
            context["delta_version"]
            != baseline["delta_version"]
        ):
            errors.append("Delta snapshot mismatch")

    if (
        type(context["delta_version"]) is not int
        or context["delta_version"] < 0
    ):
        errors.append("Invalid Delta version")

    if (
        context["execution_mode"]
        not in QUALITY_EXECUTION_MODES
    ):
        errors.append("Unsupported execution mode")

    if context["execution_mode"] == "ENFORCE":

        errors.append(
            "Enforcement is not enabled at this stage"
        )

    try:

        normalized = normalize_quality_reference_time(
            context["reference_time_utc"]
        )

        if normalized != context["reference_time_utc"]:

            errors.append(
                "Reference timestamp is not canonical UTC"
            )

    except QualityContextError as exc:

        errors.append(str(exc))

    if (
        context["registry_version"]
        != QUALITY_REGISTRY_VERSION
    ):
        errors.append("Registry version mismatch")

    if (
        context["registry_checksum"]
        != QUALITY_REGISTRY_CHECKSUM
    ):
        errors.append("Registry checksum mismatch")

    if (
        context["evaluation_version"]
        != QUALITY_EVALUATION_VERSION
    ):
        errors.append("Evaluation version mismatch")

    return {
        "valid": not errors,
        "errors": errors
    }

def validate_quality_gate_context(context):

    errors = []

    if not isinstance(context, dict):

        return {
            "valid": False,
            "errors": ["INVALID_CONTEXT_TYPE"]
        }

    execution_id = context.get("gate_execution_id")

    registered = QUALITY_GATE_CONTEXT_REGISTRY.get(
        execution_id
    )

    if registered is None:

        errors.append("UNKNOWN_EXECUTION_CONTEXT")

    elif context != registered:

        errors.append("CONTEXT_CONTENT_CHANGED")

    if context.get("execution_mode") not in (
        QUALITY_GATE_SAFETY_POLICY[
            "authorized_execution_modes"
        ]
    ):

        errors.append("UNAUTHORIZED_EXECUTION_MODE")

    if context.get("persistent_writes_allowed") is not False:

        errors.append("PERSISTENT_WRITES_NOT_ALLOWED")

    if context.get(
        "production_enforcement_allowed"
    ) is not False:

        errors.append("PRODUCTION_NOT_ALLOWED")

    if context.get(
        "quality_registry_checksum"
    ) != QUALITY_REGISTRY_CHECKSUM:

        errors.append("REGISTRY_CHECKSUM_MISMATCH")

    if calculate_gate_checksum(
        QUALITY_GATE_SAFETY_POLICY
    ) != QUALITY_GATE_POLICY_CHECKSUM:

        errors.append("SAFETY_POLICY_CHANGED")

    if context.get(
        "policy_checksum"
    ) != QUALITY_GATE_POLICY_CHECKSUM:

        errors.append("POLICY_CHECKSUM_MISMATCH")

    if context.get(
        "unified_integration_checksum"
    ) != CONSOLIDATED_UNIFIED_INTEGRATION_CHECKSUM:

        errors.append("UNIFIED_INTEGRATION_CHANGED")

    if context.get(
        "persistence_integration_checksum"
    ) != CONSOLIDATED_PERSISTENCE_INTEGRATION_CHECKSUM:

        errors.append("PERSISTENCE_INTEGRATION_CHANGED")

    if not verify_consolidated_unified_integration(
        CONSOLIDATED_UNIFIED_INTEGRATION_CONTRACT
    )["valid"]:

        errors.append("UNIFIED_INTEGRATION_INVALID")

    if not verify_consolidated_persistence_integration()[
        "valid"
    ]:

        errors.append("PERSISTENCE_INTEGRATION_INVALID")

    return {
        "valid": len(errors) == 0,
        "errors": errors
    }

def validate_quality_numeric_column(
    df,
    column_name
):

    field = validate_quality_dataframe_column(
        df,
        column_name
    )

    if not isinstance(
        field.dataType,
        T.NumericType
    ):

        raise QualityEvaluationError(
            f"Numerical column required: {column_name}"
        )

    return field

def validate_quality_numeric_range_parameters(
    minimum=None,
    maximum=None,
    min_inclusive=True,
    max_inclusive=True
):

    if (
        minimum is None
        and maximum is None
    ):

        raise QualityEvaluationError(
            "At least one numerical boundary is required"
        )

    if (
        type(min_inclusive) is not bool
        or type(max_inclusive) is not bool
    ):

        raise QualityEvaluationError(
            "Inclusivity flags must be boolean"
        )

    minimum = normalize_quality_numeric_boundary(
        minimum
    )

    maximum = normalize_quality_numeric_boundary(
        maximum
    )

    if minimum is not None and maximum is not None:

        if minimum > maximum:

            raise QualityEvaluationError(
                "Minimum exceeds maximum"
            )

        if (
            minimum == maximum
            and not (
                min_inclusive and max_inclusive
            )
        ):

            raise QualityEvaluationError(
                "Numerical range is empty"
            )

    return {
        "minimum": minimum,
        "maximum": maximum,
        "min_inclusive": min_inclusive,
        "max_inclusive": max_inclusive
    }

def validate_quality_regex_pattern(pattern):

    if (
        not isinstance(pattern, str)
        or not pattern
    ):

        raise QualityEvaluationError(
            "Regex pattern must be a non-empty string"
        )

    # Spark uses Java regular expressions.
    # Syntax validation is performed by Spark during execution.
    # Python re.compile is intentionally not used here.

    return pattern

def validate_quality_rule_contract(rule):

    errors = []

    if not isinstance(rule, dict):

        return {
            "valid": False,
            "errors": ["Rule must be a dictionary"]
        }

    missing_fields = [

        field

        for field in QUALITY_RULE_REQUIRED_FIELDS

        if field not in rule
    ]

    if missing_fields:

        errors.append(
            f"Missing required fields: {missing_fields}"
        )

        return {
            "valid": False,
            "errors": errors
        }

    allowed_fields = set(

        QUALITY_RULE_REQUIRED_FIELDS

        + QUALITY_RULE_OPTIONAL_FIELDS
    )

    unexpected_fields = set(rule) - allowed_fields

    if unexpected_fields:

        errors.append(
            f"Unexpected fields: "
            f"{sorted(unexpected_fields)}"
        )

    # Rule identity

    if not validate_quality_rule_id(rule["rule_id"]):

        errors.append("Invalid rule_id")

    if not validate_quality_rule_version(
        rule["rule_version"]
    ):

        errors.append("Invalid rule_version")

    for field in [

        "rule_name",

        "description",

        "requirement_source"
    ]:

        if (

            not isinstance(rule[field], str)

            or not rule[field].strip()
        ):

            errors.append(
                f"Invalid text field: {field}"
            )

    # Entity and dimension

    entity = rule["entity"]

    if (

        not isinstance(entity, str)

        or entity not in ENTITIES
    ):

        errors.append("Unsupported entity")

    dimension = rule["dimension"]

    if (

        not isinstance(dimension, str)

        or dimension not in QUALITY_DIMENSIONS
    ):

        errors.append("Unsupported quality dimension")

    # Rule type and scope

    rule_type = rule["rule_type"]

    scope = rule["scope"]

    if (

        not isinstance(scope, str)

        or scope not in QUALITY_RULE_SCOPES
    ):

        errors.append("Unsupported rule scope")

    if (

        not isinstance(rule_type, str)

        or rule_type not in QUALITY_RULE_TYPE_DEFINITIONS
    ):

        errors.append("Unsupported rule type")

    else:

        definition = QUALITY_RULE_TYPE_DEFINITIONS[
            rule_type
        ]

        if dimension != definition["dimension"]:

            errors.append(
                "Rule type and dimension are incompatible"
            )

        if scope not in definition["scopes"]:

            errors.append(
                "Rule type and scope are incompatible"
            )

    # Severity and action

    severity = rule["severity"]

    action = rule["failure_action"]

    if (

        not isinstance(severity, str)

        or severity not in QUALITY_SEVERITY_LEVELS
    ):

        errors.append("Unsupported severity")

    else:

        if action not in (
            QUALITY_SEVERITY_ACTION_COMPATIBILITY[
                severity
            ]
        ):

            errors.append(
                "Severity and failure action "
                "are incompatible"
            )

    if (

        not isinstance(action, str)

        or action not in QUALITY_FAILURE_ACTIONS
    ):

        errors.append("Unsupported failure action")

    # Batch failures must be handled at batch level

    if scope == "BATCH" and action == "QUARANTINE":

        errors.append(
            "Batch-scoped rules cannot directly "
            "quarantine individual records"
        )

    # Column references

    columns = rule["columns"]

    if not validate_quality_column_list(columns):

        errors.append("Invalid columns list")

    elif (

        isinstance(entity, str)

        and entity in ENTITIES
    ):

        available_columns = set(

            SILVER_PROFILE_DFS[entity].columns
        )

        missing_columns = (

            set(columns) - available_columns
        )

        if missing_columns:

            errors.append(
                f"Unknown entity columns: "
                f"{sorted(missing_columns)}"
            )

    # Cross-entity references

    if scope == "CROSS_ENTITY":

        related_entity = rule.get(
            "related_entity"
        )

        related_columns = rule.get(
            "related_columns"
        )

        if (

            not isinstance(related_entity, str)

            or related_entity not in ENTITIES
        ):

            errors.append(
                "Invalid related_entity"
            )

        elif related_entity == entity:

            errors.append(
                "Cross-entity rule must reference "
                "a different entity"
            )

        elif not validate_quality_column_list(
            related_columns
        ):

            errors.append(
                "Invalid related_columns"
            )

        else:

            available_related_columns = set(

                SILVER_PROFILE_DFS[
                    related_entity
                ].columns
            )

            if not set(
                related_columns
            ).issubset(
                available_related_columns
            ):

                errors.append(
                    "Unknown related entity columns"
                )

        if (

            rule_type == "FOREIGN_KEY"

            and validate_quality_column_list(columns)

            and validate_quality_column_list(
                related_columns
            )

            and len(columns) != len(related_columns)
        ):

            errors.append(
                "Foreign key column counts must match"
            )

    elif (

        "related_entity" in rule

        or "related_columns" in rule
    ):

        errors.append(
            "Related entity fields require "
            "CROSS_ENTITY scope"
        )

    # Null handling

    null_policy = rule["null_policy"]

    if (

        not isinstance(null_policy, str)

        or null_policy not in QUALITY_NULL_POLICIES
    ):

        errors.append("Unsupported null policy")

    # Parameters

    if not isinstance(rule["parameters"], dict):

        errors.append(
            "Parameters must be a dictionary"
        )

    # Optional tags

    if "tags" in rule:

        tags = rule["tags"]

        if (

            not isinstance(tags, list)

            or not all(
                isinstance(tag, str)
                and bool(tag.strip())
                for tag in tags
            )
        ):

            errors.append("Invalid tags")

    # Lifecycle

    if type(rule["enabled"]) is not bool:

        errors.append(
            "Enabled must be a boolean"
        )

    lifecycle_state = rule["lifecycle_state"]

    if (

        not isinstance(lifecycle_state, str)

        or lifecycle_state
        not in QUALITY_RULE_LIFECYCLE_STATES
    ):

        errors.append(
            "Unsupported lifecycle state"
        )

    elif (

        rule["enabled"] is True

        and lifecycle_state != "ACTIVE"
    ):

        errors.append(
            "Only ACTIVE rules may be enabled"
        )

    elif (

        lifecycle_state == "ACTIVE"

        and rule["enabled"] is not True
    ):

        errors.append(
            "ACTIVE rules must be enabled"
        )

    # JSON compatibility

    try:

        json.dumps(rule, allow_nan=False)

    except (TypeError, ValueError):

        errors.append(
            "Rule metadata is not JSON serializable"
        )

    return {

        "rule_id": rule["rule_id"],

        "valid": len(errors) == 0,

        "errors": errors
    }

def validate_quality_rule_id(rule_id):

    return (

        isinstance(rule_id, str)

        and len(rule_id) <= 128

        and re.fullmatch(
            r"[A-Z][A-Z0-9_]*",
            rule_id
        ) is not None
    )

def validate_quality_rule_version(version):

    return (

        isinstance(version, str)

        and re.fullmatch(
            r"(0|[1-9][0-9]*)\."
            r"(0|[1-9][0-9]*)\."
            r"(0|[1-9][0-9]*)",
            version
        ) is not None
    )

def validate_quality_temporal_column(
    df,
    column_name
):

    field = validate_quality_dataframe_column(
        df,
        column_name
    )

    if not isinstance(
        field.dataType,
        (
            T.DateType,
            T.TimestampType,
            T.TimestampNTZType
        )
    ):

        raise QualityEvaluationError(
            f"Temporal column required: {column_name}"
        )

    return field

def validate_quarantine_correction_request(
    record,
    request,
    context
):

    require_reprocessing_context(context)

    if not isinstance(record, dict):

        raise QuarantineReprocessingError(
            "Quarantine record must be a dictionary"
        )

    if not isinstance(request, dict):

        raise QuarantineReprocessingError(
            "Correction request must be a dictionary"
        )

    missing = (

        QUARANTINE_CORRECTION_REQUIRED_FIELDS

        - set(request)
    )

    unexpected = (

        set(request)

        - QUARANTINE_CORRECTION_REQUIRED_FIELDS
    )

    if missing or unexpected:

        raise QuarantineReprocessingError(

            f"Invalid request fields | "

            f"Missing: {sorted(missing)} | "

            f"Unexpected: {sorted(unexpected)}"
        )

    for field in [

        "correction_request_id",

        "quarantine_id",

        "entity",

        "correction_actor",

        "correction_reason_code"
    ]:

        validate_correction_text(
            request[field],
            field
        )

    if record["entity"] not in ENTITIES:

        raise QuarantineReprocessingError(
            "Unsupported quarantine entity"
        )

    if request["quarantine_id"] != record["quarantine_id"]:

        raise QuarantineCorrectionConflictError(
            "Correction targets another quarantine record"
        )

    if request["entity"] != record["entity"]:

        raise QuarantineCorrectionConflictError(
            "Correction entity mismatch"
        )

    if request["correction_reason_code"] not in (
        QUARANTINE_CORRECTION_REASON_CODES
    ):

        raise QuarantineReprocessingError(
            "Unsupported correction reason"
        )

    expected_version = request[
        "expected_state_version"
    ]

    if (
        type(expected_version) is not int
        or expected_version < 0
    ):

        raise QuarantineReprocessingError(
            "Invalid expected state version"
        )

    if expected_version != record["state_version"]:

        raise QuarantineCorrectionConflictError(
            "Stale quarantine state version"
        )

    # Initial preparation supports quarantined records only.
    # Additional lifecycle states are handled in Cell 61.

    if record["quarantine_status"] != "QUARANTINED":

        raise QuarantineCorrectionConflictError(
            "Record is not in QUARANTINED state"
        )

    if record["active_attempt_id"] is not None:

        raise QuarantineCorrectionConflictError(
            "An active attempt already exists"
        )

    if (
        type(record["attempt_count"]) is not int
        or record["attempt_count"] < 0
    ):

        raise QuarantineReprocessingError(
            "Invalid existing attempt count"
        )

    if reprocessing_sha256(
        record["original_payload"]
    ) != record["payload_checksum"]:

        raise QuarantineReprocessingError(
            "Original payload checksum mismatch"
        )

    try:

        original_payload = json.loads(
            record["original_payload"]
        )

    except (TypeError, ValueError) as exc:

        raise QuarantineReprocessingError(
            "Invalid original payload JSON"
        ) from exc

    if not isinstance(original_payload, dict):

        raise QuarantineReprocessingError(
            "Original payload is not a JSON object"
        )

    corrected_payload = request[
        "corrected_payload"
    ]

    canonical = canonical_correction_payload(
        corrected_payload
    )

    changed_columns = correction_changed_columns(

        original_payload,

        corrected_payload
    )

    if not changed_columns:

        raise QuarantineReprocessingError(
            "Correction does not change the original payload"
        )

    protected_columns = set(

        QUARANTINE_CORRECTION_PROTECTED_COLUMNS[
            record["entity"]
        ]
    )

    protected_changes = sorted(

        set(changed_columns)

        & protected_columns
    )

    if protected_changes:

        raise QuarantineReprocessingError(
            f"Protected columns modified: {protected_changes}"
        )

    return {

        "valid": True,

        "quarantine_id":
            record["quarantine_id"],

        "entity":
            record["entity"],

        "correction_request_id":
            request["correction_request_id"],

        "changed_columns":
            changed_columns,

        "corrected_payload":
            canonical["payload_json"],

        "corrected_payload_checksum":
            canonical["payload_checksum"],

        "expected_state_version":
            expected_version,

        "next_attempt_number":
            record["attempt_count"] + 1,

        "original_payload_preserved": True,

        "quality_validation_performed": False,

        "persistent_writes_requested": 0
    }

def validate_quarantine_created_table(report):

    role = report["role"]

    expected = (

        QUARANTINE_PHYSICAL_SCHEMA_REGISTRY[role]
    )

    checks = {

        "approved_table_name":

            report["table_name"]
            == CREATION_EXPECTED_NAMES[role],

        "table_id_available":

            isinstance(
                report["table_id"],
                str
            )

            and bool(
                report["table_id"].strip()
            ),

        "delta_format":

            report["format"] == "delta",

        "managed_table":

            report["table_type"] == "MANAGED",

        "schema_matches":

            report["schema_comparison"]["valid"],

        "field_count_matches":

            report["field_count"]
            == expected["field_count"],

        "required_fields_match":

            report["required_field_count"]
            == expected["non_nullable_field_count"],

        "nullable_fields_match":

            report["nullable_field_count"]
            == expected["nullable_field_count"],

        "properties_match":

            report["properties_match"],

        "comment_matches":

            report["comment_matches"],

        "no_partitioning":

            report["partition_columns"] == [],

        "no_clustering":

            report["clustering_columns"] == [],

        "empty_table":

            report["record_count"] == 0,

        "valid_delta_version":

            report["delta_version"] >= 0,

        "stable_inspection_state":

            report["state_stable"]
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "failed_checks": [

            name

            for name, passed in checks.items()

            if not passed
        ]
    }

def validate_quarantine_persistence_context(context):

    errors = []

    if not isinstance(context, dict):

        return {

            "valid": False,

            "errors": ["INVALID_CONTEXT_TYPE"]
        }

    if set(context) != (
        QUARANTINE_PERSISTENCE_CONTEXT_FIELDS
    ):

        errors.append("INVALID_CONTEXT_FIELDS")

    if context.get("execution_mode") != "DRY_RUN":

        errors.append("UNAUTHORIZED_EXECUTION_MODE")

    if context.get("quality_run_id") != QUALITY_RUN_ID:

        errors.append("QUALITY_RUN_MISMATCH")

    if context.get("namespace") != QUARANTINE_NAMESPACE:

        errors.append("NAMESPACE_MISMATCH")

    if context.get("persistent_writes_allowed") is not False:

        errors.append("UNAUTHORIZED_WRITE_PERMISSION")

    if context.get(
        "production_enforcement_allowed"
    ) is not False:

        errors.append("UNAUTHORIZED_ENFORCEMENT")

    execution_id = context.get("execution_id")

    approved = None

    if isinstance(execution_id, str):

        approved = (
            QUARANTINE_APPROVED_PERSISTENCE_CONTEXTS.get(
                execution_id
            )
        )

    if approved is None:

        errors.append("UNREGISTERED_EXECUTION_CONTEXT")

    elif context != approved:

        errors.append("CONTEXT_INTEGRITY_MISMATCH")

    if not verify_quarantine_persistence_registries()[
        "valid"
    ]:

        errors.append("REGISTRY_INTEGRITY_FAILURE")

    return {

        "valid": not errors,

        "errors": errors
    }

def validate_quarantine_sql_identifier(value):

    if (

        not isinstance(value, str)

        or re.fullmatch(

            r"[A-Za-z_][A-Za-z0-9_]*",

            value

        ) is None
    ):

        raise QuarantinePhysicalSchemaError(
            "Invalid SQL identifier"
        )

    return value

def validate_quarantine_write_order(roles):

    if not isinstance(roles, (list, tuple)):

        return False

    if not roles:

        return False

    if any(
        not isinstance(role, str)
        for role in roles
    ):

        return False

    if len(roles) != len(set(roles)):

        return False

    if not set(roles).issubset(
        QUARANTINE_WRITE_DEPENDENCIES
    ):

        return False

    positions = {

        role: index

        for index, role in enumerate(roles)
    }

    for role in roles:

        for dependency in (
            QUARANTINE_WRITE_DEPENDENCIES[role]
        ):

            if dependency in positions:

                if positions[dependency] >= positions[role]:

                    return False

    return True

def validate_record_dispatch_input(
    df,
    rule,
    context
):

    if not isinstance(df, DataFrame):

        raise QualityDispatchError(
            "Input must be a PySpark DataFrame"
        )

    if not isinstance(rule, dict):

        raise QualityDispatchError(
            "Rule must be a dictionary"
        )

    validation = validate_quality_rule_contract(
        rule
    )

    if not validation["valid"]:

        raise QualityDispatchError(
            "Invalid rule contract: "
            + "; ".join(validation["errors"])
        )

    if rule["scope"] != "RECORD":

        raise QualityDispatchError(
            "Record dispatcher requires RECORD scope"
        )

    if rule["rule_type"] not in (
        RECORD_DISPATCHER_RULE_TYPES
    ):

        raise QualityDispatchError(
            f"Unsupported record rule: {rule['rule_type']}"
        )

    if not isinstance(context, dict):

        raise QualityDispatchError(
            "Evaluation context must be a dictionary"
        )

    if context.get("entity") != rule["entity"]:

        raise QualityDispatchError(
            "Rule and context entity mismatch"
        )

    if context.get("execution_mode") != "SHADOW":

        raise QualityDispatchError(
            "Only SHADOW execution is supported"
        )

    if context.get("registry_checksum") != (
        QUALITY_REGISTRY_CHECKSUM
    ):

        raise QualityDispatchError(
            "Registry checksum mismatch"
        )

    if context.get("registry_version") != (
        QUALITY_REGISTRY_VERSION
    ):

        raise QualityDispatchError(
            "Registry version mismatch"
        )

    if context.get("quality_run_id") != QUALITY_RUN_ID:

        raise QualityDispatchError(
            "Quality run identity mismatch"
        )

    if rule["enabled"]:

        raise QualityDispatchError(
            "Enabled rule execution is not supported "
            "during dispatcher development"
        )

    if rule["lifecycle_state"] != "DRAFT":

        raise QualityDispatchError(
            "Only draft rules are supported in this stage"
        )

    normalize_temporal_reference_time(
        context.get("reference_time_utc")
    )

    for column in rule["columns"]:

        validate_quality_dataframe_column(
            df,
            column
        )

    return True

def validate_regression_dispatch_integrity(
    rule,
    context,
    allow_test_rule=False
):

    if type(allow_test_rule) is not bool:

        raise QualityDispatchError(
            "allow_test_rule must be boolean"
        )

    try:

        validation = (
            validate_quality_evaluation_context(
                context
            )
        )

    except Exception as exc:

        raise QualityDispatchError(
            f"Malformed evaluation context: {exc}"
        ) from exc

    if not validation["valid"]:

        raise QualityDispatchError(
            "Invalid evaluation context: "
            + "; ".join(validation["errors"])
        )

    if context["quality_run_id"] != QUALITY_RUN_ID:

        raise QualityDispatchError(
            "Quality run identity mismatch"
        )

    if context["execution_mode"] != "SHADOW":

        raise QualityDispatchError(
            "Only SHADOW mode is permitted"
        )

    if context != QUALITY_EVALUATION_CONTEXTS[
        context["entity"]
    ]:

        raise QualityDispatchError(
            "Evaluation context differs from "
            "the approved run context"
        )

    if not isinstance(rule, dict):

        raise QualityDispatchError(
            "Rule must be a dictionary"
        )

    rule_id = rule.get("rule_id")

    if not isinstance(rule_id, str):

        raise QualityDispatchError(
            "Invalid rule identity"
        )

    if rule_id in QUALITY_RULE_INDEX:

        if rule != get_quality_rule(rule_id):

            raise QualityDispatchError(
                "Registered rule content mismatch"
            )

    elif not allow_test_rule:

        raise QualityDispatchError(
            "Unregistered rule execution prohibited"
        )

    elif not rule_id.startswith("TEST_"):

        raise QualityDispatchError(
            "Synthetic rule requires TEST_ prefix"
        )

    if rule.get("entity") != context["entity"]:

        raise QualityDispatchError(
            "Rule and context entity mismatch"
        )

    return True

def validate_relationship_columns(
    entity,
    columns
):

    if entity not in SILVER_PROFILE_DFS:

        raise RelationshipContractError(

            f"Unknown relationship entity: {entity}"
        )

    if (

        not isinstance(columns, list)

        or not columns

        or not all(

            isinstance(column, str)
            and column.strip()

            for column in columns
        )
    ):

        raise RelationshipContractError(

            "Relationship columns must be "
            "a non-empty list of strings"
        )

    if len(columns) != len(set(columns)):

        raise RelationshipContractError(

            "Duplicate relationship columns"
        )

    schema = SILVER_PROFILE_DFS[
        entity
    ].schema

    fields = {

        field.name: field

        for field in schema.fields
    }

    missing_columns = [

        column

        for column in columns

        if column not in fields
    ]

    if missing_columns:

        raise RelationshipContractError(

            f"Missing columns in {entity}: "
            f"{missing_columns}"
        )

    return [

        {

            "column_name": column,

            "data_type":
                fields[column].dataType.simpleString(),

            "nullable":
                fields[column].nullable
        }

        for column in columns
    ]

def validate_relationship_contract(contract):

    errors = []

    if not isinstance(contract, dict):

        return {

            "valid": False,

            "errors": [
                "Relationship contract must be a dictionary"
            ]
        }

    missing_fields = (

        RELATIONSHIP_REQUIRED_FIELDS

        - set(contract)
    )

    unexpected_fields = (

        set(contract)

        - RELATIONSHIP_REQUIRED_FIELDS
    )

    if missing_fields:

        errors.append(

            f"Missing fields: {sorted(missing_fields)}"
        )

    if unexpected_fields:

        errors.append(

            f"Unexpected fields: "
            f"{sorted(unexpected_fields)}"
        )

    if errors:

        return {

            "valid": False,

            "errors": errors
        }

    try:

        relationship_id = contract[
            "relationship_id"
        ]

        rule_id = contract["rule_id"]

        if relationship_id != rule_id:

            errors.append(
                "Relationship and rule identity mismatch"
            )

        if rule_id not in (
            REGISTERED_FOREIGN_KEY_INDEX
        ):

            errors.append(
                "Unregistered foreign key rule"
            )

        else:

            expected_contract = (
                create_relationship_contract(

                    get_quality_rule(rule_id)
                )
            )

            if contract != expected_contract:

                errors.append(
                    "Relationship differs from "
                    "registered rule contract"
                )

        child_entity = contract["child_entity"]

        parent_entity = contract["parent_entity"]

        if child_entity == parent_entity:

            errors.append(
                "Self-reference is not supported "
                "by the current relationship registry"
            )

        child_fields = (
            validate_relationship_columns(

                child_entity,

                contract["child_columns"]
            )
        )

        parent_fields = (
            validate_relationship_columns(

                parent_entity,

                contract["parent_columns"]
            )
        )

        if len(child_fields) != len(parent_fields):

            errors.append(
                "Child and parent key arity mismatch"
            )

        if contract["require_matching_data_types"]:

            for child, parent in zip(

                child_fields,

                parent_fields
            ):

                if child["data_type"] != (
                    parent["data_type"]
                ):

                    errors.append(

                        "Relationship key data type mismatch"
                    )

        if contract["parent_columns"] != (
            BUSINESS_KEY_REQUIREMENTS[parent_entity]
        ):

            errors.append(
                "Parent columns do not match "
                "the registered business key"
            )

        if contract["cardinality"] != "MANY_TO_ONE":

            errors.append(
                "Unsupported relationship cardinality"
            )

        if contract["join_type"] != "LEFT_ANTI":

            errors.append(
                "Unsupported orphan detection join"
            )

        if contract["reference_scope"] != (
            "EFFECTIVE_PARENT_STATE"
        ):

            errors.append(
                "Unexpected registered reference scope"
            )

        if contract["null_policy"] not in (
            QUALITY_NULL_POLICIES
        ):

            errors.append(
                "Unsupported relationship null policy"
            )

        if contract["severity"] != "CRITICAL":

            errors.append(
                "Unexpected foreign key severity"
            )

        if contract["failure_action"] != "QUARANTINE":

            errors.append(
                "Unexpected foreign key failure action"
            )

        if contract["orphan_policy"] != "QUARANTINE":

            errors.append(
                "Unexpected orphan policy"
            )

        if contract["require_matching_data_types"] is not True:

            errors.append(
                "Matching key data types are required"
            )

        if contract["require_unique_parent_keys"] is not True:

            errors.append(
                "Unique parent keys are required"
            )

        if contract["enabled"] is not False:

            errors.append(
                "Relationship must remain disabled"
            )

        if contract["lifecycle_state"] != "DRAFT":

            errors.append(
                "Relationship must remain in DRAFT"
            )

        if contract["contract_version"] != (
            RELATIONSHIP_CONTRACT_VERSION
        ):

            errors.append(
                "Relationship contract version mismatch"
            )

        json.dumps(

            contract,

            allow_nan=False
        )

    except Exception as exc:

        errors.append(

            f"Malformed relationship contract: {exc}"
        )

    return {

        "valid": not errors,

        "errors": errors
    }

def validate_relationship_execution_context(
    context
):

    errors = []

    if not isinstance(context, dict):

        return {

            "valid": False,

            "errors": [
                "Relationship context must be a dictionary"
            ]
        }

    missing_fields = (

        RELATIONSHIP_CONTEXT_REQUIRED_FIELDS

        - set(context)
    )

    unexpected_fields = (

        set(context)

        - RELATIONSHIP_CONTEXT_REQUIRED_FIELDS
    )

    if missing_fields:

        errors.append(

            f"Missing context fields: "
            f"{sorted(missing_fields)}"
        )

    if unexpected_fields:

        errors.append(

            f"Unexpected context fields: "
            f"{sorted(unexpected_fields)}"
        )

    if errors:

        return {

            "valid": False,

            "errors": errors
        }

    try:

        if not is_valid_quality_uuid(

            context["relationship_evaluation_id"]
        ):

            errors.append(
                "Invalid relationship evaluation UUID"
            )

        if context["quality_run_id"] != QUALITY_RUN_ID:

            errors.append(
                "Quality run identity mismatch"
            )

        relationship = get_relationship_contract(

            context["relationship_id"]
        )

        if context["child_entity"] != (
            relationship["child_entity"]
        ):

            errors.append(
                "Child entity mismatch"
            )

        if context["parent_entity"] != (
            relationship["parent_entity"]
        ):

            errors.append(
                "Parent entity mismatch"
            )

        if context["execution_mode"] != "SHADOW":

            errors.append(
                "Only SHADOW relationship execution "
                "is implemented in this substep"
            )

        if context["reference_scope"] != (
            "PINNED_PARENT_SNAPSHOT"
        ):

            errors.append(
                "Only pinned parent snapshots "
                "are supported in this substep"
            )

        if context["registry_checksum"] != (
            QUALITY_REGISTRY_CHECKSUM
        ):

            errors.append(
                "Quality registry checksum mismatch"
            )

        if context["relationship_registry_checksum"] != (
            RELATIONSHIP_REGISTRY_CHECKSUM
        ):

            errors.append(
                "Relationship registry checksum mismatch"
            )

        if context["contract_version"] != (
            RELATIONSHIP_CONTRACT_VERSION
        ):

            errors.append(
                "Relationship contract version mismatch"
            )

        child_context = context["child_context"]

        parent_context = context["parent_context"]

        for role, nested_context in [

            ("child", child_context),

            ("parent", parent_context)
        ]:

            validation = (
                validate_quality_evaluation_context(

                    nested_context
                )
            )

            if not validation["valid"]:

                errors.extend([

                    f"{role}: {error}"

                    for error in validation["errors"]
                ])

            else:

                approved_context = (
                    get_quality_evaluation_context(

                        relationship[
                            f"{role}_entity"
                        ]
                    )
                )

                if nested_context != approved_context:

                    errors.append(

                        f"{role} context differs "
                        "from approved snapshot context"
                    )

        normalized_reference = (
            normalize_quality_reference_time(

                context["reference_time_utc"]
            )
        )

        if normalized_reference != (
            context["reference_time_utc"]
        ):

            errors.append(
                "Noncanonical reference timestamp"
            )

        if not (

            context["reference_time_utc"]

            == child_context["reference_time_utc"]

            == parent_context["reference_time_utc"]
        ):

            errors.append(
                "Child and parent reference time mismatch"
            )

        json.dumps(

            context,

            allow_nan=False
        )

    except Exception as exc:

        errors.append(

            f"Malformed relationship context: {exc}"
        )

    return {

        "valid": not errors,

        "errors": errors
    }

def validate_relationship_key_compatibility(
    child_df,
    parent_df,
    child_columns,
    parent_columns
):

    child_fields = validate_parent_key_columns(

        child_df,

        child_columns
    )

    parent_fields = validate_parent_key_columns(

        parent_df,

        parent_columns
    )

    if len(child_fields) != len(parent_fields):

        raise ParentKeyIntegrityError(

            "Child and parent key arity mismatch"
        )

    column_results = []

    for child_field, parent_field in zip(

        child_fields,

        parent_fields
    ):

        # Exact Spark data type equality.
        # No implicit casting is permitted.

        compatible = (

            child_field.dataType

            == parent_field.dataType
        )

        column_results.append({

            "child_column":
                child_field.name,

            "parent_column":
                parent_field.name,

            "child_data_type":
                child_field.dataType.simpleString(),

            "parent_data_type":
                parent_field.dataType.simpleString(),

            "child_nullable":
                child_field.nullable,

            "parent_nullable":
                parent_field.nullable,

            "compatible":
                compatible
        })

    compatibility_valid = all(

        item["compatible"]

        for item in column_results
    )

    return {

        "child_columns":
            deepcopy(child_columns),

        "parent_columns":
            deepcopy(parent_columns),

        "key_arity":
            len(child_columns),

        "column_results":
            column_results,

        "compatible":
            compatibility_valid,

        "implicit_casting_allowed":
            False,

        "status": (

            "PASS"

            if compatibility_valid

            else "FAIL"
        )
    }

def validate_string_length_parameters(
    min_length=None,
    max_length=None
):

    if (
        min_length is None
        and max_length is None
    ):

        raise QualityEvaluationError(
            "At least one length boundary is required"
        )

    for name, value in {
        "min_length": min_length,
        "max_length": max_length
    }.items():

        if value is not None:

            if type(value) is not int or value < 0:

                raise QualityEvaluationError(
                    f"Invalid length boundary: {name}"
                )

    if (
        min_length is not None
        and max_length is not None
        and min_length > max_length
    ):

        raise QualityEvaluationError(
            "Minimum length exceeds maximum length"
        )

    return {
        "min_length": min_length,
        "max_length": max_length
    }

def validate_timestamp_order_parameters(
    df,
    earlier_column,
    later_column,
    allow_equal=True
):

    if type(allow_equal) is not bool:

        raise QualityEvaluationError(
            "allow_equal must be boolean"
        )

    if earlier_column == later_column:

        raise QualityEvaluationError(
            "Timestamp ordering requires distinct columns"
        )

    earlier_field = validate_quality_temporal_column(
        df,
        earlier_column
    )

    later_field = validate_quality_temporal_column(
        df,
        later_column
    )

    if (
        earlier_field.dataType
        != later_field.dataType
    ):

        raise QualityEvaluationError(
            "Temporal column types must match"
        )

    return {
        "earlier_column": earlier_column,
        "later_column": later_column,
        "allow_equal": allow_equal,
        "data_type": earlier_field.dataType.simpleString()
    }

def validate_unified_execution_context(context):

    errors = []

    if not isinstance(context, dict):

        return {

            "valid": False,

            "errors": ["Context must be a dictionary"]
        }

    if set(context) != UNIFIED_CONTEXT_REQUIRED_FIELDS:

        return {

            "valid": False,

            "errors": ["Incorrect context fields"]
        }

    if not is_valid_quality_uuid(
        context["execution_id"]
    ):

        errors.append("Invalid execution ID")

    mode = context["execution_mode"]

    if mode not in UNIFIED_EXECUTION_MODES:

        errors.append("Unsupported execution mode")

    expected_fields = {

        "quality_run_id":
            QUALITY_RUN_ID,

        "engine_version":
            UNIFIED_ENGINE_VERSION,

        "contract_version":
            UNIFIED_CONTRACT_VERSION,

        "routing_version":
            UNIFIED_ROUTING_VERSION,

        "registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,

        "route_registry_checksum":
            UNIFIED_ROUTE_REGISTRY_CHECKSUM,

        "engine_contract_checksum":
            UNIFIED_ENGINE_CONTRACT_CHECKSUM,

        "financial_integration_checksum":
            CONSOLIDATED_FINANCIAL_INTEGRATION_CHECKSUM,

        "reference_time_utc":
            normalize_quality_reference_time(
                QUALITY_EVALUATION_REFERENCE_TIME
            )
    }

    for field, expected in expected_fields.items():

        if context[field] != expected:

            errors.append(
                f"Context mismatch: {field}"
            )

    if mode == "SHADOW":

        if (

            context["reference_scope"]

            != "PINNED_SILVER_SNAPSHOT"
        ):

            errors.append(
                "Invalid shadow reference scope"
            )

        if (

            context["snapshot_provenance"]

            != build_unified_snapshot_provenance()
        ):

            errors.append(
                "Invalid shadow snapshot provenance"
            )

    elif mode == "TEST":

        if (

            context["reference_scope"]

            != "CALLER_SUPPLIED_TEST_FIXTURES"
        ):

            errors.append(
                "Invalid test reference scope"
            )

        if context["snapshot_provenance"] is not None:

            errors.append(
                "Test context cannot claim Silver provenance"
            )

    for field in [

        "enforcement_allowed",

        "persistent_writes_allowed",

        "quarantine_writes_allowed"
    ]:

        if context[field] is not False:

            errors.append(
                f"Prohibited context permission: {field}"
            )

    return {

        "valid": not errors,

        "errors": errors
    }

def validate_unified_route_contract(route):

    errors = []

    if not isinstance(route, dict):

        return {

            "valid": False,

            "errors": ["Route must be a dictionary"]
        }

    if set(route) != UNIFIED_ROUTING_REQUIRED_FIELDS:

        return {

            "valid": False,

            "errors": ["Incorrect route fields"]
        }

    rule_id = route["rule_id"]

    source = route["rule_source"]

    if source == "REGISTERED_RULE":

        try:

            expected = build_unified_registered_route(
                rule_id
            )

        except UnifiedRoutingError as exc:

            errors.append(str(exc))

            expected = None

    elif source == "SHADOW_DIAGNOSTIC":

        try:

            expected = build_unified_diagnostic_route(
                rule_id
            )

        except UnifiedRoutingError as exc:

            errors.append(str(exc))

            expected = None

    else:

        expected = None

        errors.append("Unsupported rule source")

    if expected is not None:

        for field in UNIFIED_ROUTING_REQUIRED_FIELDS:

            if route[field] != expected[field]:

                errors.append(
                    f"Route field mismatch: {field}"
                )

    if route["enforcement_allowed"] is not False:

        errors.append(
            "Production enforcement is prohibited"
        )

    if route["canonical_owner"] is not True:

        errors.append(
            "Canonical ownership is required"
        )

    return {

        "valid": not errors,

        "errors": errors
    }

def validate_unified_task_states(states, graph):

    if not isinstance(states, dict):

        raise UnifiedPlannerError(
            "Invalid task state registry"
        )

    if set(states) != set(graph):

        raise UnifiedPlannerError(
            "Task state inventory mismatch"
        )

    for task_id, state in states.items():

        if not isinstance(state, dict):

            raise UnifiedPlannerError(
                f"Invalid task state: {task_id}"
            )

        if state.get("status") not in (
            UNIFIED_PLANNER_TASK_STATES
        ):

            raise UnifiedPlannerError(
                f"Unknown task status: {task_id}"
            )

        if not isinstance(
            state.get("blocked_by"),
            list
        ):

            raise UnifiedPlannerError(
                f"Invalid blocker list: {task_id}"
            )

        if not isinstance(
            state.get("reason_code"),
            str
        ):

            raise UnifiedPlannerError(
                f"Invalid reason code: {task_id}"
            )

        if not set(state["blocked_by"]).issubset(
            set(graph[task_id])
        ):

            raise UnifiedPlannerError(
                f"Unknown blocker: {task_id}"
            )

        if state["status"] in {

            "READY", "RUNNING", "SUCCEEDED", "FAILED"
        }:

            if any(

                states[dependency]["status"]
                != "SUCCEEDED"

                for dependency in graph[task_id]
            ):

                raise UnifiedPlannerError(

                    f"Unsatisfied task prerequisite: {task_id}"
                )

        if state["status"] == "BLOCKED":

            expected_blockers = sorted(

                dependency

                for dependency in graph[task_id]

                if states[dependency]["status"]
                    in {"FAILED", "BLOCKED"}
            )

            if (

                not expected_blockers

                or sorted(state["blocked_by"])
                    != expected_blockers
            ):

                raise UnifiedPlannerError(
                    f"Invalid blocked state: {task_id}"
                )

    return True

def validate_uniqueness_dataframe(
    df,
    key_columns,
    null_policy
):

    if not isinstance(df, DataFrame):

        raise DatasetUniquenessError(
            "Expected a Spark DataFrame"
        )

    if not isinstance(key_columns, list):

        raise DatasetUniquenessError(
            "Key columns must be a list"
        )

    if not key_columns:

        raise DatasetUniquenessError(
            "At least one key column is required"
        )

    if any(

        not isinstance(column, str)

        or not column.strip()

        for column in key_columns
    ):

        raise DatasetUniquenessError(
            "Invalid key column name"
        )

    if len(key_columns) != len(set(key_columns)):

        raise DatasetUniquenessError(
            "Duplicate key column definitions"
        )

    if len(df.columns) != len(set(df.columns)):

        raise DatasetUniquenessError(
            "Ambiguous DataFrame columns"
        )

    if len(df.columns) != len({

        column.casefold()

        for column in df.columns
    }):

        raise DatasetUniquenessError(
            "Case-insensitive column collision"
        )

    missing = set(key_columns) - set(df.columns)

    if missing:

        raise DatasetUniquenessError(

            f"Missing key columns: {sorted(missing)}"
        )

    collisions = {

        column

        for column in df.columns

        if column.casefold() in {

            name.casefold()

            for name in UNIQUENESS_OUTPUT_COLUMNS
        }
    }

    if collisions:

        raise DatasetUniquenessError(

            f"Reserved output columns: {sorted(collisions)}"
        )

    if null_policy not in {

        "FAIL", "PASS", "SKIP", "EVALUATE"
    }:

        raise DatasetUniquenessError(
            "Unsupported null policy"
        )

    for column in key_columns:

        data_type = df.schema[column].dataType

        if not isinstance(

            data_type,

            (
                T.StringType,
                T.ByteType,
                T.ShortType,
                T.IntegerType,
                T.LongType,
                T.DecimalType,
                T.BooleanType,
                T.DateType,
                T.TimestampType
            )
        ):

            raise DatasetUniquenessError(

                f"Unsupported key type: "

                f"{column}={data_type.simpleString()}"
            )

    return True

def verify_consolidated_persistence_integration(
    contract=None,
    expected_checksum=None
):

    if contract is None:

        contract = (
            CONSOLIDATED_PERSISTENCE_INTEGRATION_CONTRACT
        )

    if expected_checksum is None:

        expected_checksum = (
            CONSOLIDATED_PERSISTENCE_INTEGRATION_CHECKSUM
        )

    actual_checksum = persistence_checksum(contract)

    checks = {
        "checksum_valid": (
            actual_checksum == expected_checksum
        ),

        "previous_substeps_ready": all(
            contract.get(
                "previous_substeps_ready", {}
            ).values()
        ) and len(
            contract.get(
                "previous_substeps_ready", {}
            )
        ) == 8,

        "physical_persistence_verified": (
            contract.get(
                "physical_isolated_persistence_verified"
            ) is True
        ),

        "physical_recovery_verified": (
            contract.get(
                "physical_isolated_recovery_verified"
            ) is True
        ),

        "cleanup_verified": (
            contract.get(
                "isolated_cleanup_verified"
            ) is True
        ),

        "shadow_integration_ready": (
            contract.get(
                "shadow_quality_gate_integration_ready"
            ) is True
        ),

        "permanent_writes_disabled": (
            contract.get(
                "permanent_quarantine_writes_allowed"
            ) is False
        ),

        "production_disabled": (
            contract.get(
                "production_enforcement_allowed"
            ) is False
        ),

        "actual_crash_recovery_not_claimed": (
            contract.get(
                "actual_crash_recovery_verified"
            ) is False
        ),

        "simultaneous_concurrency_not_claimed": (
            contract.get(
                "simultaneous_concurrency_verified"
            ) is False
        )
    }

    return {
        "valid": all(checks.values()),
        "checks": checks,
        "expected_checksum": expected_checksum,
        "actual_checksum": actual_checksum
    }

def verify_consolidated_quality_gate_integration(

    contract=None,

    expected_checksum=None
):

    candidate = (

        CONSOLIDATED_QUALITY_GATE_INTEGRATION_CONTRACT

        if contract is None

        else contract
    )

    expected = (

        CONSOLIDATED_QUALITY_GATE_INTEGRATION_CHECKSUM

        if expected_checksum is None

        else expected_checksum
    )

    try:

        actual = calculate_gate_checksum(
            candidate
        )

        checks = {

            "checksum_matches":

                actual == expected,

            "approved_contract_matches":

                candidate

                == CONSOLIDATED_QUALITY_GATE_INTEGRATION_CONTRACT,

            "quality_registry_matches":

                candidate["quality_registry_checksum"]

                == QUALITY_REGISTRY_CHECKSUM,

            "unified_contract_matches":

                candidate["unified_integration_checksum"]

                == CONSOLIDATED_UNIFIED_INTEGRATION_CHECKSUM,

            "persistence_contract_matches":

                candidate["persistence_integration_checksum"]

                == CONSOLIDATED_PERSISTENCE_INTEGRATION_CHECKSUM,

            "stage_checksums_match":

                candidate["stage_checksums"]

                == GATE_CONSOLIDATED_STAGE_CHECKSUMS,

            "actual_population_preserved":

                candidate["silver_records_preserved"]

                == 25484,

            "all_persistent_tables_preserved":

                candidate["silver_tables_preserved"] == 5

                and candidate["quarantine_tables_preserved"] == 3

                and candidate["monitoring_tables_preserved"] == 3,

            "activation_blockers_retained":

                candidate["activation_blockers"]

                == GATE_CONSOLIDATED_ACTIVATION_BLOCKERS,

            "zero_persistent_writes":

                candidate["persistent_writes_requested"] == 0,

            "physical_merge_disabled":

                candidate["physical_merge_allowed"] is False,

            "permanent_quarantine_disabled":

                candidate[
                    "permanent_quarantine_writes_allowed"
                ] is False,

            "monitoring_writes_disabled":

                candidate[
                    "persistent_monitoring_writes_allowed"
                ] is False,

            "production_enforcement_disabled":

                candidate[
                    "production_enforcement_allowed"
                ] is False,

            "production_identity_not_claimed":

                candidate[
                    "trusted_production_identity_available"
                ] is False,

            "regression_integration_ready":

                candidate[
                    "full_regression_integration_ready"
                ] is True
        }

        return {

            "valid": all(checks.values()),

            "checks": checks,

            "expected_checksum": expected,

            "actual_checksum": actual
        }

    except Exception as exc:

        return {

            "valid": False,

            "error": str(exc)
        }

def verify_consolidated_quality_gate_report(

    report=None,

    expected_checksum=None
):

    candidate = (

        CONSOLIDATED_QUALITY_GATE_REPORT

        if report is None

        else report
    )

    expected = (

        CONSOLIDATED_QUALITY_GATE_REPORT_SHA256

        if expected_checksum is None

        else expected_checksum
    )

    try:

        actual = calculate_gate_checksum(
            candidate
        )

        checks = {

            "checksum_matches":

                actual == expected,

            "approved_report_matches":

                candidate
                == CONSOLIDATED_QUALITY_GATE_REPORT,

            "integration_checksum_matches":

                candidate["integration_checksum"]

                == CONSOLIDATED_QUALITY_GATE_INTEGRATION_CHECKSUM,

            "all_checks_passed":

                candidate["consolidation_total_checks"]

                == candidate["consolidation_passed_checks"],

            "zero_failed_checks":

                candidate["consolidation_failed_checks"] == 0,

            "all_internal_stages_completed":

                candidate["completed_internal_stages"] == 8,

            "zero_persistent_writes":

                candidate["persistent_writes_requested"] == 0,

            "production_disabled":

                candidate[
                    "production_enforcement_enabled"
                ] is False,

            "integration_ready":

                candidate[
                    "quality_gate_integration_ready"
                ] is True
        }

        return {

            "valid": all(checks.values()),

            "checks": checks,

            "expected_checksum": expected,

            "actual_checksum": actual
        }

    except Exception as exc:

        return {

            "valid": False,

            "error": str(exc)
        }

def verify_consolidated_quarantine_integration(

    contract=None,

    expected_checksum=None
):

    if contract is None:

        contract = (
            CONSOLIDATED_QUARANTINE_INTEGRATION_CONTRACT
        )

    if expected_checksum is None:

        expected_checksum = (
            CONSOLIDATED_QUARANTINE_INTEGRATION_CHECKSUM
        )

    actual_checksum = calculate_unified_checksum(
        contract
    )

    return {

        "valid":

            actual_checksum == expected_checksum

            and verify_consolidated_quarantine_registry()[
                "valid"
            ]

            and verify_quarantine_storage_integration()[
                "valid"
            ]

            and calculate_unified_checksum(

                CONSOLIDATED_QUARANTINE_POLICY

            ) == CONSOLIDATED_QUARANTINE_POLICY_CHECKSUM

            and contract.get("table_registry_checksum")

            == CONSOLIDATED_QUARANTINE_TABLE_REGISTRY_CHECKSUM

            and contract.get("production_enforcement_allowed")

            is False

            and contract.get("quarantine_persistence_ready")

            is False

            and contract.get("persistent_writes_allowed")

            is False,

        "expected_checksum": expected_checksum,

        "actual_checksum": actual_checksum
    }

def verify_consolidated_quarantine_registry():

    actual_checksum = calculate_unified_checksum(

        CONSOLIDATED_QUARANTINE_TABLE_REGISTRY
    )

    return {

        "valid":

            actual_checksum

            == CONSOLIDATED_QUARANTINE_TABLE_REGISTRY_CHECKSUM

            and set(
                CONSOLIDATED_QUARANTINE_TABLE_REGISTRY
            )

            == set(CREATION_EXPECTED_NAMES)

            and all(

                item["verified"]

                for item in

                CONSOLIDATED_QUARANTINE_TABLE_REGISTRY.values()
            ),

        "expected_checksum":

            CONSOLIDATED_QUARANTINE_TABLE_REGISTRY_CHECKSUM,

        "actual_checksum":

            actual_checksum
    }

def verify_consolidated_regression_integration(
    contract=None,
    expected_checksum=None
):

    if contract is None:
        contract = (
            CONSOLIDATED_REGRESSION_INTEGRATION_CONTRACT
        )

    if expected_checksum is None:
        expected_checksum = (
            CONSOLIDATED_REGRESSION_INTEGRATION_CHECKSUM
        )

    if not isinstance(contract, dict):

        return {
            "valid": False,
            "reason": "INVALID_CONTRACT_TYPE"
        }

    calculated_checksum = calculate_gate_checksum(contract)

    checks = {

        "checksum_valid":
            calculated_checksum == expected_checksum,

        "authoritative_checksum_valid":
            calculated_checksum
            == CONSOLIDATED_REGRESSION_INTEGRATION_CHECKSUM,

        "project_valid":
            contract.get("project") == "CommerceLake",

        "roadmap_step_valid":
            contract.get("roadmap_step") == 12,

        "all_regression_stages_complete":
            contract.get("completed_regression_stages") == 7,

        "registered_rules_valid":
            contract.get("registered_rules") == 198,

        "canonical_routes_valid":
            contract.get("canonical_routes") == 203,

        "source_records_valid":
            contract.get("source_records") == 25484,

        "evaluation_count_valid":
            contract.get("evaluations_per_execution")
            == 1136037,

        "persistent_tables_valid":
            contract.get("persistent_tables_preserved") == 11,

        "persistent_writes_disabled":
            contract.get("persistent_writes_allowed") is False,

        "production_enforcement_disabled":
            contract.get("production_enforcement_allowed")
            is False,

        "export_not_prematurely_completed":
            contract.get("module_export_completed") is False
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "calculated_checksum": calculated_checksum
    }

def verify_consolidated_regression_report(
    report_json=None,
    expected_checksum=None
):

    if report_json is None:
        report_json = CONSOLIDATED_REGRESSION_REPORT_JSON

    if expected_checksum is None:
        expected_checksum = CONSOLIDATED_REGRESSION_REPORT_SHA256

    if not isinstance(report_json, str):

        return {
            "valid": False,
            "reason": "INVALID_REPORT_TYPE"
        }

    calculated_checksum = hashlib.sha256(
        report_json.encode("utf-8")
    ).hexdigest()

    try:
        parsed_report = json.loads(report_json)

    except (ValueError, TypeError):

        return {
            "valid": False,
            "reason": "INVALID_REPORT_JSON"
        }

    if not isinstance(parsed_report, dict):

        return {
            "valid": False,
            "reason": "INVALID_REPORT_STRUCTURE"
        }

    original_report = json.loads(
        CONSOLIDATED_REGRESSION_REPORT_JSON
    )

    return {

        "valid": (

            calculated_checksum == expected_checksum

            and calculated_checksum
            == CONSOLIDATED_REGRESSION_REPORT_SHA256

            and parsed_report == original_report

            and parsed_report.get("regression_ready") is True

            and parsed_report.get(
                "production_enforcement_enabled"
            ) is False

            and parsed_report.get(
                "module_export_completed"
            ) is False
        ),

        "calculated_checksum": calculated_checksum
    }

def verify_consolidated_unified_integration(
    contract,
    expected_checksum=None
):

    if expected_checksum is None:

        expected_checksum = (
            CONSOLIDATED_UNIFIED_INTEGRATION_CHECKSUM
        )

    actual_checksum = calculate_unified_checksum(
        contract
    )

    return {

        "valid":

            actual_checksum == expected_checksum,

        "expected_checksum": expected_checksum,

        "actual_checksum": actual_checksum
    }

def verify_dataset_schema_registry_integrity():

    actual_registry_checksum = (
        calculate_unified_checksum(
            DATASET_SCHEMA_RULE_REGISTRY
        )
    )

    actual_policy_checksum = (
        calculate_unified_checksum(
            DATASET_SCHEMA_POLICY
        )
    )

    checks = {

        "registry_checksum": (

            actual_registry_checksum

            == DATASET_SCHEMA_REGISTRY_CHECKSUM
        ),

        "policy_checksum": (

            actual_policy_checksum

            == DATASET_SCHEMA_POLICY_CHECKSUM
        ),

        "registered_rule_population": (

            set(DATASET_SCHEMA_RULE_REGISTRY)

            == UNIFIED_SCHEMA_RULE_IDS
        ),

        "entity_lookup_population": (

            set(DATASET_SCHEMA_RULE_BY_ENTITY)

            == set(ENTITIES)
        ),

        "expected_schema_integrity": all(

            calculate_unified_checksum(

                DATASET_EXPECTED_SCHEMAS[
                    contract["entity"]
                ].jsonValue()

            ) == contract["expected_schema_checksum"]

            for contract in
            DATASET_SCHEMA_RULE_REGISTRY.values()
        ),

        "entity_lookup_integrity": all(

            DATASET_SCHEMA_RULE_BY_ENTITY[
                contract["entity"]
            ] == rule_id

            for rule_id, contract in
            DATASET_SCHEMA_RULE_REGISTRY.items()
        ),

        "registered_rule_alignment": all(

            contract["registered_parameters"]

            == get_quality_rule(
                rule_id
            )["parameters"]

            for rule_id, contract in
            DATASET_SCHEMA_RULE_REGISTRY.items()
        )
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "expected_checksum":
            DATASET_SCHEMA_REGISTRY_CHECKSUM,

        "actual_checksum":
            actual_registry_checksum
    }

def verify_dataset_uniqueness_registry_integrity():

    actual_checksum = calculate_unified_checksum(

        DATASET_UNIQUENESS_RULE_REGISTRY
    )

    checks = {

        "registry_checksum":

            actual_checksum

            == DATASET_UNIQUENESS_REGISTRY_CHECKSUM,

        "policy_checksum":

            calculate_unified_checksum(
                DATASET_UNIQUENESS_POLICY
            )

            == DATASET_UNIQUENESS_POLICY_CHECKSUM,

        "rule_inventory":

            set(DATASET_UNIQUENESS_RULE_REGISTRY)

            == UNIFIED_UNIQUENESS_RULE_IDS,

        "registered_parameters": all(

            contract["registered_parameters"]

            == get_quality_rule(
                rule_id
            )["parameters"]

            for rule_id, contract in
            DATASET_UNIQUENESS_RULE_REGISTRY.items()
        ),

        "registered_keys": all(

            contract["key_columns"]

            == get_quality_rule(
                rule_id
            )["columns"]

            for rule_id, contract in
            DATASET_UNIQUENESS_RULE_REGISTRY.items()
        ),

        "registered_null_policy": all(

            contract["null_policy"]

            == get_quality_rule(
                rule_id
            )["null_policy"]

            for rule_id, contract in
            DATASET_UNIQUENESS_RULE_REGISTRY.items()
        )
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "expected_checksum":
            DATASET_UNIQUENESS_REGISTRY_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_delta_insert_plan(plan):

    original_verification = (
        verify_quarantine_write_plan(plan)
    )

    checks = {

        "original_plan_valid":
            original_verification["valid"]
    }

    role_results = {}

    for role, singular in [
        ("records", "record"),
        ("violations", "violation")
    ]:

        classified = plan[
            f"classified_{role}_df"
        ]

        actual_inserts = plan[
            f"{singular}_inserts_df"
        ]

        expected_inserts = (

            classified

            .filter(
                F.col("_planned_action") == "INSERT"
            )

            .select(
                *PREPARATION_PHYSICAL_SCHEMAS[
                    role
                ].fieldNames()
            )
        )

        comparison = compare_quarantine_dataframes(
            expected_inserts,
            actual_inserts,
            role
        )

        role_results[role] = comparison

        checks[f"{role}_insert_content_matches"] = (
            comparison["exact_match"]
        )

    contract = plan["contract"]

    checks["physical_writes_disabled"] = (
        contract["physical_write_authorized"] is False
    )

    checks["production_enforcement_disabled"] = (
        contract["production_enforcement_allowed"] is False
    )

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "role_results": role_results,

        "plan_checksum": plan["plan_checksum"]
    }

def verify_exact_task_coverage(
    task,
    source_df,
    result_df,
    context
):

    expected = build_expected_task_evaluations(

        task,

        source_df,

        context
    )

    actual = result_df.select(
        *ENGINE_EVALUATION_KEY
    )

    expected_count = expected.count()

    actual_count = actual.count()

    duplicate_groups = (

        actual

        .groupBy(*ENGINE_EVALUATION_KEY)

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    missing_count = engine_identity_anti_join(

        expected,

        actual
    ).count()

    unexpected_count = engine_identity_anti_join(

        actual,

        expected
    ).count()

    coverage_verified = (

        expected_count == actual_count

        and duplicate_groups == 0

        and missing_count == 0

        and unexpected_count == 0
    )

    if context["execution_mode"] == "SHADOW":

        coverage_verified = (

            coverage_verified

            and expected_count
                == task["expected_evaluations"]
        )

    return {

        "expected_evaluations": expected_count,

        "actual_evaluations": actual_count,

        "duplicate_evaluation_groups":
            duplicate_groups,

        "missing_evaluations":
            missing_count,

        "unexpected_evaluations":
            unexpected_count,

        "coverage_verified":
            coverage_verified
    }

def verify_financial_dispatch_integrity():

    base_integrity = (
        verify_parent_integrity_registries()
    )

    overlay_integrity = (
        verify_payment_overlay_integrity()
    )

    checks = {
        "base_registry_valid":
            base_integrity["valid"],

        "payment_overlay_valid":
            overlay_integrity["valid"],

        "route_registry_valid": (
            calculate_financial_dispatch_checksum(
                FINANCIAL_DISPATCH_ROUTES
            ) == FINANCIAL_DISPATCH_ROUTE_CHECKSUM
        ),

        "policy_checksum_valid": (
            calculate_financial_dispatch_checksum(
                FINANCIAL_DISPATCH_POLICY
            ) == FINANCIAL_DISPATCH_POLICY_CHECKSUM
        ),

        "selected_policy_preserved": (
            FINANCIAL_DISPATCH_POLICY
            == FINANCIAL_SELECTED_POLICY
        ),

        "exact_half_up_policy": (
            FINANCIAL_DISPATCH_POLICY["rounding_mode"]
            == "HALF_UP"
            and
            FINANCIAL_DISPATCH_POLICY["absolute_tolerance"]
            == "0.00"
        ),

        "source_policy_not_claimed_verified": (
            FINANCIAL_DISPATCH_POLICY[
                "source_contract_verified"
            ] is False
        ),

        "production_disabled": (
            FINANCIAL_DISPATCH_POLICY[
                "production_enforcement_allowed"
            ] is False
        ),

        "all_rules_disabled": (
            get_quality_rules(enabled_only=True) == []
        )
    }

    return {
        "valid": all(checks.values()),
        "checks": checks,
        "registry_checksum":
            QUALITY_REGISTRY_CHECKSUM,
        "route_checksum":
            FINANCIAL_DISPATCH_ROUTE_CHECKSUM,
        "policy_checksum":
            FINANCIAL_DISPATCH_POLICY_CHECKSUM
    }

def verify_financial_record_preservation(
    source_df,
    evaluated_df
):

    reconstructed = evaluated_df.select(
        *source_df.columns
    )

    missing = source_df.exceptAll(
        reconstructed
    ).count()

    extra = reconstructed.exceptAll(
        source_df
    ).count()

    return {
        "missing_records": missing,
        "extra_records": extra,
        "schema_preserved": (
            source_df.schema == reconstructed.schema
        ),
        "preserved": (
            missing == 0
            and extra == 0
            and source_df.schema == reconstructed.schema
        )
    }

def verify_full_record_table_state(entity):

    baseline = SILVER_BASELINE_REPORTS[
        entity
    ]

    table_name = SILVER_TABLE_REGISTRY[
        entity
    ]

    detail = spark.sql(

        f"DESCRIBE DETAIL {table_name}"

    ).first().asDict()

    history = spark.sql(

        f"DESCRIBE HISTORY {table_name} LIMIT 1"

    ).first().asDict()

    actual_table_id = str(detail["id"])

    actual_version = int(history["version"])

    state_preserved = (

        actual_table_id
        == str(baseline["table_id"])

        and actual_version
        == int(baseline["delta_version"])

        and str(detail["format"]).lower()
        == "delta"
    )

    return {

        "entity": entity,

        "table_name": table_name,

        "table_id": actual_table_id,

        "delta_version": actual_version,

        "active_files": int(detail["numFiles"]),

        "size_bytes": int(detail["sizeInBytes"]),

        "state_preserved": state_preserved
    }

def verify_gate_monitoring_audit_event(event):

    try:

        content = deepcopy(event)

        expected = content.pop(
            "event_checksum"
        )

        return (

            calculate_gate_checksum(content)
            == expected

            and content["gate_execution_id"]
            == QUALITY_GATE_SHADOW_CONTEXT[
                "gate_execution_id"
            ]

            and content["quality_run_id"]
            == QUALITY_GATE_SHADOW_CONTEXT[
                "quality_run_id"
            ]

            and content["execution_mode"]
            == "SHADOW"

            and content[
                "persistent_writes_requested"
            ] == 0
        )

    except Exception:

        return False

def verify_gate_shadow_merge_plan(plan):

    try:

        contract = plan["contract"]

        entity = contract["entity"]

        original = (
            GATE_MERGE_CLASSIFICATION_RESULTS[entity]
        )

        metrics = original["metrics"]

        initial = (
            GATE_MERGE_INITIAL_TARGET_STATES[entity]
        )

        checks = {

            "checksum_valid":
                calculate_gate_checksum(contract)
                == plan["plan_checksum"],

            "policy_checksum_valid":
                calculate_gate_checksum(
                    GATE_SHADOW_MERGE_POLICY
                )
                == GATE_SHADOW_MERGE_POLICY_CHECKSUM,

            "policy_matches":
                contract["planning_policy_checksum"]
                == GATE_SHADOW_MERGE_POLICY_CHECKSUM,

            "context_matches":
                contract["gate_execution_id"]
                == QUALITY_GATE_SHADOW_CONTEXT[
                    "gate_execution_id"
                ],

            "quality_run_matches":
                contract["quality_run_id"]
                == QUALITY_GATE_SHADOW_CONTEXT[
                    "quality_run_id"
                ],

            "source_execution_matches":
                contract["source_execution_id"]
                == QUALITY_GATE_BASELINE_ROUTING_REPORT[
                    "source_execution_id"
                ],

            "registry_matches":
                contract["quality_registry_checksum"]
                == QUALITY_GATE_SHADOW_CONTEXT[
                    "quality_registry_checksum"
                ],  

            "routing_matches":
                contract["routing_integration_checksum"]
                == QUALITY_GATE_ROUTING_INTEGRATION_CHECKSUM,

            "target_name_matches":
                contract["target_table"]
                == initial["table_name"],

            "target_identity_matches":
                contract["target_table_id"]
                == initial["table_id"],

            "target_version_matches":
                contract["expected_target_version"]
                == initial["delta_version"],

            "source_population_matches":
                contract["source_records"]
                == GATE_MERGE_APPROVED_SOURCE_COUNTS[entity],

            "target_population_matches":
                contract["target_records_before"]
                == EXPECTED_SILVER_COUNTS[entity],

            "classification_status_matches":
                contract["classification_status"]
                == original["execution_status"],

            "action_counts_match":
                contract["action_counts"]
                == metrics["action_counts"],

            "insert_count_matches":
                contract["planned_insert_records"]
                == metrics["insert_records"],

            "update_count_matches":
                contract["planned_update_records"]
                == metrics["update_records"],

            "unchanged_count_matches":
                contract["planned_unchanged_records"]
                == metrics["unchanged_records"],

            "stale_count_matches":
                contract["planned_stale_records"]
                == metrics["stale_records"],

            "conflict_count_matches":
                contract["planned_conflict_records"]
                == metrics["conflict_records"],

            "write_count_matches":
                contract["planned_write_records"]
                == metrics["write_eligible_records"],

            "expected_target_count_matches":
                contract["expected_target_records_after"]
                == EXPECTED_SILVER_COUNTS[entity]
                + metrics["insert_records"],

            "classification_reconciled":
                contract["classification_reconciled"]
                is True
                and original["reconciliation"][
                    "is_reconciled"
                ] is True,

            "non_executable_plan":
                contract["plan_type"]
                == "NON_EXECUTABLE_SHADOW_PLAN",

            "shadow_mode_only":
                contract["execution_mode"] == "SHADOW",

            "plan_version_matches":
                contract["plan_version"]
                == QUALITY_GATE_MERGE_PLANNING_VERSION,

            "physical_merge_disabled":
                contract["physical_merge_allowed"]
                is False,

            "zero_persistent_writes":
                contract["persistent_writes_requested"] == 0,

            "zero_deletes":
                contract["planned_delete_records"] == 0,

            "production_enforcement_disabled":
                contract["production_enforcement_allowed"]
                is False,

            "runtime_target_write_disabled":
                GATE_MERGE_UTILS.MERGE_TARGET_REGISTRY[
                    entity
                ]["write_enabled"] is False
        }

        return {

            "valid": all(checks.values()),

            "checks": checks,

            "failed_checks": [
                name
                for name, passed in checks.items()
                if not passed
            ]
        }

    except Exception as exc:

        return {

            "valid": False,

            "error": str(exc)
        }

def verify_parent_integrity_registries():

    quality_integrity = verify_quality_registry_integrity(
        QUALITY_RULE_REGISTRY,
        QUALITY_REGISTRY_CHECKSUM
    )

    relationship_integrity = (
        verify_relationship_registry_integrity()
    )

    canonical_rule_index = {

        rule["rule_id"]: rule

        for rules in QUALITY_RULE_REGISTRY.values()

        for rule in rules
    }

    retrieved_rule_index = {

        rule["rule_id"]: rule

        for rule in get_quality_rules()
    }

    index_alignment = (

        len(canonical_rule_index) == 198

        and canonical_rule_index == retrieved_rule_index
    )

    return {

        "quality_registry_valid":
            quality_integrity["valid"],

        "relationship_registry_valid":
            relationship_integrity["valid"],

        "quality_index_alignment":
            index_alignment,

        "valid": (

            quality_integrity["valid"]

            and relationship_integrity["valid"]

            and index_alignment
        )
    }

def verify_payment_overlay_integrity():

    actual = calculate_payment_overlay_checksum(
        PAYMENT_LIFECYCLE_OVERLAY
    )

    return {
        "valid": (
            actual == PAYMENT_LIFECYCLE_OVERLAY_CHECKSUM
            and all(
                validate_payment_lifecycle_overlay(
                    overlay
                )["valid"]

                for overlay in
                PAYMENT_LIFECYCLE_OVERLAY.values()
            )
        ),
        "expected_checksum":
            PAYMENT_LIFECYCLE_OVERLAY_CHECKSUM,
        "actual_checksum": actual
    }

def verify_quality_gate_decision_integration(
    contract=None,
    expected_checksum=None
):

    if contract is None:

        contract = (
            QUALITY_GATE_DECISION_INTEGRATION_CONTRACT
        )

    if expected_checksum is None:

        expected_checksum = (
            QUALITY_GATE_DECISION_INTEGRATION_CHECKSUM
        )

    actual_checksum = calculate_gate_checksum(
        contract
    )

    checks = {
        "checksum_valid":
            actual_checksum == expected_checksum,

        "gate_integration_valid":
            verify_quality_gate_integration()["valid"],

        "gate_checksum_valid":
            contract.get(
                "gate_integration_checksum"
            ) == QUALITY_GATE_INTEGRATION_CHECKSUM,

        "decision_registry_valid":
            calculate_gate_checksum(
                contract.get("decision_registry")
            ) == QUALITY_GATE_DECISION_REGISTRY_CHECKSUM,

        "record_resolution_ready":
            contract.get(
                "record_decision_resolution_ready"
            ) is True,

        "batch_resolution_ready":
            contract.get(
                "batch_decision_resolution_ready"
            ) is True,

        "fail_closed_ready":
            contract.get(
                "fail_closed_routing_ready"
            ) is True,

        "writes_disabled":
            contract.get(
                "persistent_writes_allowed"
            ) is False,

        "production_disabled":
            contract.get(
                "production_enforcement_allowed"
            ) is False
    }

    return {
        "valid": all(checks.values()),
        "checks": checks,
        "actual_checksum": actual_checksum
    }

def verify_quality_gate_integration(
    contract=None,
    expected_checksum=None
):

    if contract is None:

        contract = QUALITY_GATE_INTEGRATION_CONTRACT

    if expected_checksum is None:

        expected_checksum = (
            QUALITY_GATE_INTEGRATION_CHECKSUM
        )

    actual_checksum = calculate_gate_checksum(
        contract
    )

    checks = {
        "checksum_valid":
            actual_checksum == expected_checksum,

        "safety_policy_valid":
            calculate_gate_checksum(
                contract.get("safety_policy")
            ) == QUALITY_GATE_POLICY_CHECKSUM,

        "operation_policy_valid":
            calculate_gate_checksum(
                contract.get("operation_policy")
            ) == QUALITY_GATE_OPERATION_POLICY_CHECKSUM,

        "shadow_ready":
            contract.get(
                "shadow_integration_ready"
            ) is True,

        "writes_disabled":
            contract.get(
                "persistent_writes_allowed"
            ) is False,

        "production_disabled":
            contract.get(
                "production_enforcement_allowed"
            ) is False,

        "blockers_preserved":
            contract.get("activation_blockers")
            == UNIFIED_ACTIVATION_BLOCKERS
    }

    return {
        "valid": all(checks.values()),
        "checks": checks,
        "actual_checksum": actual_checksum
    }

def verify_quality_gate_merge_planning_integration(
    contract=None,
    expected_checksum=None
):

    if contract is None:

        contract = (
            QUALITY_GATE_MERGE_PLANNING_INTEGRATION_CONTRACT
        )

    if expected_checksum is None:

        expected_checksum = (
            QUALITY_GATE_MERGE_PLANNING_INTEGRATION_CHECKSUM
        )

    try:

        actual_checksum = (
            calculate_gate_checksum(contract)
        )

        checks = {

            "checksum_matches":
                actual_checksum == expected_checksum,

            "registered_contract_matches":
                contract
                == QUALITY_GATE_MERGE_PLANNING_INTEGRATION_CONTRACT,

            "routing_integration_valid":
                verify_quality_gate_routing_integration()[
                    "valid"
                ],

            "all_plans_available":
                set(QUALITY_GATE_SHADOW_MERGE_PLANS)
                == set(ENTITIES),

            "all_plans_valid":
                all(
                    verify_gate_shadow_merge_plan(plan)[
                        "valid"
                    ]
                    for plan in
                    QUALITY_GATE_SHADOW_MERGE_PLANS.values()
                ),

            "plan_checksums_match":
                contract["entity_plan_checksums"]
                == {
                    entity: plan["plan_checksum"]
                    for entity, plan in
                    QUALITY_GATE_SHADOW_MERGE_PLANS.items()
                },

            "global_metrics_match":
                contract["metrics"]
                == GATE_SHADOW_MERGE_TOTALS,

            "zero_planned_writes":
                contract["metrics"][
                    "planned_write_records"
                ] == 0,

            "physical_merge_disabled":
                contract[
                    "physical_merge_supported_by_plan"
                ] is False,

            "production_enforcement_disabled":
                contract[
                    "production_enforcement_allowed"
                ] is False,

            "zero_persistent_writes":
                contract[
                    "persistent_writes_requested"
                ] == 0
        }

        return {

            "valid": all(checks.values()),

            "checks": checks,

            "actual_checksum": actual_checksum
        }

    except Exception as exc:

        return {

            "valid": False,

            "error": str(exc)
        }

def verify_quality_gate_monitoring_integration(
    contract=None,
    expected_checksum=None
):

    if contract is None:

        contract = (
            QUALITY_GATE_MONITORING_INTEGRATION_CONTRACT
        )

    if expected_checksum is None:

        expected_checksum = (
            QUALITY_GATE_MONITORING_INTEGRATION_CHECKSUM
        )

    try:

        actual_checksum = (
            calculate_gate_checksum(contract)
        )

        checks = {

            "checksum_valid":

                actual_checksum
                == expected_checksum,

            "registered_contract_matches":

                contract
                == QUALITY_GATE_MONITORING_INTEGRATION_CONTRACT,

            "policy_valid":

                calculate_gate_checksum(
                    GATE_MONITORING_POLICY
                )

                == contract[
                    "monitoring_policy_checksum"
                ],

            "routing_valid":

                verify_quality_gate_routing_integration()[
                    "valid"
                ],

            "merge_planning_valid":

                verify_quality_gate_merge_planning_integration()[
                    "valid"
                ],

            "quarantine_integration_valid":

                verify_quality_gate_quarantine_integration()[
                    "valid"
                ],

            "global_metrics_valid":

                contract["global_metrics"]

                == GATE_MONITORING_GLOBAL_METRICS,

            "entity_metrics_valid":

                contract["entity_metrics_checksum"]

                == calculate_gate_checksum(
                    GATE_MONITORING_ENTITY_REPORTS
                ),

            "synthetic_metrics_valid":

                contract["synthetic_metrics_checksum"]

                == calculate_gate_checksum(
                    GATE_MONITORING_SYNTHETIC_METRICS
                ),

            "audit_events_valid":

                all(

                    verify_gate_monitoring_audit_event(
                        event
                    )

                    for event in
                    GATE_MONITORING_AUDIT_EVENTS
                ),

            "audit_checksums_match":

                contract["audit_event_checksums"]

                == [

                    event["event_checksum"]

                    for event in
                    GATE_MONITORING_AUDIT_EVENTS
                ],

            "zero_persistent_writes":

                contract[
                    "persistent_writes_requested"
                ] == 0,

            "persistent_monitoring_disabled":

                contract[
                    "persistent_monitoring_enabled"
                ] is False,

            "production_enforcement_disabled":

                contract[
                    "production_enforcement_allowed"
                ] is False
        }

        return {

            "valid": all(checks.values()),

            "checks": checks,

            "actual_checksum": actual_checksum
        }

    except Exception as exc:

        return {

            "valid": False,

            "error": str(exc)
        }

def verify_quality_gate_quarantine_integration(

    contract=None,

    expected_checksum=None
):

    if contract is None:

        contract = (
            QUALITY_GATE_QUARANTINE_INTEGRATION_CONTRACT
        )

    if expected_checksum is None:

        expected_checksum = (
            QUALITY_GATE_QUARANTINE_INTEGRATION_CHECKSUM
        )

    try:

        actual_checksum = (
            calculate_gate_checksum(contract)
        )

        checks = {

            "checksum_valid":

                actual_checksum
                == expected_checksum,

            "registered_contract_matches":

                contract
                == QUALITY_GATE_QUARANTINE_INTEGRATION_CONTRACT,

            "routing_integration_valid":

                verify_quality_gate_routing_integration()[
                    "valid"
                ],

            "merge_planning_integration_valid":

                verify_quality_gate_merge_planning_integration()[
                    "valid"
                ],

            "persistence_integration_valid":

                verify_consolidated_persistence_integration()[
                    "valid"
                ],

            "quarantine_policy_valid":

                calculate_gate_checksum(
                    GATE_QUARANTINE_ROUTING_POLICY
                )
                == contract[
                    "quarantine_policy_checksum"
                ],

            "synthetic_preparation_valid":

                GATE_QUARANTINE_SYNTHETIC_VALIDATION[
                    "valid"
                ],

            "synthetic_write_plan_valid":

                verify_quarantine_write_plan(

                    GATE_QUARANTINE_SYNTHETIC_WRITE_PLAN

                )["valid"],

            "baseline_quarantine_empty":

                contract[
                    "baseline_quarantine_candidates"
                ] == 0,

            "synthetic_record_count_valid":

                contract[
                    "synthetic_prepared_records"
                ] == 6,

            "synthetic_violation_count_valid":

                contract[
                    "synthetic_prepared_violations"
                ] == 8,

            "zero_persistent_writes":

                contract[
                    "persistent_writes_requested"
                ] == 0,

            "permanent_writes_disabled":

                contract[
                    "permanent_quarantine_writes_allowed"
                ] is False,

            "production_enforcement_disabled":

                contract[
                    "production_enforcement_allowed"
                ] is False
        }

        return {

            "valid": all(checks.values()),

            "checks": checks,

            "actual_checksum": actual_checksum
        }

    except Exception as exc:

        return {

            "valid": False,

            "error": str(exc)
        }

def verify_quality_gate_routing_integration(
    contract=None,
    expected_checksum=None
):

    if contract is None:

        contract = (
            QUALITY_GATE_ROUTING_INTEGRATION_CONTRACT
        )

    if expected_checksum is None:

        expected_checksum = (
            QUALITY_GATE_ROUTING_INTEGRATION_CHECKSUM
        )

    actual_checksum = calculate_gate_checksum(
        contract
    )

    checks = {
        "checksum_valid":
            actual_checksum == expected_checksum,

        "decision_integration_valid":
            verify_quality_gate_decision_integration()[
                "valid"
            ],

        "decision_checksum_valid":
            contract.get(
                "decision_integration_checksum"
            ) == QUALITY_GATE_DECISION_INTEGRATION_CHECKSUM,

        "registry_checksum_valid":
            contract.get("registry_checksum")
            == QUALITY_REGISTRY_CHECKSUM,

        "route_checksum_valid":
            contract.get("route_registry_checksum")
            == UNIFIED_ROUTE_REGISTRY_CHECKSUM,

        "routing_ready":
            contract.get(
                "distributed_dataframe_routing_ready"
            ) is True,

        "writes_disabled":
            contract.get(
                "persistent_writes_allowed"
            ) is False,

        "production_disabled":
            contract.get(
                "production_enforcement_allowed"
            ) is False
    }

    return {
        "valid": all(checks.values()),
        "checks": checks,
        "actual_checksum": actual_checksum
    }

def verify_quality_registry_integrity(
    registry,
    expected_checksum
):

    try:

        actual_checksum = (
            calculate_quality_registry_checksum(
                registry
            )
        )

        return {
            "valid": (
                actual_checksum == expected_checksum
            ),
            "expected_checksum": expected_checksum,
            "actual_checksum": actual_checksum,
            "error": None
        }

    except Exception as exc:

        return {
            "valid": False,
            "expected_checksum": expected_checksum,
            "actual_checksum": None,
            "error": str(exc)
        }

def verify_quarantine_creation_integration():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_CREATION_INTEGRATION_CONTRACT
    )

    return {

        "valid":

            actual_checksum

            == QUARANTINE_CREATION_INTEGRATION_CHECKSUM

            and verify_quarantine_persistent_registry()[
                "valid"
            ]

            and verify_quarantine_physical_integration()[
                "valid"
            ]

            and calculate_unified_checksum(
                QUARANTINE_CREATION_POLICY
            )

            == QUARANTINE_CREATION_POLICY_CHECKSUM

            and calculate_unified_checksum(
                QUARANTINE_CREATION_PLAN
            )

            == QUARANTINE_CREATION_PLAN_CHECKSUM,

        "expected_checksum":

            QUARANTINE_CREATION_INTEGRATION_CHECKSUM,

        "actual_checksum":

            actual_checksum
    }

def verify_quarantine_cross_table_integration():

    actual_checksum = calculate_unified_checksum(
        QUARANTINE_CROSS_TABLE_INTEGRATION_CONTRACT
    )

    actual_registry_checksum = (
        calculate_unified_checksum({

            "keys": QUARANTINE_CROSS_TABLE_KEYS,

            "relationships":
                QUARANTINE_CROSS_TABLE_RELATIONSHIPS,

            "schemas": {

                role: schema.jsonValue()

                for role, schema

                in QUARANTINE_CROSS_TABLE_SCHEMAS.items()
            }
        })
    )

    checks = {

        "integration_checksum_valid":

            actual_checksum

            == QUARANTINE_CROSS_TABLE_INTEGRATION_CHECKSUM,

        "policy_checksum_valid":

            calculate_unified_checksum(
                QUARANTINE_CROSS_TABLE_POLICY
            )

            == QUARANTINE_CROSS_TABLE_POLICY_CHECKSUM,

        "registry_checksum_valid":

            actual_registry_checksum

            == QUARANTINE_CROSS_TABLE_REGISTRY_CHECKSUM,

        "persistence_integration_valid":

            verify_quarantine_delta_persistence_integration()[
                "valid"
            ],

        "writes_disabled":

            QUARANTINE_CROSS_TABLE_INTEGRATION_CONTRACT[
                "persistent_writes_allowed"
            ] is False,

        "production_disabled":

            QUARANTINE_CROSS_TABLE_INTEGRATION_CONTRACT[
                "production_enforcement_allowed"
            ] is False
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_ddl_registry():

    errors = []

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_PHYSICAL_DDL_REGISTRY
    )

    if actual_checksum != (
        QUARANTINE_PHYSICAL_DDL_REGISTRY_CHECKSUM
    ):

        errors.append(
            "DDL_REGISTRY_CHECKSUM_MISMATCH"
        )

    if set(QUARANTINE_PHYSICAL_DDL_REGISTRY) != set(
        QUARANTINE_PHYSICAL_TABLE_NAMES
    ):

        errors.append(
            "DDL_ROLE_INVENTORY_MISMATCH"
        )

    for role, contract in (
        QUARANTINE_PHYSICAL_DDL_REGISTRY.items()
    ):

        expected_ddl = build_quarantine_create_table_ddl(
            role
        )

        if contract["statement"] != expected_ddl:

            errors.append(
                f"DDL_STATEMENT_MISMATCH:{role}"
            )

        if hashlib.sha256(

            contract["statement"].encode("utf-8")

        ).hexdigest() != contract["statement_checksum"]:

            errors.append(
                f"DDL_CHECKSUM_MISMATCH:{role}"
            )

        if contract["executed"] is not False:

            errors.append(
                f"UNEXPECTED_EXECUTION_FLAG:{role}"
            )

    return {

        "valid": len(errors) == 0,

        "errors": errors,

        "expected_checksum":

            QUARANTINE_PHYSICAL_DDL_REGISTRY_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_delta_persistence_integration():

    actual_checksum = calculate_unified_checksum(
        QUARANTINE_DELTA_PERSISTENCE_INTEGRATION_CONTRACT
    )

    checks = {

        "integration_checksum_valid":

            actual_checksum

            == QUARANTINE_DELTA_PERSISTENCE_INTEGRATION_CHECKSUM,

        "execution_policy_valid":

            calculate_unified_checksum(
                QUARANTINE_DELTA_EXECUTION_POLICY
            )

            == QUARANTINE_DELTA_EXECUTION_POLICY_CHECKSUM,

        "merge_specifications_valid":

            calculate_unified_checksum(
                QUARANTINE_DELTA_MERGE_SPECIFICATIONS
            )

            == QUARANTINE_DELTA_MERGE_SPECIFICATIONS_CHECKSUM,

        "planning_integration_valid":

            verify_quarantine_write_planning_integration()[
                "valid"
            ],

        "permanent_writes_disabled":

            QUARANTINE_DELTA_PERSISTENCE_INTEGRATION_CONTRACT[
                "permanent_writes_authorized"
            ] is False
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_discovery_integration():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_DISCOVERY_INTEGRATION_CONTRACT
    )

    return {

        "valid":

            actual_checksum
            == QUARANTINE_DISCOVERY_INTEGRATION_CHECKSUM,

        "expected_checksum":

            QUARANTINE_DISCOVERY_INTEGRATION_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_identity_integration():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_IDENTITY_INTEGRATION_CONTRACT
    )

    return {

        "valid":

            actual_checksum
            == QUARANTINE_IDENTITY_INTEGRATION_CHECKSUM

            and verify_quarantine_identity_policy()["valid"]

            and verify_quarantine_model_integration()["valid"]

            and calculate_unified_checksum(

                QUARANTINE_EXTENDED_LOGICAL_REGISTRY

            ) == QUARANTINE_EXTENDED_LOGICAL_REGISTRY_CHECKSUM,

        "expected_checksum":

            QUARANTINE_IDENTITY_INTEGRATION_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_identity_policy():

    return {

        "valid":

            calculate_unified_checksum(
                QUARANTINE_IDENTITY_POLICY
            ) == QUARANTINE_IDENTITY_POLICY_CHECKSUM

            and calculate_unified_checksum(
                QUARANTINE_SOURCE_IDENTITY_STRATEGIES
            ) == QUARANTINE_IDENTITY_STRATEGY_CHECKSUM,

        "policy_checksum":
            QUARANTINE_IDENTITY_POLICY_CHECKSUM,

        "strategy_checksum":
            QUARANTINE_IDENTITY_STRATEGY_CHECKSUM
    }

def verify_quarantine_lifecycle_integrity():

    reconstructed = deepcopy(
        QUARANTINE_LIFECYCLE_CONTRACT
    )

    reconstructed["states"] = deepcopy(
        QUARANTINE_LIFECYCLE_STATES
    )

    reconstructed["allowed_transitions"] = deepcopy(
        QUARANTINE_ALLOWED_TRANSITIONS
    )

    reconstructed["transition_requirements"] = deepcopy(
        QUARANTINE_TRANSITION_REQUIREMENTS
    )

    reconstructed["attempt_outcomes"] = sorted(
        QUARANTINE_ATTEMPT_OUTCOMES
    )

    reconstructed["successful_attempt_outcomes"] = sorted(
        QUARANTINE_SUCCESSFUL_ATTEMPT_OUTCOMES
    )

    reconstructed["failed_attempt_outcomes"] = sorted(
        QUARANTINE_FAILED_ATTEMPT_OUTCOMES
    )

    reconstructed["terminal_states"] = sorted(
        QUARANTINE_TERMINAL_STATES
    )

    actual_checksum = calculate_unified_checksum(
        reconstructed
    )

    return {

        "valid":

            actual_checksum
            == QUARANTINE_LIFECYCLE_CHECKSUM

            and calculate_unified_checksum(
                QUARANTINE_LIFECYCLE_CONTRACT
            ) == QUARANTINE_LIFECYCLE_CHECKSUM,

        "expected_checksum":

            QUARANTINE_LIFECYCLE_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_logical_registry_integrity():

    actual_checksum = calculate_unified_checksum(
        QUARANTINE_LOGICAL_TABLE_REGISTRY
    )

    return {

        "valid":

            actual_checksum
            == QUARANTINE_LOGICAL_REGISTRY_CHECKSUM,

        "expected_checksum":

            QUARANTINE_LOGICAL_REGISTRY_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_model_integration():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_MODEL_INTEGRATION_CONTRACT
    )

    return {

        "valid":

            actual_checksum
            == QUARANTINE_MODEL_INTEGRATION_CHECKSUM

            and verify_quarantine_logical_registry_integrity()[
                "valid"
            ]

            and verify_quarantine_lifecycle_integrity()[
                "valid"
            ]

            and verify_quarantine_discovery_integration()[
                "valid"
            ]

            and calculate_unified_checksum(
                QUARANTINE_MODEL_POLICY
            ) == QUARANTINE_MODEL_POLICY_CHECKSUM,

        "expected_checksum":

            QUARANTINE_MODEL_INTEGRATION_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_persistence_integration():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_PERSISTENCE_INTEGRATION_CONTRACT
    )

    valid = (

        actual_checksum

        == QUARANTINE_PERSISTENCE_INTEGRATION_CHECKSUM

        and verify_quarantine_persistence_registries()[
            "valid"
        ]

        and calculate_unified_checksum({

            "dependencies":
                QUARANTINE_WRITE_DEPENDENCIES,

            "order":
                QUARANTINE_WRITE_ORDER

        }) == QUARANTINE_WRITE_ORDER_CHECKSUM

        and calculate_unified_checksum(

            QUARANTINE_IDEMPOTENCY_POLICY

        ) == QUARANTINE_IDEMPOTENCY_POLICY_CHECKSUM
    )

    return {

        "valid": valid,

        "expected_checksum":

            QUARANTINE_PERSISTENCE_INTEGRATION_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_persistence_registries():

    checks = {

        "policy":

            calculate_unified_checksum(
                QUARANTINE_PERSISTENCE_POLICY
            )

            == QUARANTINE_PERSISTENCE_POLICY_CHECKSUM,

        "operations":

            calculate_unified_checksum(
                QUARANTINE_PERSISTENCE_OPERATION_REGISTRY
            )

            == QUARANTINE_PERSISTENCE_OPERATION_CHECKSUM,

        "targets":

            calculate_unified_checksum(
                QUARANTINE_PERSISTENCE_TARGET_REGISTRY
            )

            == QUARANTINE_PERSISTENCE_TARGET_CHECKSUM,

        "outcomes":

            calculate_unified_checksum(
                QUARANTINE_WRITE_OUTCOME_REGISTRY
            )

            == QUARANTINE_WRITE_OUTCOME_CHECKSUM,

        "infrastructure":

            verify_consolidated_quarantine_integration()[
                "valid"
            ]
    }

    return {

        "valid": all(checks.values()),

        "checks": checks
    }

def verify_quarantine_persistent_registry():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_PERSISTENT_TABLE_REGISTRY
    )

    return {

        "valid":

            actual_checksum

            == QUARANTINE_PERSISTENT_TABLE_REGISTRY_CHECKSUM

            and set(
                QUARANTINE_PERSISTENT_TABLE_REGISTRY
            )

            == set(CREATION_EXPECTED_NAMES)

            and all(

                validate_quarantine_created_table(
                    report
                )["valid"]

                for report in

                QUARANTINE_PERSISTENT_TABLE_REGISTRY.values()
            ),

        "expected_checksum":

            QUARANTINE_PERSISTENT_TABLE_REGISTRY_CHECKSUM,

        "actual_checksum":

            actual_checksum
    }

def verify_quarantine_physical_integration():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_PHYSICAL_INTEGRATION_CONTRACT
    )

    return {

        "valid":

            actual_checksum

            == QUARANTINE_PHYSICAL_INTEGRATION_CHECKSUM

            and verify_quarantine_physical_schema_registry()[
                "valid"
            ]

            and verify_quarantine_ddl_registry()["valid"]

            and verify_quarantine_identity_integration()[
                "valid"
            ],

        "expected_checksum":

            QUARANTINE_PHYSICAL_INTEGRATION_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_physical_schema_registry():

    errors = []

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_PHYSICAL_SCHEMA_REGISTRY
    )

    if actual_checksum != (
        QUARANTINE_PHYSICAL_SCHEMA_REGISTRY_CHECKSUM
    ):

        errors.append(
            "PHYSICAL_REGISTRY_CHECKSUM_MISMATCH"
        )

    if set(QUARANTINE_PHYSICAL_SCHEMAS) != set(
        QUARANTINE_PHYSICAL_TABLE_NAMES
    ):

        errors.append(
            "PHYSICAL_SCHEMA_INVENTORY_MISMATCH"
        )

    if not verify_quarantine_identity_integration()["valid"]:

        errors.append(
            "UPSTREAM_IDENTITY_INTEGRITY_FAILURE"
        )

    if calculate_unified_checksum(
        QUARANTINE_PHYSICAL_POLICY
    ) != QUARANTINE_PHYSICAL_POLICY_CHECKSUM:

        errors.append(
            "PHYSICAL_POLICY_CHECKSUM_MISMATCH"
        )

    for role, contract in (
        QUARANTINE_PHYSICAL_SCHEMA_REGISTRY.items()
    ):

        schema = QUARANTINE_PHYSICAL_SCHEMAS.get(
            role
        )

        if schema is None:

            errors.append(
                f"MISSING_SCHEMA:{role}"
            )

            continue

        if schema.jsonValue() != contract["schema_json"]:

            errors.append(
                f"SCHEMA_JSON_MISMATCH:{role}"
            )

        if calculate_unified_checksum(
            schema.jsonValue()
        ) != contract["schema_checksum"]:

            errors.append(
                f"SCHEMA_CHECKSUM_MISMATCH:{role}"
            )

        if len(schema.fields) != (
            QUARANTINE_EXPECTED_FIELD_COUNTS[role]
        ):

            errors.append(
                f"FIELD_COUNT_MISMATCH:{role}"
            )

    return {

        "valid": len(errors) == 0,

        "errors": errors,

        "expected_checksum":

            QUARANTINE_PHYSICAL_SCHEMA_REGISTRY_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_planning_registry():

    actual_checksum = calculate_unified_checksum({

        "keys": QUARANTINE_PLANNING_KEYS,

        "immutable_fields":
            QUARANTINE_IMMUTABLE_FIELDS,

        "replay_mutable_fields": {

            role: sorted(fields)

            for role, fields in

            QUARANTINE_REPLAY_MUTABLE_FIELDS.items()
        }
    })

    return {

        "valid":

            actual_checksum

            == QUARANTINE_PLANNING_REGISTRY_CHECKSUM,

        "expected_checksum":

            QUARANTINE_PLANNING_REGISTRY_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_preparation_integration():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_PREPARATION_INTEGRATION_CONTRACT
    )

    checks = {

        "integration_checksum":

            actual_checksum

            == QUARANTINE_PREPARATION_INTEGRATION_CHECKSUM,

        "preparation_policy":

            calculate_unified_checksum(

                QUARANTINE_PREPARATION_POLICY

            ) == QUARANTINE_PREPARATION_POLICY_CHECKSUM,

        "effective_policy":

            calculate_unified_checksum(

                PREPARATION_EFFECTIVE_POLICY

            ) == PREPARATION_EFFECTIVE_POLICY_CHECKSUM,

        "physical_schemas":

            calculate_unified_checksum({

                role: schema.jsonValue()

                for role, schema in

                PREPARATION_PHYSICAL_SCHEMAS.items()

            }) == PREPARATION_PHYSICAL_SCHEMA_CHECKSUM,

        "persistence_integration":

            verify_quarantine_persistence_integration()[
                "valid"
            ]
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "expected_checksum":

            QUARANTINE_PREPARATION_INTEGRATION_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_quarantine_reprocessing_registry():

    actual_registry_checksum = (
        calculate_unified_checksum({

            "required_fields":
                sorted(
                    QUARANTINE_CORRECTION_REQUIRED_FIELDS
                ),

            "reason_codes":
                sorted(
                    QUARANTINE_CORRECTION_REASON_CODES
                ),

            "protected_columns":
                QUARANTINE_CORRECTION_PROTECTED_COLUMNS
        })
    )

    checks = {

        "policy_checksum_valid":

            calculate_unified_checksum(
                QUARANTINE_REPROCESSING_POLICY
            )

            == QUARANTINE_REPROCESSING_POLICY_CHECKSUM,

        "registry_checksum_valid":

            actual_registry_checksum

            == QUARANTINE_CORRECTION_REGISTRY_CHECKSUM,

        "writes_disabled":

            QUARANTINE_REPROCESSING_POLICY[
                "physical_attempt_writes_allowed"
            ] is False,

        "silver_merge_disabled":

            QUARANTINE_REPROCESSING_POLICY[
                "silver_merge_allowed"
            ] is False
    }

    return {

        "valid": all(checks.values()),

        "checks": checks
    }

def verify_quarantine_storage_integration():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_STORAGE_INTEGRATION_CONTRACT
    )

    return {

        "valid":

            actual_checksum

            == QUARANTINE_STORAGE_INTEGRATION_CHECKSUM

            and verify_quarantine_storage_registry()["valid"]

            and verify_quarantine_creation_integration()["valid"]

            and calculate_unified_checksum(

                QUARANTINE_STORAGE_POLICY

            ) == QUARANTINE_STORAGE_POLICY_CHECKSUM,

        "expected_checksum":

            QUARANTINE_STORAGE_INTEGRATION_CHECKSUM,

        "actual_checksum":

            actual_checksum
    }

def verify_quarantine_storage_registry():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_STORAGE_REGISTRY
    )

    return {

        "valid":

            actual_checksum
            == QUARANTINE_STORAGE_REGISTRY_CHECKSUM

            and set(QUARANTINE_STORAGE_REGISTRY)

            == set(CREATION_EXPECTED_NAMES),

        "expected_checksum":

            QUARANTINE_STORAGE_REGISTRY_CHECKSUM,

        "actual_checksum":

            actual_checksum
    }

def verify_quarantine_write_plan(plan):

    contract = plan["contract"]

    actual_checksum = calculate_unified_checksum(
        contract
    )

    record_evidence = build_quarantine_plan_evidence(

        plan["classified_records_df"],

        "records"
    )

    violation_evidence = build_quarantine_plan_evidence(

        plan["classified_violations_df"],

        "violations"
    )

    record_summary = summarize_quarantine_write_actions(

        plan["classified_records_df"],

        contract["record_summary"]["source_records"]
    )

    violation_summary = summarize_quarantine_write_actions(

        plan["classified_violations_df"],

        contract["violation_summary"]["source_records"]
    )

    checks = {

        "plan_checksum_valid":

            actual_checksum == plan["plan_checksum"],

        "planning_registry_valid":

            verify_quarantine_planning_registry()[
                "valid"
            ],

        "preparation_integration_valid":

            verify_quarantine_preparation_integration()[
                "valid"
            ],

        "record_evidence_matches":

            record_evidence == contract["record_evidence"],

        "violation_evidence_matches":

            violation_evidence == contract["violation_evidence"],

        "record_summary_matches":

            record_summary == contract["record_summary"],

        "violation_summary_matches":

            violation_summary == contract["violation_summary"],

        "record_insert_population_matches":

            plan["record_inserts_df"].count()

            == record_summary["planned_inserts"],

        "violation_insert_population_matches":

            plan["violation_inserts_df"].count()

            == violation_summary["planned_inserts"],

        "dry_run_only":

            contract["execution_mode"] == "DRY_RUN",

        "physical_writes_disabled":

            contract["physical_write_authorized"] is False,

        "production_enforcement_disabled":

            contract["production_enforcement_allowed"] is False
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "expected_checksum": plan["plan_checksum"],

        "actual_checksum": actual_checksum
    }

def verify_quarantine_write_planning_integration():

    actual_checksum = calculate_unified_checksum(

        QUARANTINE_WRITE_PLANNING_INTEGRATION_CONTRACT
    )

    checks = {

        "integration_checksum_valid":

            actual_checksum

            == QUARANTINE_WRITE_PLANNING_INTEGRATION_CHECKSUM,

        "planning_registry_valid":

            verify_quarantine_planning_registry()[
                "valid"
            ],

        "planning_policy_valid":

            calculate_unified_checksum(

                QUARANTINE_WRITE_PLANNING_POLICY

            ) == QUARANTINE_WRITE_PLANNING_POLICY_CHECKSUM,

        "preparation_integration_valid":

            verify_quarantine_preparation_integration()[
                "valid"
            ],

        "initial_plan_checksum_preserved":

            QUARANTINE_INITIAL_WRITE_PLAN["plan_checksum"]

            == QUARANTINE_WRITE_PLANNING_INTEGRATION_CONTRACT[
                "initial_plan_checksum"
            ]
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "expected_checksum":

            QUARANTINE_WRITE_PLANNING_INTEGRATION_CHECKSUM,

        "actual_checksum": actual_checksum
    }

def verify_recovery_parent_integrity(
    records_df,
    violations_df
):

    parents = records_df.select(
        "quarantine_id",
        F.col("entity").alias("_parent_entity")
    )

    joined = violations_df.join(
        parents,
        on="quarantine_id",
        how="left"
    )

    orphans = joined.filter(
        F.col("_parent_entity").isNull()
    ).count()

    mismatches = joined.filter(

        F.col("_parent_entity").isNotNull()

        & (
            F.col("_parent_entity")
            != F.col("entity")
        )

    ).count()

    attempt_references = violations_df.filter(
        F.col("attempt_id").isNotNull()
    ).count()

    return {

        "orphan_violations": orphans,

        "parent_entity_mismatches": mismatches,

        "unsupported_attempt_references":
            attempt_references,

        "valid":

            orphans == 0

            and mismatches == 0

            and attempt_references == 0
    }

def verify_relationship_registry_integrity():

    try:

        current_checksum = (
            calculate_relationship_registry_checksum(

                RELATIONSHIP_REGISTRY
            )
        )

        return {

            "valid": (

                current_checksum

                == RELATIONSHIP_REGISTRY_CHECKSUM
            ),

            "expected_checksum":
                RELATIONSHIP_REGISTRY_CHECKSUM,

            "actual_checksum":
                current_checksum
        }

    except Exception as exc:

        return {

            "valid": False,

            "error": str(exc)
        }

def verify_unified_execution_plan_integrity():

    checks = {

        "plan_checksum":

            calculate_unified_checksum(
                UNIFIED_EXECUTION_PLAN
            ) == UNIFIED_EXECUTION_PLAN_CHECKSUM,

        "task_registry_checksum":

            calculate_unified_checksum(
                UNIFIED_TASK_REGISTRY
            ) == UNIFIED_TASK_REGISTRY_CHECKSUM,

        "dependency_graph_checksum":

            calculate_unified_checksum(
                UNIFIED_TASK_DEPENDENCY_GRAPH
            ) == UNIFIED_DEPENDENCY_GRAPH_CHECKSUM,

        "policy_checksum":

            calculate_unified_checksum(
                UNIFIED_PLANNER_POLICY
            ) == UNIFIED_PLANNER_POLICY_CHECKSUM,

        "route_integrity":

            verify_unified_route_registry_integrity()[
                "valid"
            ]
    }

    return {

        "valid": all(checks.values()),

        "checks": checks
    }

def verify_unified_route_registry_integrity():

    actual_checksum = (
        calculate_unified_checksum(
            UNIFIED_ROUTE_REGISTRY
        )
    )

    actual_contract_checksum = (
        calculate_unified_checksum(
            UNIFIED_ENGINE_CONTRACT
        )
    )

    checks = {

        "route_checksum": (

            actual_checksum

            == UNIFIED_ROUTE_REGISTRY_CHECKSUM
        ),

        "contract_checksum": (

            actual_contract_checksum

            == UNIFIED_ENGINE_CONTRACT_CHECKSUM
        ),

        "registered_population": (

            set(
                UNIFIED_REGISTERED_ROUTE_REGISTRY
            )

            == set(QUALITY_RULE_INDEX)
        ),

        "diagnostic_population": (

            set(
                UNIFIED_DIAGNOSTIC_ROUTE_REGISTRY
            )

            == UNIFIED_FINANCIAL_DIAGNOSTIC_IDS
        ),

        "combined_registry_alignment": (

            UNIFIED_ROUTE_REGISTRY

            == {

                **UNIFIED_REGISTERED_ROUTE_REGISTRY,

                **UNIFIED_DIAGNOSTIC_ROUTE_REGISTRY
            }
        ),

        "all_routes_valid": all(

            validate_unified_route_contract(
                route
            )["valid"]

            for route in
            UNIFIED_ROUTE_REGISTRY.values()
        )
    }

    return {

        "valid": all(checks.values()),

        "checks": checks,

        "expected_checksum":
            UNIFIED_ROUTE_REGISTRY_CHECKSUM,

        "actual_checksum":
            actual_checksum
    }

def verify_uniqueness_record_preservation(
    source_df,
    evaluated_df
):

    source_columns = source_df.columns

    restored_df = evaluated_df.select(

        *[
            uniqueness_column(column)

            for column in source_columns
        ]
    )

    missing_records = (

        source_df

        .exceptAll(restored_df)

        .count()
    )

    extra_records = (

        restored_df

        .exceptAll(source_df)

        .count()
    )

    return {

        "missing_records": missing_records,

        "extra_records": extra_records,

        "preserved": (

            missing_records == 0

            and extra_records == 0
        )
    }
