"""CommerceLake merge_pipeline."""


from .merge_exceptions import MergePipelineError
from .merge_registry import MERGE_POLICY_VERSION
from .merge_registry import SILVER_MERGE_EXECUTION_ORDER
from .merge_utils import execute_reconciled_entity_merge
from .merge_utils import prepare_delta_merge_plan
from .merge_utils import resolve_merge_target
from datetime import datetime
from datetime import timezone
from uuid import uuid4
import time


def build_silver_merge_pipeline_summary(
    pipeline_run_id,
    plans,
    entity_results,
    errors,
    started_at,
    started_timer,
    execute
):

    results = list(entity_results.values())

    failed_entities = len(errors)

    processed_entities = (
        len(results) + failed_entities
    )

    uncertain_entities = sum(

        bool(
            error.get("write_uncertain", False)
        )

        for error in errors

    )

    planned_source_records = sum(

        plan["metrics"]["classified_records"]

        for plan in plans.values()

    )

    summary = {

        "pipeline_run_id": pipeline_run_id,

        "pipeline_name": "silver_merge_pipeline",

        "merge_policy_version": MERGE_POLICY_VERSION,

        "execution_mode":

            "EXECUTE" if execute else "DRY_RUN",

        "started_at": started_at.isoformat(),

        "completed_at":
            datetime.now(timezone.utc).isoformat(),

        "planned_entities": len(plans),

        "processed_entities": processed_entities,

        "successful_entities": len(results),

        "failed_entities": failed_entities,

        "unprocessed_entities":

            len(plans) - processed_entities,

        "planned_source_records":
            planned_source_records,

        "successful_source_records":

            sum(
                r["source_records"]
                for r in results
            ),

        "planned_inserts":

            sum(
                p["metrics"]["insert_records"]
                for p in plans.values()
            ),

        "planned_updates":

            sum(
                p["metrics"]["update_records"]
                for p in plans.values()
            ),

        "planned_stale_skips":

            sum(
                p["metrics"]["stale_records"]
                for p in plans.values()
            ),

        "planned_unchanged_skips":

            sum(
                p["metrics"]["unchanged_records"]
                for p in plans.values()
            ),

        "planned_conflicts":

            sum(
                p["metrics"]["conflict_records"]
                for p in plans.values()
            ),

        "confirmed_inserted_records":

            sum(
                r["actual_inserted_records"]
                for r in results
            ),

        "confirmed_updated_records":

            sum(
                r["actual_updated_records"]
                for r in results
            ),

        "confirmed_deleted_records":

            sum(
                r["actual_deleted_records"]
                for r in results
            ),

        "successful_merge_statements":

            sum(
                r["merge_statements_executed"]
                for r in results
            ),

        "uncertain_write_entities":
            uncertain_entities,

        "total_reconciliation_checks":

            sum(
                r["total_reconciliation_checks"]
                for r in results
            ),

        "passed_reconciliation_checks":

            sum(
                r["passed_reconciliation_checks"]
                for r in results
            ),

        "duration_seconds":

            round(
                time.perf_counter() - started_timer,
                4
            ),

        "pipeline_status":

            determine_silver_merge_pipeline_status(
                entity_results,
                errors,
                execute
            )

    }

    return summary


def determine_silver_merge_pipeline_status(
    entity_results,
    errors,
    execute
):

    if errors:
        return "FAILED"

    if not entity_results:
        return "EMPTY_INPUT"

    if not execute:
        return "DRY_RUN"

    # Conflicts must take precedence over NO_CHANGES.

    if any(

        result["planned_conflicts"] > 0

        for result in entity_results.values()

    ):

        return "SUCCESS_WITH_CONFLICTS"

    if all(

        result["execution_status"] == "NO_CHANGES"

        for result in entity_results.values()

    ):

        return "NO_CHANGES"

    return "SUCCESS"


def prepare_silver_merge_pipeline(source_dfs):

    if not isinstance(source_dfs, dict):

        raise MergePipelineError(
            "Source DataFrames must be a dictionary"
        )

    if not source_dfs:

        raise MergePipelineError(
            "No source DataFrames supplied"
        )

    unknown_entities = (
        set(source_dfs)
        - set(SILVER_MERGE_EXECUTION_ORDER)
    )

    if unknown_entities:

        raise MergePipelineError(
            f"Unsupported entities: {unknown_entities}"
        )

    plans = {}

    for entity in SILVER_MERGE_EXECUTION_ORDER:

        if entity not in source_dfs:

            continue

        plans[entity] = prepare_delta_merge_plan(

            source_dfs[entity],

            entity

        )

    validate_merge_pipeline_plans(plans)

    return plans


def run_silver_merge_pipeline(
    plans,
    execute=False
):

    if not isinstance(execute, bool):

        raise TypeError(
            "execute must be a boolean"
        )

    pipeline_run_id = str(uuid4())

    started_at = datetime.now(timezone.utc)

    started_timer = time.perf_counter()

    execution_order = validate_merge_pipeline_plans(
        plans
    )

    entity_results = {}

    errors = []

    for entity in execution_order:

        plan = plans[entity]

        try:

            result = execute_reconciled_entity_merge(

                plan,

                execute=execute

            )

            entity_results[entity] = result

        except Exception as error:

            error_report = getattr(
                error,
                "report",
                None
            )

            error_report = (

                error_report

                if isinstance(error_report, dict)

                else {}

            )

            errors.append({

                "entity": entity,

                "execution_id":
                    plan["execution_id"],

                "target_table":
                    plan["target_table"],

                "error_type":
                    type(error).__name__,

                "error_message": str(error),

                "write_attempted":

                    error_report.get(
                        "write_attempted",
                        None if execute else False
                    ),

                "write_uncertain":

                    error_report.get(
                        "write_uncertain",
                        execute
                    ),

                "error_report": error_report

            })

            # Fail-fast: do not process subsequent entities.
            break

    summary = build_silver_merge_pipeline_summary(

        pipeline_run_id,

        plans,

        entity_results,

        errors,

        started_at,

        started_timer,

        execute

    )

    return {

        "pipeline_summary": summary,

        "entity_results": entity_results,

        "errors": errors,

        "execution_order": execution_order

    }


def validate_merge_pipeline_plans(plans):

    if not isinstance(plans, dict):

        raise MergePipelineError(
            "Execution plans must be a dictionary"
        )

    if not plans:

        raise MergePipelineError(
            "At least one execution plan is required"
        )

    unknown_entities = (
        set(plans) - set(SILVER_MERGE_EXECUTION_ORDER)
    )

    if unknown_entities:

        raise MergePipelineError(
            f"Unsupported entities: {unknown_entities}"
        )

    execution_ids = []

    required_fields = {

        "execution_id",
        "entity",
        "target_table",
        "target_table_id",
        "expected_target_version",
        "target_records_before",
        "source_df",
        "target_df_before",
        "classification",
        "metrics",
        "expressions"

    }

    for entity, plan in plans.items():

        if not isinstance(plan, dict):

            raise MergePipelineError(
                f"Invalid execution plan: {entity}"
            )

        missing_fields = required_fields - set(plan)

        if missing_fields:

            raise MergePipelineError(
                f"Missing plan fields: {missing_fields}"
            )

        if plan["entity"] != entity:

            raise MergePipelineError(
                f"Plan entity mismatch: {entity}"
            )

        resolve_merge_target(
            entity,
            plan["target_table"]
        )

        if not plan["classification"][
            "reconciliation"
        ]["is_reconciled"]:

            raise MergePipelineError(
                f"Unreconciled classification: {entity}"
            )

        if plan["metrics"]["unknown_records"] != 0:

            raise MergePipelineError(
                f"Unknown MERGE actions: {entity}"
            )

        execution_ids.append(plan["execution_id"])

    if len(execution_ids) != len(set(execution_ids)):

        raise MergePipelineError(
            "Duplicate execution identifiers"
        )

    return [

        entity

        for entity in SILVER_MERGE_EXECUTION_ORDER

        if entity in plans

    ]
