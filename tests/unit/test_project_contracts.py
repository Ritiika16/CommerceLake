import ast
import json
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]

ENTITIES = {
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
}

pytestmark = pytest.mark.unit


def load_json(relative_path):
    path = ROOT / relative_path

    assert path.is_file(), f"Missing file: {relative_path}"

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


# ============================================================
# 1. SOURCE CODE INTEGRITY
# ============================================================

SOURCE_FILES = sorted(
    (ROOT / "src").rglob("*.py")
)


@pytest.mark.parametrize(
    "path",
    SOURCE_FILES,
    ids=[str(p.relative_to(ROOT)) for p in SOURCE_FILES],
)
def test_python_source_syntax(path):

    source = path.read_text(encoding="utf-8-sig")

    ast.parse(source, filename=str(path))

    compile(source, str(path), "exec")


def test_source_modules_available():

    assert len(SOURCE_FILES) > 0


@pytest.mark.parametrize(
    "entity",
    sorted(ENTITIES),
)
def test_source_generator_exists(entity):

    path = (
        ROOT
        / "src"
        / "generators"
        / f"generate_{entity}.py"
    )

    assert path.is_file()


# ============================================================
# 2. CONFIGURATION AND EVIDENCE INTEGRITY
# ============================================================

JSON_FILES = sorted(
    list((ROOT / "config").rglob("*.json"))
    + list((ROOT / "evidence").rglob("*.json"))
)


@pytest.mark.parametrize(
    "path",
    JSON_FILES,
    ids=[str(p.relative_to(ROOT)) for p in JSON_FILES],
)
def test_json_document_valid(path):

    document = json.loads(
        path.read_text(encoding="utf-8-sig")
    )

    assert isinstance(document, (dict, list))

    assert len(document) > 0


def test_gold_model_contract_available():

    contract = load_json(
        "config/gold_model_contract.json"
    )

    assert isinstance(contract, dict)

    assert contract


# ============================================================
# 3. ORCHESTRATION CONTRACT
# ============================================================

@pytest.fixture(scope="module")
def orchestration_report():

    return load_json(
        "evidence/step20/job_orchestration_report.json"
    )


def test_orchestration_task_count(orchestration_report):

    tasks = orchestration_report[
        "job_definition"
    ]["tasks"]

    assert len(tasks) == 5

    assert len({
        task["task_key"]
        for task in tasks
    }) == 5


def test_orchestration_dependency_graph(
    orchestration_report,
):

    tasks = orchestration_report[
        "job_definition"
    ]["tasks"]

    graph = {
        task["task_key"]: set(task["depends_on"])
        for task in tasks
    }

    expected = {
        "bronze_ingestion": set(),
        "silver_transformation": {
            "bronze_ingestion"
        },
        "gold_dimensions": {
            "silver_transformation"
        },
        "gold_facts": {
            "silver_transformation",
            "gold_dimensions",
        },
        "gold_analytics": {
            "gold_facts"
        },
    }

    assert graph == expected


def test_orchestration_retry_policy(
    orchestration_report,
):

    definition = orchestration_report[
        "job_definition"
    ]

    assert definition["max_concurrent_runs"] == 1

    assert definition["schedule_enabled"] is False

    for task in definition["tasks"]:

        assert task["max_retries"] == 1

        assert (
            task["min_retry_interval_millis"]
            == 10000
        )

        assert task["timeout_seconds"] == 600


def test_automatic_recovery_evidence(
    orchestration_report,
):

    execution = orchestration_report[
        "first_execution"
    ]

    assert execution["result"] == "SUCCESS"

    checkpoints = execution["checkpoints"]

    assert len(checkpoints) == 5

    for stage, checkpoint in checkpoints.items():

        assert (
            checkpoint["checkpoint_status"]
            == "COMPLETED"
        )

        assert checkpoint["write_uncertain"] is False

        expected_attempts = (
            2 if stage == "GOLD_DIMENSIONS" else 1
        )

        assert (
            checkpoint["attempt_number"]
            == expected_attempts
        )

        assert checkpoint["output_records"] == 10


def test_replay_task_decisions(
    orchestration_report,
):

    replay = orchestration_report[
        "replay_execution"
    ]

    assert replay["result"] == "SUCCESS"

    assert len(replay["task_results"]) == 5

    for task in replay["task_results"]:

        assert task["action"] == "SKIP_COMPLETED"

        assert task["records"] == 10


def test_replay_delta_state_preserved(
    orchestration_report,
):

    replay = orchestration_report[
        "replay_execution"
    ]

    before = replay["before_states"]

    after = replay["after_states"]

    assert len(before) == 6

    assert before == after


def test_permanent_table_protection(
    orchestration_report,
):

    protection = orchestration_report[
        "permanent_table_protection"
    ]

    expected_tables = set(
        protection["baseline"]
    )

    assert len(expected_tables) == 30

    for phase in [
        "first_run",
        "replay",
        "after_cleanup",
    ]:

        results = protection[phase]

        assert set(results) == expected_tables

        assert all(
            result is True
            for result in results.values()
        )


def test_isolated_environment_cleanup(
    orchestration_report,
):

    cleanup = orchestration_report["cleanup"]

    assert cleanup["status"] == "COMPLETED"

    assert cleanup["temporary_job_removed"] is True

    removed = cleanup["removed_tables"]

    assert len(removed) == 6

    assert len(set(removed)) == 6

    protected = set(
        orchestration_report[
            "permanent_table_protection"
        ]["baseline"]
    )

    assert set(removed).isdisjoint(protected)


def test_production_execution_disabled(
    orchestration_report,
):

    summary = orchestration_report["summary"]

    assert summary["production_writes"] == 0

    assert (
        summary["production_execution_enabled"]
        is False
    )


# ============================================================
# 4. ORCHESTRATION METRIC RECONCILIATION
# ============================================================

def test_checkpoint_attempt_reconciliation(
    orchestration_report,
):

    summary = orchestration_report["summary"]

    checkpoints = orchestration_report[
        "first_execution"
    ]["checkpoints"]

    actual_attempts = sum(
        checkpoint["attempt_number"]
        for checkpoint in checkpoints.values()
    )

    assert (
        actual_attempts
        == summary["total_checkpoint_attempts"]
        == 6
    )


def test_target_record_reconciliation(
    orchestration_report,
):

    summary = orchestration_report["summary"]

    targets = orchestration_report[
        "first_execution"
    ]["target_states"]

    actual_records = sum(
        target["records"]
        for target in targets.values()
    )

    assert (
        actual_records
        == summary["synthetic_target_records"]
        == 50
    )


def test_replay_transaction_reconciliation(
    orchestration_report,
):

    replay = orchestration_report[
        "replay_execution"
    ]

    before = replay["before_states"]

    after = replay["after_states"]

    transactions = sum(
        after[name]["delta_version"]
        - before[name]["delta_version"]
        for name in before
    )

    assert transactions == 0

    assert transactions == orchestration_report[
        "summary"
    ]["replay_new_delta_transactions"]