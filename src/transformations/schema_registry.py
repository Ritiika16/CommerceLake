
"""
CommerceLake centralized schema registry.

Loads versioned schema contracts from a static JSON artifact.

The registry does not infer schemas from live Bronze tables,
preventing unexpected schema changes from being silently accepted.
"""

import hashlib
import json

from copy import deepcopy
from pathlib import Path

from pyspark.sql import types as T


# =========================================================
# REGISTRY CONFIGURATION
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_REGISTRY_PATH = (
    PROJECT_ROOT
    / "docs"
    / "schema_enforcement"
    / "schema_registry.json"
)

SUPPORTED_CONTRACT_VERSION = "1.0.0"

EXPECTED_ENTITIES = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
)

EXPECTED_METADATA_COLUMNS = [
    "_ingestion_timestamp",
    "_source_file",
    "_batch_id",
    "_pipeline_run_id",
    "_record_hash",
]


# =========================================================
# SCHEMA FINGERPRINT
# =========================================================

def generate_schema_fingerprint(schema):
    """Generate a deterministic SHA-256 schema fingerprint."""

    if not isinstance(schema, T.StructType):
        raise TypeError("Expected a Spark StructType schema")

    canonical_schema = json.dumps(
        schema.jsonValue(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )

    return hashlib.sha256(
        canonical_schema.encode("utf-8")
    ).hexdigest()


# =========================================================
# DATA TYPE RECONSTRUCTION
# =========================================================

def restore_data_type(data_type_json):
    """Reconstruct a Spark data type from its JSON representation."""

    wrapper_schema = {
        "type": "struct",
        "fields": [
            {
                "name": "value",
                "type": data_type_json,
                "nullable": True,
                "metadata": {},
            }
        ],
    }

    return T.StructType.fromJson(
        wrapper_schema
    ).fields[0].dataType


# =========================================================
# REGISTRY VALIDATION
# =========================================================

def validate_registry_document(document):
    """Validate the exported registry document."""

    if document.get("project") != "CommerceLake":
        raise ValueError("Unexpected registry project")

    if (
        document.get("contract_version")
        != SUPPORTED_CONTRACT_VERSION
    ):
        raise ValueError("Unsupported schema contract version")

    entities = document.get("entities", {})

    if set(entities) != set(EXPECTED_ENTITIES):
        raise ValueError("Unexpected registry entity definitions")

    policy = document.get("schema_policy", {})

    if policy.get("automatic_schema_evolution") is not False:
        raise ValueError("Automatic schema evolution must be disabled")

    if policy.get("schema_inference") is not False:
        raise ValueError("Schema inference must be disabled")

    return True


# =========================================================
# CONTRACT RECONSTRUCTION
# =========================================================

def restore_schema_contract(entity, exported_contract, policy):
    """Restore one entity contract from the JSON artifact."""

    bronze_schema = T.StructType.fromJson(
        exported_contract["bronze_schema"]
    )

    business_schema = T.StructType.fromJson(
        exported_contract["business_schema"]
    )

    silver_schema = T.StructType.fromJson(
        exported_contract["silver_schema"]
    )

    conversion_columns = {
        column_name: restore_data_type(data_type)
        for column_name, data_type in
        exported_contract["conversion_columns"].items()
    }

    contract = {
        "entity": entity,
        "contract_version": exported_contract["contract_version"],
        "source_table": exported_contract["source_table"],
        "target_table": exported_contract["target_table"],
        "quarantine_table": exported_contract["quarantine_table"],
        "primary_keys": exported_contract["primary_keys"],
        "foreign_keys": exported_contract["foreign_keys"],
        "required_columns": exported_contract["required_columns"],
        "optional_columns": exported_contract["optional_columns"],
        "metadata_columns": exported_contract["metadata_columns"],
        "bronze_schema": bronze_schema,
        "business_schema": business_schema,
        "source_schema": business_schema,
        "target_schema": silver_schema,
        "conversion_columns": conversion_columns,
        "schema_policy": deepcopy(policy),
    }

    validate_restored_contract(
        contract,
        exported_contract,
    )

    return contract


def validate_restored_contract(contract, exported_contract):
    """Validate reconstructed schema definitions and relationships."""

    entity = contract["entity"]

    bronze_schema = contract["bronze_schema"]
    business_schema = contract["business_schema"]
    silver_schema = contract["target_schema"]

    bronze_columns = bronze_schema.fieldNames()
    business_columns = business_schema.fieldNames()
    silver_columns = silver_schema.fieldNames()

    required_columns = contract["required_columns"]
    optional_columns = contract["optional_columns"]

    if exported_contract["entity"] != entity:
        raise ValueError(f"{entity}: entity name mismatch")

    if contract["contract_version"] != SUPPORTED_CONTRACT_VERSION:
        raise ValueError(f"{entity}: contract version mismatch")

    if contract["metadata_columns"] != EXPECTED_METADATA_COLUMNS:
        raise ValueError(f"{entity}: metadata contract mismatch")

    if silver_columns != business_columns + EXPECTED_METADATA_COLUMNS:
        raise ValueError(f"{entity}: Silver column order mismatch")

    if set(bronze_columns) != set(silver_columns):
        raise ValueError(f"{entity}: Bronze/Silver column mismatch")

    if len(silver_columns) != len(set(silver_columns)):
        raise ValueError(f"{entity}: duplicate target columns")

    if set(required_columns) & set(optional_columns):
        raise ValueError(f"{entity}: overlapping nullability rules")

    if set(required_columns) | set(optional_columns) != set(silver_columns):
        raise ValueError(f"{entity}: incomplete column classification")

    expected_required = [
        field.name
        for field in silver_schema.fields
        if not field.nullable
    ]

    expected_optional = [
        field.name
        for field in silver_schema.fields
        if field.nullable
    ]

    if required_columns != expected_required:
        raise ValueError(f"{entity}: required column mismatch")

    if optional_columns != expected_optional:
        raise ValueError(f"{entity}: optional column mismatch")

    for primary_key in contract["primary_keys"]:

        if primary_key not in required_columns:
            raise ValueError(f"{entity}: invalid primary key")

    for column_name, data_type in (
        contract["conversion_columns"].items()
    ):

        if column_name not in business_columns:
            raise ValueError(f"{entity}: invalid conversion column")

        if business_schema[column_name].dataType != data_type:
            raise ValueError(f"{entity}: conversion type mismatch")

    actual_bronze_fingerprint = generate_schema_fingerprint(
        bronze_schema
    )

    actual_silver_fingerprint = generate_schema_fingerprint(
        silver_schema
    )

    if (
        actual_bronze_fingerprint
        != exported_contract["bronze_schema_fingerprint"]
    ):
        raise ValueError(f"{entity}: Bronze fingerprint mismatch")

    if (
        actual_silver_fingerprint
        != exported_contract["silver_schema_fingerprint"]
    ):
        raise ValueError(f"{entity}: Silver fingerprint mismatch")

    return True


# =========================================================
# LOAD CENTRALIZED REGISTRY
# =========================================================

def load_schema_registry(registry_path=None):
    """Load and validate all versioned schema contracts."""

    path = (
        Path(registry_path)
        if registry_path is not None
        else DEFAULT_REGISTRY_PATH
    )

    if not path.is_file():
        raise FileNotFoundError(
            f"Schema registry artifact not found: {path}"
        )

    with path.open("r", encoding="utf-8") as file:
        document = json.load(file)

    validate_registry_document(document)

    registry = {}

    for entity in EXPECTED_ENTITIES:

        registry[entity] = restore_schema_contract(
            entity,
            document["entities"][entity],
            document["schema_policy"],
        )

    # Validate cross-entity foreign key references.

    for entity, contract in registry.items():

        for relationship in contract["foreign_keys"]:

            column = relationship["column"]
            reference_entity = relationship["reference_entity"]
            reference_column = relationship["reference_column"]

            if reference_entity not in registry:
                raise ValueError(
                    f"{entity}: unknown foreign key entity"
                )

            if column not in contract["business_schema"].fieldNames():
                raise ValueError(
                    f"{entity}: unknown foreign key column"
                )

            if reference_column not in (
                registry[reference_entity]["primary_keys"]
            ):
                raise ValueError(
                    f"{entity}: invalid foreign key reference"
                )

            source_type = (
                contract["business_schema"][column].dataType
            )

            reference_type = (
                registry[reference_entity]["business_schema"]
                [reference_column].dataType
            )

            if source_type != reference_type:
                raise ValueError(
                    f"{entity}: foreign key type mismatch"
                )

    return registry


# =========================================================
# MODULE REGISTRY INITIALIZATION
# =========================================================

SCHEMA_REGISTRY = load_schema_registry()

SCHEMA_CONTRACT_VERSION = SUPPORTED_CONTRACT_VERSION

SILVER_SCHEMA_POLICY = deepcopy(
    SCHEMA_REGISTRY["customers"]["schema_policy"]
)

METADATA_COLUMNS = EXPECTED_METADATA_COLUMNS.copy()


# =========================================================
# PUBLIC REGISTRY ACCESS FUNCTIONS
# =========================================================

def get_registered_entities():
    return list(SCHEMA_REGISTRY.keys())


def get_schema_contract(entity):

    if not isinstance(entity, str):
        raise TypeError("Entity name must be a string")

    if entity not in SCHEMA_REGISTRY:
        raise ValueError(f"Unknown schema entity: {entity}")

    return deepcopy(SCHEMA_REGISTRY[entity])


def get_bronze_schema(entity):
    return get_schema_contract(entity)["bronze_schema"]


def get_business_schema(entity):
    return get_schema_contract(entity)["business_schema"]


def get_silver_schema(entity):
    return get_schema_contract(entity)["target_schema"]


def get_required_columns(entity):
    return get_schema_contract(entity)["required_columns"]


def get_optional_columns(entity):
    return get_schema_contract(entity)["optional_columns"]


def get_conversion_columns(entity):
    return get_schema_contract(entity)["conversion_columns"]


def get_primary_keys(entity):
    return get_schema_contract(entity)["primary_keys"]


def get_foreign_keys(entity):
    return get_schema_contract(entity)["foreign_keys"]


def get_schema_contract_version(entity):
    return get_schema_contract(entity)["contract_version"]


# =========================================================
# SCHEMA INVENTORY
# =========================================================

def generate_entity_schema_inventory(entity):

    contract = get_schema_contract(entity)

    return {
        "entity": entity,
        "contract_version": contract["contract_version"],
        "source_table": contract["source_table"],
        "target_table": contract["target_table"],
        "quarantine_table": contract["quarantine_table"],
        "business_columns": len(
            contract["business_schema"].fields
        ),
        "metadata_columns": len(
            contract["metadata_columns"]
        ),
        "total_columns": len(
            contract["target_schema"].fields
        ),
        "required_columns": len(
            contract["required_columns"]
        ),
        "optional_columns": len(
            contract["optional_columns"]
        ),
        "conversion_columns": len(
            contract["conversion_columns"]
        ),
        "primary_keys": len(
            contract["primary_keys"]
        ),
        "foreign_keys": len(
            contract["foreign_keys"]
        ),
        "bronze_schema_fingerprint":
            generate_schema_fingerprint(
                contract["bronze_schema"]
            ),
        "silver_schema_fingerprint":
            generate_schema_fingerprint(
                contract["target_schema"]
            ),
    }


def generate_schema_registry_inventory():

    return {
        entity: generate_entity_schema_inventory(entity)
        for entity in get_registered_entities()
    }
