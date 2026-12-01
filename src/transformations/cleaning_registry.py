"""
CommerceLake versioned cleaning registry.

Loads verified cleaning configuration and exposes
reusable entity and column-level cleaning contracts.
"""

import json

from copy import deepcopy
from pathlib import Path

from src.transformations import schema_registry


PROJECT_ROOT = Path(__file__).resolve().parents[2]

CLEANING_REGISTRY_PATH = (
    PROJECT_ROOT
    / "docs"
    / "data_cleaning"
    / "cleaning_registry.json"
)

with CLEANING_REGISTRY_PATH.open(
    "r",
    encoding="utf-8"
) as registry_file:

    CLEANING_REGISTRY_ARTIFACT = json.load(registry_file)


PROJECT_NAME = CLEANING_REGISTRY_ARTIFACT["project"]

ENVIRONMENT = CLEANING_REGISTRY_ARTIFACT["environment"]

CLEANING_RULE_VERSION = (
    CLEANING_REGISTRY_ARTIFACT["cleaning_rule_version"]
)

SCHEMA_CONTRACT_VERSION = (
    CLEANING_REGISTRY_ARTIFACT["schema_contract_version"]
)

CLEANING_POLICY = (
    CLEANING_REGISTRY_ARTIFACT["cleaning_policy"]
)

SUPPORTED_CLEANING_OPERATIONS = set(
    CLEANING_REGISTRY_ARTIFACT["supported_operations"]
)

OPTIONAL_TEXT_MISSING_MARKERS = tuple(
    CLEANING_REGISTRY_ARTIFACT[
        "optional_text_missing_markers"
    ]
)

CANONICAL_CATEGORY_VALUES = {
    name: tuple(values)
    for name, values in
    CLEANING_REGISTRY_ARTIFACT[
        "canonical_category_values"
    ].items()
}

CATEGORY_ALIASES = (
    CLEANING_REGISTRY_ARTIFACT["category_aliases"]
)

ENTITY_CLEANING_RULES = (
    CLEANING_REGISTRY_ARTIFACT["entity_cleaning_rules"]
)

METADATA_COLUMNS = (
    CLEANING_REGISTRY_ARTIFACT["metadata_columns"]
)

CLEANING_REGISTRY = (
    CLEANING_REGISTRY_ARTIFACT["entities"]
)

ENTITIES = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments"
]

# Restore schema column order because JSON export
# uses sorted dictionary keys.

for entity in ENTITIES:

    column_rules = CLEANING_REGISTRY[entity]["column_rules"]

    schema_columns = schema_registry.get_silver_schema(
        entity
    ).fieldNames()

    if set(column_rules) != set(schema_columns):
        raise ValueError(
            f"Cleaning registry schema mismatch: {entity}"
        )

    CLEANING_REGISTRY[entity]["column_rules"] = {
        column: column_rules[column]
        for column in schema_columns
    }


def get_cleaning_contract(entity):
    """
    Retrieve an independent copy of the entity's
    cleaning configuration.
    """

    if not isinstance(entity, str):
        raise TypeError("Entity must be a string")

    if entity not in CLEANING_REGISTRY:
        raise ValueError(
            f"Unknown cleaning entity: {entity}"
        )

    return deepcopy(CLEANING_REGISTRY[entity])


def get_column_cleaning_rule(entity, column_name):
    """
    Retrieve the registered cleaning rule for
    a specific entity column.
    """

    contract = get_cleaning_contract(entity)

    rules = contract["column_rules"]

    if column_name not in rules:
        raise ValueError(
            f"Unknown cleaning column: "
            f"{entity}.{column_name}"
        )

    return deepcopy(rules[column_name])


def get_active_cleaning_columns(entity):
    """
    Return columns requiring active normalization.
    """

    contract = get_cleaning_contract(entity)

    return [
        column_name
        for column_name, rule
        in contract["column_rules"].items()
        if rule["operation"] != "PRESERVE"
    ]


def get_preserved_cleaning_columns(entity):
    """
    Return columns that must remain unchanged.
    """

    contract = get_cleaning_contract(entity)

    return [
        column_name
        for column_name, rule
        in contract["column_rules"].items()
        if rule["operation"] == "PRESERVE"
    ]
