"""CommerceLake data quality exception hierarchy."""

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

class DatasetUniquenessError(ValueError):
    pass

class FinancialCalculationError(ValueError):

    def __init__(self, message, report=None):

        super().__init__(message)

        self.report = report or {}

class FinancialDispatchError(ValueError):

    def __init__(self, message, report=None):

        super().__init__(message)
        self.report = report or {}

class FinancialReconciliationError(ValueError):

    def __init__(self, message, report=None):

        super().__init__(message)
        self.report = report or {}

class FinancialRegressionError(RuntimeError):

    def __init__(self, message, report=None):

        super().__init__(message)
        self.report = report or {}

class PaymentBusinessConsistencyError(ValueError):

    def __init__(self, message, report=None):

        super().__init__(message)
        self.report = report or {}

class PaymentContractAlignmentError(ValueError):

    def __init__(self, message, report=None):

        super().__init__(message)

        self.report = report or {}

class QualityContextError(ValueError):

    def __init__(self, message, report=None):
        super().__init__(message)
        self.report = report or {}

class QualityContractError(ValueError):

    def __init__(self, message, errors=None):

        super().__init__(message)

        self.errors = errors or []

class QualityEvaluationError(RuntimeError):

    def __init__(self, message, report=None):
        super().__init__(message)
        self.report = report or {}

class QualityGateError(RuntimeError):
    pass

class QuarantineCrossTableError(RuntimeError):
    pass

class QuarantineDeltaPersistenceError(RuntimeError):
    pass

class QuarantineInfrastructureError(RuntimeError):
    pass

class QuarantinePersistenceError(RuntimeError):
    pass

class QuarantinePhysicalSchemaError(ValueError):
    pass

class QuarantinePreparationError(ValueError):
    pass

class QuarantineReprocessingError(RuntimeError):
    pass

class QuarantineTableCreationError(RuntimeError):
    pass

class QuarantineWritePlanningError(ValueError):
    pass

class RelationshipContextError(ValueError):

    def __init__(self, message, errors=None):

        super().__init__(message)

        self.errors = errors or []

class RelationshipContractError(ValueError):

    def __init__(self, message, errors=None):

        super().__init__(message)

        self.errors = errors or []

class RelationshipEvaluationError(RuntimeError):

    def __init__(self, message, report=None):

        super().__init__(message)

        self.report = report or {}

class UnifiedEngineError(RuntimeError):
    pass

class UnifiedPlannerError(ValueError):
    pass

class UnifiedQualityError(RuntimeError):

    def __init__(self, message, report=None):

        super().__init__(message)

        self.report = report or {}

class DatasetSchemaError(UnifiedQualityError):
    pass

class DatasetUniquenessContextError(
    DatasetUniquenessError
):
    pass

class DatasetUniquenessContractError(
    DatasetUniquenessError
):
    pass

class ForeignKeyEvaluationError(
    RelationshipEvaluationError
):
    pass

class ParentKeyIntegrityError(RelationshipEvaluationError):

    pass

class QualityDispatchError(QualityEvaluationError):

    pass

class QualityGateAuthorizationError(QualityGateError):
    pass

class QualityGateContractError(QualityGateError):
    pass

class QualityGateDecisionError(QualityGateError):
    pass

class QualityGateRoutingError(QualityGateError):
    pass

class QuarantineAuthorizationError(
    QuarantinePersistenceError
):
    pass

class QuarantineCorrectionConflictError(
    QuarantineReprocessingError
):
    pass

class UnifiedAdapterError(UnifiedEngineError):
    pass

class UnifiedContextError(UnifiedQualityError):
    pass

class UnifiedCoverageError(UnifiedEngineError):
    pass

class UnifiedRoutingError(UnifiedQualityError):
    pass

class CrossEntityDispatchError(
    ForeignKeyEvaluationError
):
    pass

class DatasetSchemaContextError(DatasetSchemaError):
    pass

class DatasetSchemaContractError(DatasetSchemaError):
    pass

class EffectiveParentStateError(
    ForeignKeyEvaluationError
):
    pass

class ForeignKeyInputError(
    ForeignKeyEvaluationError
):
    pass

__all__ = ['CrossEntityDispatchError', 'DatasetSchemaContextError', 'DatasetSchemaContractError', 'DatasetSchemaError', 'DatasetUniquenessContextError', 'DatasetUniquenessContractError', 'DatasetUniquenessError', 'EffectiveParentStateError', 'FinancialCalculationError', 'FinancialDispatchError', 'FinancialReconciliationError', 'FinancialRegressionError', 'ForeignKeyEvaluationError', 'ForeignKeyInputError', 'ParentKeyIntegrityError', 'PaymentBusinessConsistencyError', 'PaymentContractAlignmentError', 'QualityContextError', 'QualityContractError', 'QualityDispatchError', 'QualityEvaluationError', 'QualityGateAuthorizationError', 'QualityGateContractError', 'QualityGateDecisionError', 'QualityGateError', 'QualityGateRoutingError', 'QuarantineAuthorizationError', 'QuarantineCorrectionConflictError', 'QuarantineCrossTableError', 'QuarantineDeltaPersistenceError', 'QuarantineInfrastructureError', 'QuarantinePersistenceError', 'QuarantinePhysicalSchemaError', 'QuarantinePreparationError', 'QuarantineReprocessingError', 'QuarantineTableCreationError', 'QuarantineWritePlanningError', 'RelationshipContextError', 'RelationshipContractError', 'RelationshipEvaluationError', 'UnifiedAdapterError', 'UnifiedContextError', 'UnifiedCoverageError', 'UnifiedEngineError', 'UnifiedPlannerError', 'UnifiedQualityError', 'UnifiedRoutingError']
