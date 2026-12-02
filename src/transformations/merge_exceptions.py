"""
CommerceLake Silver pipeline exception definitions.
"""


class DeduplicationInputError(ValueError):

    def __init__(self, message, report=None):

        super().__init__(message)

        self.report = report or {}

class DeduplicationReconciliationError(RuntimeError):

    def __init__(self, message, report):

        super().__init__(message)

        self.report = report

class MergeExecutionError(RuntimeError):

    def __init__(self, message, report=None):

        super().__init__(message)
        self.report = report

class MergePipelineError(RuntimeError):

    def __init__(self, message, report=None):

        super().__init__(message)
        self.report = report

class MergeReconciliationError(RuntimeError):

    def __init__(self, message, report=None):

        super().__init__(message)

        self.report = report

class MergeValidationError(ValueError):

    def __init__(self, message, report=None):

        super().__init__(message)

        self.report = report
