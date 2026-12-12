"""Errors reported by the optional SQLite workflow host."""

from __future__ import annotations

from enum import StrEnum

from duron.errors import WorkflowError

__all__ = ("FailureKind", "RunFailedError", "SubmissionConflictError")


class FailureKind(StrEnum):
    """Why the SQLite scheduler stopped a job without a workflow outcome."""

    HISTORY_MISMATCH = "history_mismatch"
    INTERRUPTED_EFFECT = "interrupted_effect"
    CONTRACT_MISMATCH = "contract_mismatch"
    CORRUPT_HISTORY = "corrupt_history"
    UNAVAILABLE = "unavailable"
    INVALID = "invalid"
    INFRASTRUCTURE = "infrastructure"


class SubmissionConflictError(WorkflowError):
    """A run ID already identifies a different immutable invocation."""


class RunFailedError(WorkflowError):
    """No workflow outcome is available because the SQLite host stopped the run.

    ``kind`` classifies the failure. ``INFRASTRUCTURE`` means the retry budget
    was exhausted; ``INVALID`` means a deterministic input or codec failure.
    A blocked run may resume when its implementation becomes available, but an
    interrupted effect is never invoked again.
    """

    def __init__(self, message: str, kind: FailureKind) -> None:
        super().__init__(message)
        self.kind = kind
