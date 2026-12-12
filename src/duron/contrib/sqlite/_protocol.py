from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from duron.contrib.sqlite.errors import FailureKind


@dataclass(frozen=True, slots=True)
class InboxMessage:
    id: str
    kind: str
    port: str
    payload: bytes


@dataclass(frozen=True, slots=True)
class ScheduledRun:
    id: str
    contract: bytes
    inputs: bytes
    state: str
    cancelled: bool
    error: str | None
    error_kind: FailureKind | None
    seed: str
