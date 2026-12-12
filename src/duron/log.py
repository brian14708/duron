"""Canonical durable log entries and storage contracts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING
from typing_extensions import Protocol

from duron._history.encoding import decode_log_entry, encode_log_entry, entry_stream_id
from duron._history.entries import LogEntry

if TYPE_CHECKING:
    from collections.abc import Sequence


@dataclass(frozen=True, slots=True)
class ClaimToken:
    """Fencing token for one active writer of a run log."""

    value: bytes


class LogReader(Protocol):
    async def read_entry(
        self, run_id: str, entry_id: str
    ) -> tuple[int, LogEntry] | None: ...

    async def read(
        self,
        run_id: str,
        *,
        after: int | None = None,
        limit: int = 1024,
        stream_id: str | None = None,
    ) -> Sequence[tuple[int, LogEntry]]: ...


class LogStore(LogReader, Protocol):
    """Append-only storage for canonical typed log entries."""

    async def claim(self, run_id: str) -> ClaimToken:
        """Acquire exclusive write ownership until release or store closure."""
        ...

    async def create(self, run_id: str, entry: LogEntry) -> bool:
        """Create a log with its initial entry if the log does not exist."""
        ...

    async def release(self, run_id: str, token: ClaimToken) -> None: ...

    async def append(
        self, run_id: str, token: ClaimToken, entries: Sequence[LogEntry]
    ) -> Sequence[int]:
        """Atomically append entries or return offsets for an identical-ID retry.

        All IDs in a batch must be new or all must already exist. Entries with
        duplicate IDs in a batch and partial retries are rejected.
        """
        ...


def validate_id(value: object, name: str) -> str:
    """Require a nonempty UTF-8 string identifier.

    Returns:
        The validated value.

    Raises:
        ValueError: If the value is empty, malformed, or not a string.

    """
    if not isinstance(value, str) or not value:
        msg = f"{name} must be a nonempty string"
        raise ValueError(msg)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as error:
        msg = f"{name} must be valid UTF-8 text"
        raise ValueError(msg) from error
    return value


__all__ = (
    "ClaimToken",
    "LogEntry",
    "LogReader",
    "LogStore",
    "decode_log_entry",
    "encode_log_entry",
    "entry_stream_id",
)
