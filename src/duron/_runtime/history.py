"""Runtime queries over authoritative history, indexed for SQLite hosts."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

from typing import TYPE_CHECKING
from typing_extensions import TypedDict

from duron._hints import JSONValue
from duron._history.encoding import decode_record, iter_entries
from duron._ref import Ref
from duron.errors import HistoryMismatchError
from duron.storage._sqlite import SQLiteStore

if TYPE_CHECKING:
    from duron._history.entries import Entry, PromiseCompleteEntry
    from duron.storage._protocol import Event, EventReader, TerminalState


async def read_outcome(
    store: EventReader, run_id: str, *, promise_id: str | None = None
) -> PromiseCompleteEntry | None:
    if promise_id is None:
        header = await read_header(store, run_id=run_id)
        if header is None:
            return None
        promise_id = header["id"]
    return first_outcome(await entries(store, run_id, "promise.complete", promise_id))


def first_outcome(records: list[tuple[int, Entry]]) -> PromiseCompleteEntry | None:
    for _offset, entry in records:
        if entry["type"] == "promise.complete":
            return entry
    return None


async def entries(
    reader: EventReader, run_id: str, kind: str, key: str | None = None
) -> list[tuple[int, Entry]]:
    if isinstance(reader, SQLiteStore):
        return [
            (offset, decode_record(event, offset))
            for offset, event in await reader.read_by_type(run_id, kind, key)
        ]
    return [
        (offset, entry)
        async for offset, entry in iter_entries(reader, run_id)
        if entry["type"] == kind and (key is None or entry_key(entry) == key)
    ]


def entry_key(entry: Entry) -> object:
    if entry["type"] == "stream.create":
        return entry.get("name")
    if entry["type"] == "promise.complete":
        return entry["promise_id"]
    if entry["type"] == "input.accept":
        return entry["port"]
    return None


class InitParams(TypedDict, closed=True):
    args: list[JSONValue]
    kwargs: dict[str, JSONValue]
    id: str
    ref: Ref


async def read_header(backend: EventReader, *, run_id: str) -> InitParams | None:
    """Read the selected run's persisted header, or ``None`` if it has no history.

    The header is the first ``promise.create`` entry. Runtime framing uses fixed
    JSON; only application arguments use the workflow codec.

    Returns:
        The decoded header, or ``None`` when the selected log is empty.

    """
    page = await backend.read(run_id, limit=1)
    return decode_header(*page[0]) if page else None


def decode_header(offset: int, record: Event) -> InitParams:
    entry = decode_record(record, offset)
    if entry["type"] != "promise.create":
        msg = "persisted run is missing its creation header"
        raise HistoryMismatchError(msg)
    args, kwargs, ref = entry.get("args"), entry.get("kwargs"), entry.get("ref")
    if args is None or kwargs is None or ref is None:
        msg = "persisted run header is malformed"
        raise HistoryMismatchError(msg)
    return {"args": args, "kwargs": kwargs, "id": entry["id"], "ref": ref}


def outcome_state(outcome: PromiseCompleteEntry) -> TerminalState:
    if "error" in outcome:
        return "cancelled" if outcome["error"].get("cancelled") else "failed"
    return "succeeded"
