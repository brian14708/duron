"""Runtime queries over authoritative run logs."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

from typing import TYPE_CHECKING
from typing_extensions import TypedDict

from duron._hints import JSONValue
from duron._history.encoding import iter_entries
from duron._ref import Ref
from duron.errors import HistoryMismatchError

if TYPE_CHECKING:
    from collections.abc import Sequence

    from duron._history.entries import LogEntry, PromiseCompleteEntry
    from duron.log import LogReader


async def read_outcome(
    store: LogReader, run_id: str, *, promise_id: str | None = None
) -> PromiseCompleteEntry | None:
    if promise_id is None:
        header = await read_header(store, run_id=run_id)
        if header is None:
            return None
        promise_id = header["id"]
    async for _offset, entry in iter_entries(store, run_id):
        if entry["type"] == "promise.complete" and entry["promise_id"] == promise_id:
            return entry
    return None


def first_outcome(
    records: Sequence[tuple[int, LogEntry]],
) -> PromiseCompleteEntry | None:
    for _offset, entry in records:
        if entry["type"] == "promise.complete":
            return entry
    return None


class InitParams(TypedDict, closed=True):
    args: list[JSONValue]
    kwargs: dict[str, JSONValue]
    id: str
    ref: Ref
    contract: JSONValue


async def read_header(backend: LogReader, *, run_id: str) -> InitParams | None:
    """Read the selected run's persisted header, or ``None`` if it has no history.

    The header is the first ``promise.create`` entry. Runtime framing uses fixed
    JSON; only application arguments use the workflow codec.

    Returns:
        The decoded header, or ``None`` when the selected log is empty.

    """
    page = await backend.read(run_id, limit=1)
    return decode_header(page[0][1]) if page else None


def decode_header(entry: LogEntry) -> InitParams:
    if entry["type"] != "promise.create":
        msg = "persisted run is missing its creation header"
        raise HistoryMismatchError(msg)
    args, kwargs, ref = entry.get("args"), entry.get("kwargs"), entry.get("ref")
    if args is None or kwargs is None or ref is None:
        msg = "persisted run header is malformed"
        raise HistoryMismatchError(msg)
    contract = entry.get("contract")
    if contract is None:
        msg = "persisted workflow header is missing its contract"
        raise HistoryMismatchError(msg)
    return {
        "args": args,
        "kwargs": kwargs,
        "id": entry["id"],
        "ref": ref,
        "contract": contract,
    }
