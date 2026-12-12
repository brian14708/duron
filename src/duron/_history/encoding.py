# pyright: reportPrivateUsage=false

from __future__ import annotations

import binascii
import json
import os
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from duron._hints import JSONValue
    from duron._history.entries import LogEntry
    from duron.log import LogReader

from duron._execution.models import canonical_json
from duron._history.entries import CorruptLogError
from duron.codec import _is_json_value

_BASE_FIELDS = {"id", "ts", "source", "type"}
_ENTRY_FIELDS = {
    "promise.create": (set[str](), {"ref", "contract", "args", "kwargs"}),
    "promise.complete": ({"promise_id"}, {"result", "error"}),
    "stream.create": (set[str](), {"name", "owned"}),
    "stream.emit": ({"stream_id", "value"}, set[str]()),
    "stream.complete": ({"stream_id"}, set[str]()),
    "input.accept": ({"port", "closed"}, {"value"}),
    "barrier": (set[str](), set[str]()),
}


def _valid_ref(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    fields = cast("dict[str, object]", value)
    return set(fields) == {"name"} and isinstance(fields["name"], str)


def _valid_error(value: object) -> bool:
    while isinstance(value, dict):
        fields = cast("dict[str, object]", value)
        if (
            not set(fields).issubset({
                "type",
                "message",
                "details",
                "cancelled",
                "cause",
            })
            or not isinstance(fields.get("type"), str)
            or not isinstance(fields.get("message"), str)
            or ("cancelled" in fields and fields["cancelled"] is not True)
        ):
            return False
        if "details" in fields and not _is_json_value(fields["details"]):
            return False
        if "cause" not in fields:
            return True
        value = fields["cause"]
    return False


def _valid_entry(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    fields = cast("dict[str, object]", value)
    kind = fields.get("type")
    if (
        not isinstance(kind, str)
        or kind not in _ENTRY_FIELDS
        or not isinstance(fields.get("id"), str)
        or not fields["id"]
        or type(fields.get("ts")) is not int
        or not isinstance(fields.get("source"), str)
        or fields.get("source") not in {"task", "effect"}
    ):
        return False
    required, optional = _ENTRY_FIELDS[kind]
    if not (required <= fields.keys() <= (_BASE_FIELDS | required | optional)):
        return False
    for key in ("promise_id", "stream_id", "port", "name"):
        if key in fields and not isinstance(fields[key], str):
            return False
    if kind == "input.accept" and (
        type(fields["closed"]) is not bool
        or (not fields["closed"] and "value" not in fields)
        or (fields["closed"] and "value" in fields)
    ):
        return False
    if kind == "promise.complete" and (("result" in fields) == ("error" in fields)):
        return False
    for key, expected in (
        ("args", list),
        ("kwargs", dict),
        ("contract", dict),
        ("error", dict),
    ):
        if key in fields and (
            not isinstance(fields[key], expected) or not _is_json_value(fields[key])
        ):
            return False
    for key in ("owned", "result", "value"):
        if key in fields and not _is_json_value(fields[key]):
            return False
    if "ref" in fields and not _valid_ref(fields["ref"]):
        return False
    if "error" in fields and not _valid_error(fields["error"]):
        return False
    if (
        kind == "promise.create"
        and fields.get("source") == "effect"
        and "args" in fields
        and "contract" not in fields
    ):
        return False
    return ("args" in fields) == ("kwargs" in fields)


def encode_log_entry(entry: LogEntry) -> bytes:
    """Encode one typed log entry in the canonical UTF-8 JSON format.

    Returns:
        Compact, sorted-key JSON bytes.

    Raises:
        CorruptLogError: If the entry cannot be encoded.

    """
    if not _valid_entry(entry):
        raise CorruptLogError(0, "invalid log entry fields")
    try:
        return canonical_json(cast("JSONValue", entry))
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise CorruptLogError(0, str(exc)) from exc


def decode_log_entry(payload: bytes, offset: int = 0) -> LogEntry:
    """Decode and validate one canonical log entry.

    Returns:
        The decoded typed log entry.

    Raises:
        CorruptLogError: If the payload or stored identity is invalid.

    """
    try:
        value: object = json.loads(payload.decode("utf-8"))
    except (UnicodeError, ValueError, TypeError, RecursionError) as exc:
        raise CorruptLogError(offset, f"invalid history payload: {exc}") from exc
    if not _valid_entry(value):
        raise CorruptLogError(offset, "invalid history entry fields")
    entry = cast("LogEntry", value)
    try:
        canonical = canonical_json(cast("JSONValue", entry))
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise CorruptLogError(offset, str(exc)) from exc
    if canonical != payload:
        raise CorruptLogError(offset, "log entry does not use the canonical format")
    return entry


def entry_stream_id(entry: LogEntry) -> str | None:
    if entry["type"] == "input.accept":
        return "__input__:" + entry["port"]
    if entry["type"] == "stream.create":
        return entry["id"]
    if entry["type"] == "stream.emit" or entry["type"] == "stream.complete":
        return entry["stream_id"]
    return None


async def iter_entries(
    backend: LogReader,
    run_id: str,
    *,
    after: int | None = None,
    page_size: int = 1024,
    stream_id: str | None = None,
) -> AsyncGenerator[tuple[int, LogEntry], None]:
    """Read bounded pages until the observed end, including after short pages.

    Yields:
        Committed offsets and entries in increasing order.

    """
    cursor = after
    while page := await backend.read(
        run_id, after=cursor, limit=page_size, stream_id=stream_id
    ):
        for offset, entry in page:
            yield offset, entry
            cursor = offset


def random_id() -> str:
    """Return a random 12-byte token id (log entries and host-side op ids).

    Returns:
        A fresh base64-encoded random token.

    """
    return binascii.b2a_base64(os.urandom(12), newline=False).decode()
