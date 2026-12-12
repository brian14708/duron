from __future__ import annotations

import asyncio
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING

import pytest

from duron.contrib.sqlite import FailureKind, SQLiteStore
from duron.errors import (
    ClaimBusyError,
    ClaimLostError,
    CorruptLogError,
    PostConflictError,
    StorageError,
)
from duron.log import ClaimToken, decode_log_entry, encode_log_entry, entry_stream_id

if TYPE_CHECKING:
    from pathlib import Path

    from duron.codec import JSONValue
    from duron.log import LogEntry, LogStore


def emit(entry_id: str, value: JSONValue, stream_id: str = "events") -> LogEntry:
    return {
        "id": entry_id,
        "ts": 1,
        "source": "task",
        "type": "stream.emit",
        "stream_id": stream_id,
        "value": value,
    }


def complete(entry_id: str, promise_id: str) -> LogEntry:
    return {
        "id": entry_id,
        "ts": 1,
        "source": "effect",
        "type": "promise.complete",
        "promise_id": promise_id,
        "result": None,
    }


def test_canonical_json_log_entry() -> None:
    entry = emit("id", {"z": 1, "a": "中文"})
    encoded = encode_log_entry(entry)
    assert (
        encoded
        == (
            '{"id":"id","source":"task","stream_id":"events","ts":1,'
            '"type":"stream.emit","value":{"a":"中文","z":1}}'
        ).encode()
    )
    assert decode_log_entry(encoded, 4) == entry
    assert entry_stream_id(entry) == "events"
    for malformed in (b" " + encoded, b'{"type":"custom"}', b"null"):
        with pytest.raises(CorruptLogError, match="offset 4"):
            decode_log_entry(malformed, 4)


async def test_claim_release_and_fencing(backend: LogStore) -> None:
    old = await backend.claim("a")
    with pytest.raises(ClaimBusyError):
        await backend.claim("a")
    await backend.append("a", old, [emit("before", "before")])
    await backend.release("a", old)
    current = await backend.claim("a")
    other = await backend.claim("b")
    for invalid in (old, other, ClaimToken(b"wrong")):
        with pytest.raises(ClaimLostError):
            await backend.append("a", invalid, [])
        await backend.release("a", invalid)
    await backend.append("a", current, [emit("after", "after")])
    assert [entry["id"] for _, entry in await backend.read("a")] == ["before", "after"]
    await backend.release("a", current)
    await backend.release("a", current)
    with pytest.raises(ClaimLostError):
        await backend.append("a", current, [])


async def test_uncertain_append_retries_and_offset_resume(backend: LogStore) -> None:
    token = await backend.claim("run")
    records = [
        emit("first", {"a": 1, "b": 2}),
        emit("elsewhere", None, "other"),
        emit("last", {"opaque": "中"}),
    ]
    offsets = list(await backend.append("run", token, records[:1]))
    assert (
        list(await backend.append("run", token, [emit("first", {"b": 2, "a": 1})]))
        == offsets
    )
    with pytest.raises(PostConflictError, match="different content"):
        await backend.append("run", token, [emit("first", "changed")])
    gap = await backend.claim("other")
    await backend.append("other", gap, [emit("gap", "gap")])
    offsets.extend(await backend.append("run", token, records[1:]))
    assert list(await backend.read("run")) == list(zip(offsets, records, strict=True))
    assert list(await backend.read("run", after=offsets[0], limit=1)) == [
        (offsets[1], records[1])
    ]
    assert list(await backend.read("run", after=offsets[0], stream_id="events")) == [
        (offsets[2], records[2])
    ]
    assert list(await backend.read("missing")) == []
    assert await backend.read_entry("run", "first") == (offsets[0], records[0])
    assert await backend.read_entry("other", "first") is None
    assert await backend.read_entry("run", "missing") is None
    await backend.release("run", token)
    next_owner = await backend.claim("run")
    assert list(await backend.append("run", next_owner, records[:1])) == offsets[:1]


async def test_partial_retry_and_duplicate_ids_reject_the_entire_batch(
    backend: LogStore,
) -> None:
    token = await backend.claim("run")
    existing = emit("existing", "original")
    await backend.append("run", token, [existing])
    for error, batch in (
        (PostConflictError, [emit("new", "new"), existing]),
        (StorageError, [emit("duplicate", "first"), emit("duplicate", "second")]),
    ):
        with pytest.raises(error):
            await backend.append("run", token, batch)
        assert [record for _, record in await backend.read("run")] == [existing]
    await backend.append("run", token, [emit("new", "accepted")])


async def test_concurrent_batches_remain_contiguous(backend: LogStore) -> None:
    token = await backend.claim("run")
    batches = await asyncio.gather(
        *(
            backend.append(
                "run", token, [emit(f"{index}-a", "a"), emit(f"{index}-b", "b")]
            )
            for index in range(8)
        )
    )
    rows = list(await backend.read("run"))
    assert len(rows) == 16
    assert [offset for offset, _ in rows] == sorted(
        offset for batch in batches for offset in batch
    )
    for index in range(0, len(rows), 2):
        assert rows[index][1]["id"].removesuffix("-a") == rows[index + 1][1][
            "id"
        ].removesuffix("-b")


async def test_sqlite_reopen_releases_claims_and_preserves_event_ids(
    tmp_path: Path,
) -> None:
    path = tmp_path / "history.db"
    store = SQLiteStore(path)
    token = await store.claim("run")
    record = emit("saved", "persisted")
    offsets = list(await store.append("run", token, [record]))
    await store.close()
    async with SQLiteStore(path) as reopened:
        with pytest.raises(ClaimLostError):
            await reopened.append("run", token, [record])
        token = await reopened.claim("run")
        assert list(await reopened.append("run", token, [record])) == offsets
        assert list(await reopened.read("run")) == [(offsets[0], record)]
        await reopened.release("run", token)


async def test_completed_job_retains_event_ids(tmp_path: Path) -> None:
    path = tmp_path / "completed.db"
    record = complete("effect-outcome", "effect")
    async with SQLiteStore(path) as store:
        await store.job_submit("default", "run", b'{"name":"flow"}', b"{}", "root")
        old = await store.claim("run")
        offsets = await store.append("run", old, [record])
        assert (await store.job_get("default", "run")).state == "queued"
        await store.release("run", old)
        current = await store.claim("run")
        await store.job_state(
            "default", "run", "running", "temporary failure", FailureKind.INFRASTRUCTURE
        )
        final = complete("root-outcome", "root")
        await store.inbox_post("default", "delivery", "run", "input", "commands", b"1")
        final_offsets = await store.append("run", current, [final])
        assert await store.append("run", current, [final]) == final_offsets
        assert await store.inbox_pending("default", "run") == []
        with pytest.raises(ClaimLostError):
            await store.append("run", old, [final])
        job = await store.job_get("default", "run")
        assert job.state == "succeeded"
        assert job.error is None
        assert job.error_kind is None
        await store.release("run", current)
    async with SQLiteStore(path) as reopened:
        token = await reopened.claim("run")
        assert await reopened.append("run", token, [record]) == offsets
        assert await reopened.read_entry("run", record["id"]) == (offsets[0], record)
        assert (await reopened.job_get("default", "run")).state == "succeeded"


async def test_failed_job_finish_rolls_back_history(tmp_path: Path) -> None:
    path = tmp_path / "finish.db"
    outcome = complete("outcome", "root")
    async with SQLiteStore(path) as store:
        await store.job_submit("default", "run", b'{"name":"flow"}', b"{}", "root")
        token = await store.claim("run")
        with closing(sqlite3.connect(path)) as connection:
            connection.executescript("""
                CREATE TRIGGER reject_success BEFORE UPDATE OF state ON jobs
                WHEN NEW.state = 'succeeded'
                BEGIN
                    SELECT RAISE(ABORT, 'simulated finish failure');
                END;
            """)
            connection.commit()

        with pytest.raises(StorageError, match="simulated finish failure"):
            await store.append("run", token, [outcome])
        assert await store.read_entry("run", outcome["id"]) is None
        assert (await store.job_get("default", "run")).state == "queued"

        with closing(sqlite3.connect(path)) as connection:
            connection.execute("DROP TRIGGER reject_success")
        await store.append("run", token, [outcome])
        assert [record for _, record in await store.read("run")] == [outcome]
        assert (await store.job_get("default", "run")).state == "succeeded"


@pytest.mark.parametrize("version", [0, 2026102003])
async def test_sqlite_rejects_unsupported_schema(tmp_path: Path, version: int) -> None:
    path = tmp_path / "old.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE leases (run_id TEXT PRIMARY KEY, token BLOB)")
        connection.execute(f"PRAGMA user_version={version}")
        connection.commit()
    async with SQLiteStore(path) as store:
        with pytest.raises(StorageError, match="unsupported SQLite schema version"):
            await store.claim("run")
