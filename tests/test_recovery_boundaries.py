from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest

import duron
from duron.codec import JSONValue
from duron.contrib.sqlite import FailureKind, RunFailedError, SQLiteScheduler
from duron.errors import HistoryMismatchError

if TYPE_CHECKING:
    from pathlib import Path


class Ports(duron.PortSet):
    incoming = duron.Input[bool]()
    outgoing = duron.Output[JSONValue]()
    other = duron.Output[JSONValue]()


@pytest.mark.parametrize(
    ("before", "after", "move_port"), [(1, 2, False), (1, True, False), (1, 1, True)]
)
async def test_replay_rejects_changed_output_before_continuing(
    tmp_path: Path, before: JSONValue, after: JSONValue, *, move_port: bool
) -> None:
    value = before
    move = False
    calls: list[bool] = []

    @duron.effect
    async def work(_ctx: duron.EffectContext) -> None:
        calls.append(True)

    @duron.workflow(ports=Ports)
    async def flow(ctx: duron.WorkflowContext) -> None:
        await ctx.port(Ports.other if move else Ports.outgoing).emit(value)
        await ctx.port(Ports.incoming).receive()
        await ctx.call(work)

    path = tmp_path / "replay.db"
    async with SQLiteScheduler(path, workflows=[flow]) as scheduler:
        run = await scheduler.submit(flow, "run")
        assert await anext(run.port(Ports.outgoing).reader()) == before
    value, move = after, move_port
    async with SQLiteScheduler(path, workflows=[flow]) as scheduler:
        run = await scheduler.open(flow, "run")
        await run.port(Ports.incoming).send(True)
        with pytest.raises(HistoryMismatchError, match="content mismatch"):
            await asyncio.wait_for(run.result(), 3)
        reader = run.port(Ports.outgoing).reader()
        assert await anext(reader) == before
        cursor = reader.cursor
        with pytest.raises(HistoryMismatchError, match="content mismatch"):
            await asyncio.wait_for(anext(reader), 3)
        # Failure does not advance the durable consumption cursor.
        assert reader.cursor == cursor
    assert calls == []


async def test_replay_accepts_reordered_json_object_keys(tmp_path: Path) -> None:
    value: JSONValue = {"a": 1, "b": 2}

    @duron.workflow(ports=Ports)
    async def flow(ctx: duron.WorkflowContext) -> JSONValue:
        await ctx.port(Ports.outgoing).emit(value)
        await ctx.port(Ports.incoming).receive()
        return value

    path = tmp_path / "reordered.db"
    async with SQLiteScheduler(path, workflows=[flow]) as scheduler:
        run = await scheduler.submit(flow, "run")
        assert await anext(run.port(Ports.outgoing).reader()) == value
    value = {"b": 2, "a": 1}
    async with SQLiteScheduler(path, workflows=[flow]) as scheduler:
        run = await scheduler.open(flow, "run")
        await run.port(Ports.incoming).send(True)
        assert await run.result() == value


async def test_blocked_reader_fails_and_new_reader_resumes_after_registration(
    tmp_path: Path,
) -> None:
    @duron.workflow(ports=Ports)
    async def flow(ctx: duron.WorkflowContext) -> None:
        await ctx.port(Ports.outgoing).emit(42)

    async with SQLiteScheduler(tmp_path / "unavailable.db") as scheduler:
        run = await scheduler.submit(flow.ref, "run")
        with pytest.raises(RunFailedError) as unavailable:
            await asyncio.wait_for(run.result(), 3)
        assert unavailable.value.kind is FailureKind.UNAVAILABLE
        reader = run.port(Ports.outgoing).reader()
        with pytest.raises(RunFailedError) as caught:
            await asyncio.wait_for(anext(reader), 3)
        assert caught.value.kind is FailureKind.UNAVAILABLE
        restored = await scheduler.open(flow, "run")
        assert [
            value
            async for value in restored.port(Ports.outgoing).reader(after=reader.cursor)
        ] == [42]
        await restored.result()
