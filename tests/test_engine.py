from __future__ import annotations

# pyright: reportPrivateUsage=false
# ruff: file-ignore[private-member-access]
import asyncio
from typing import TYPE_CHECKING
from typing_extensions import override

import pytest

import duron
from duron.contrib.sqlite import SQLiteScheduler, SQLiteStore
from duron.errors import StorageError
from tests.helpers import assert_unloaded, execute

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from duron.log import ClaimToken, LogEntry


class EnginePorts(duron.PortSet):
    command = duron.Input[int]()


async def test_engine_waits_and_resumes_under_host_control() -> None:
    @duron.workflow(ports=EnginePorts)
    async def flow(ctx: duron.WorkflowContext) -> int:
        return await ctx.port(EnginePorts.command).receive()

    async with SQLiteStore(":memory:") as store:
        engine = duron.Engine(store)
        async with await engine.start(flow, "engine-wait") as session:
            waiting = await session.run()

        assert isinstance(waiting, duron.Waiting)
        assert waiting.deadline is None
        assert waiting.input_ports == (EnginePorts.command.name,)

        deliveries: list[bool] = []

        async def deliver(running: duron.RunSession[int]) -> None:
            deliveries.append(True)
            await running.send(EnginePorts.command, 42)

        async with await engine.resume(flow, "engine-wait") as session:
            outcome = await session.run(deliver=deliver)

        assert deliveries == [True]
        assert outcome == duron.Completed(42), await store.read("engine-wait")


async def test_shutdown_during_append_recovers_without_background_errors() -> None:
    committed = asyncio.Event()
    errors: list[dict[str, object]] = []

    class Store(SQLiteStore):
        paused = False

        @override
        async def append(
            self, run_id: str, token: ClaimToken, entries: Sequence[LogEntry]
        ) -> Sequence[int]:
            offsets = await super().append(run_id, token, entries)
            if not self.paused and any(
                entry["type"] == "promise.create" and entry["source"] == "task"
                for entry in entries
            ):
                self.paused = True
                committed.set()
                await asyncio.Event().wait()
            return offsets

    @duron.workflow
    async def flow(ctx: duron.WorkflowContext) -> int:
        await ctx.sleep(0)
        return 42

    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: errors.append(context))
    try:
        async with Store(":memory:") as store:
            execution = asyncio.create_task(execute(flow, store, "shutdown-append"))
            try:
                await asyncio.wait_for(committed.wait(), 3)
            finally:
                execution.cancel()
                await asyncio.gather(execution, return_exceptions=True)
            assert await execute(flow, store, "shutdown-append") == 42
        await asyncio.sleep(0)
        assert errors == []
    finally:
        loop.set_exception_handler(previous)


@pytest.mark.parametrize("terminal", [False, True])
async def test_lost_commit_acknowledgement_recovers_without_repeating_effects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, terminal: bool
) -> None:
    append = SQLiteStore.append
    lost_ack = False
    calls: list[bool] = []

    async def uncertain_commit(
        self: SQLiteStore, run_id: str, token: ClaimToken, records: Sequence[LogEntry]
    ) -> Sequence[int]:
        nonlocal lost_ack
        offsets = await append(self, run_id, token, records)
        header = await self.read(run_id, limit=1)
        target = header[0][1]["id"]
        if not lost_ack and any(
            entry["type"] == "promise.complete"
            and (entry["promise_id"] == target) is terminal
            for entry in records
        ):
            lost_ack = True
            msg = "commit succeeded but acknowledgement was lost"
            raise StorageError(msg)
        return offsets

    monkeypatch.setattr(SQLiteStore, "append", uncertain_commit)

    @duron.effect
    async def work(_ctx: duron.EffectContext) -> int:
        calls.append(True)
        return 42

    @duron.workflow
    async def flow(ctx: duron.WorkflowContext) -> int:
        return await ctx.call(work)

    path = tmp_path / "uncertain.db"
    async with asyncio.timeout(3):
        async with SQLiteScheduler(path, workflows=[flow]) as scheduler:
            run = await scheduler.submit(flow, "uncertain")
            assert await run.result() == 42
            # Observers can see the outcome before the owner's retry finishes.
            await assert_unloaded(scheduler._store, run.id)
        async with SQLiteScheduler(path, workflows=[flow]) as scheduler:
            run = await scheduler.open(flow, "uncertain")
            assert await run.result() == 42
    assert lost_ack
    assert calls == [True]
