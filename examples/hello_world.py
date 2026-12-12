from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import duron
from duron.contrib.sqlite import SQLiteStore


@duron.effect
async def greeting(_ctx: duron.EffectContext, name: str) -> str:
    print(f"greeting {name}")
    await asyncio.sleep(0.1)
    return f"Hello, {name}!"


@duron.workflow
async def hello(ctx: duron.WorkflowContext, name: str) -> str:
    return await ctx.call(greeting, name)


async def run_workflow(name: str, database: Path, *, run_id: str) -> str:
    async with SQLiteStore(database) as store:
        engine = duron.Engine(store)
        async with await engine.start(hello, run_id, name) as session:
            outcome = await session.run()
            assert isinstance(outcome, duron.Completed)
            return outcome.result


def main() -> None:
    database = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("hello.db")
    print(asyncio.run(run_workflow("Alice", database, run_id="hello-alice")))


if __name__ == "__main__":
    main()
