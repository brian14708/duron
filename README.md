# Duron

[![CI](https://github.com/brian14708/duron/actions/workflows/ci.yaml/badge.svg)](https://github.com/brian14708/duron/actions/workflows/ci.yaml)
[![PyPI - Version](https://img.shields.io/pypi/v/duron)](https://pypi.org/project/duron)

Duron runs durable async Python workflows. A workflow coordinates work through
Duron's context; effects perform external I/O and other nondeterministic work.
Duron records operations and their outcomes so a workflow can replay them after
a restart and continue unfinished work. Use it as the execution layer for your
own durable workflow host with a log store, scheduler, and effect executor of
your choice.

Requires Python 3.11 or later. Tested on CPython 3.11 through 3.15.

```bash
uv pip install duron
```

## Run a workflow

```python
import asyncio

import duron
from duron.contrib.sqlite import SQLiteStore


@duron.effect
async def greet(_ctx: duron.EffectContext, name: str) -> str:
    print(f"greeting {name}")
    await asyncio.sleep(0.1)
    return f"Hello, {name}!"


@duron.workflow
async def hello(ctx: duron.WorkflowContext, name: str) -> str:
    return await ctx.call(greet, name)


async def main() -> None:
    async with SQLiteStore("duron.db") as store:
        engine = duron.Engine(store)
        async with await engine.start(hello, "hello-alice", "Alice") as session:
            result = await session.run()
            assert isinstance(result, duron.Completed)
            print(result.result)


asyncio.run(main())
```

Run this example again with the same database to read the recorded greeting
without calling the effect again. The run ID, `"hello-alice"`, identifies one
invocation. Starting it again with the same workflow and arguments opens the
existing run.

## Restart and recover

`duron.Engine` starts and resumes one run against a `LogStore`. The optional
`duron.contrib.sqlite` package provides `SQLiteScheduler` for applications that
want built-in job admission and local dispatch.

`SQLiteScheduler` owns its database file exclusively. Use one active scheduler
per file; close it before another process opens the same database. After a
crash, a new scheduler can recover immediately.

Completed effects replay their recorded outcomes. If an effect's outcome was
not recorded before a failure, Duron blocks the run rather than invoking it
again. Use application operation IDs to reconcile uncertain external changes
such as payments before starting a new run.

## Interact with running workflows

Typed input and output ports let applications interact with workflows and
effects. Output ports support `async for` and resumable readers.
See the [getting started guide](https://brian14708.github.io/duron/getting-started/)
and [documentation](https://brian14708.github.io/duron/) for details.

## Develop locally

From a repository checkout:

```bash
uv run --locked nox -s check
uv run --locked --group docs zensical build
```

Preview the documentation with `uv run --locked --group docs zensical serve`.
