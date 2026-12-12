# `duron` module

The package root exposes workflow and effect definitions, contexts, ports, and
the host-neutral execution API. `Engine` starts or resumes one run against a
`LogStore`. `RunSession.run()` executes until completion or a durable wait and
returns `Completed(result)` or `Waiting(deadline, input_ports)`.

The host owns job admission and the log store. It starts sessions when
appropriate, supplies a `deliver` callback for queued inputs, and resumes
waiting runs when input arrives or their deadline expires.
The optional `duron.contrib.sqlite` integration includes a local job scheduler.

## Core API

| API | Purpose |
| --- | --- |
| `workflow` and `effect` | Define typed durable workflows and external operations. |
| `WorkflowContext` and `EffectContext` | Access durable operations and effect ports. |
| `Engine(store)` | Start or resume a run using a `LogStore`. |
| `await engine.start(workflow, run_id, *args, **kwargs)` | Create a new run session and its initial log entry. |
| `await engine.resume(workflow, run_id)` | Reopen an existing run from its canonical log. |
| `RunSession.run(deliver=None)` | Run until completion or a durable wait. |
| `RunSession.send(port, value)` | Deliver a typed input while the session is running. |
| `LogEntry` and `LogStore` | Define the canonical log record and storage contract. |

Use `async with session` to release the run claim after a completed or waiting
outcome. The engine never closes the store.

## Workflow behavior

Keep workflow control flow deterministic. Use `ctx.now()`, `ctx.random()`, and
`ctx.sleep()` for replay-safe time, randomness, and deadlines. Effects perform
external I/O and their committed outcomes are reused during replay. A started
effect without a committed outcome blocks recovery instead of being invoked a
second time.

Workflow and effect names identify definitions. Keep definitions compatible
with their existing logs or start new runs with new names. Workflow contracts
are recorded in the initial log entry and checked when a run resumes.

See [the engine API](engine.md), [the log contract](log.md), and
[SQLite hosting](host.md).

## ::: duron
