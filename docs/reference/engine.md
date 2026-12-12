# `duron.engine` module

`Engine` starts or resumes a single workflow run over a user-supplied
`LogStore`. It owns the run claim and the execution attempt. The host owns the
store and decides when to open sessions.

```python
import duron
from duron.contrib.sqlite import SQLiteStore


@duron.workflow
async def greeting(ctx: duron.WorkflowContext, name: str) -> str:
    return f"Hello, {name}!"


async def example() -> str:
    async with SQLiteStore("app.db") as store:
        engine = duron.Engine(store)
        async with await engine.start(greeting, "greeting-1", "Ada") as session:
            outcome = await session.run()
            if isinstance(outcome, duron.Completed):
                return outcome.result
            raise RuntimeError(f"run is waiting until {outcome.deadline!r}")
```

`start()` records the initial workflow contract, encoded arguments, and run
seed. Calling it again with the same invocation opens the existing run.
`resume()` reads the recorded arguments and checks the supplied workflow
contract. Both methods acquire an exclusive claim before returning a session.
A competing session for the same run raises `ClaimBusyError`.

## Drive a session

`RunSession.run(deliver=None)` drives one attempt. It returns `Completed(result)`
on success or `Waiting(deadline, input_ports)` when the workflow can safely
release its claim and wait for host activity. The deadline is in Unix seconds
and is `None` for a wait without a timer. `input_ports` contains the names of
the inputs the workflow is waiting to receive.

After replay, the optional async `deliver(session)` callback can commit queued
inputs with `send()` or `close_input()`. The callback finishes before the
session can return `Waiting`. The host manages its own inbox and can acknowledge
a queued input after `send()` returns.

Close the session after every outcome to release its claim. Resume a waiting
run with a new session after the host receives input or reaches the reported
deadline. If execution raises a workflow or infrastructure error, close the
session and apply the host's own disposition policy.

`RunSession.send(port, value, idempotency_key=None)` validates the declared
input port and encodes values with the workflow codec. Reuse an idempotency key
for retries of the same input. `close_input(port)` records durable closure.

`RunSession.cancel()` requests durable cancellation. Drive the session to
observe whether cancellation or workflow completion won. Cancelling the
host task that is driving `run()` abandons the local attempt.

## API

## ::: duron.engine
