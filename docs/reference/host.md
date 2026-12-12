# SQLite host ports

The optional `duron.contrib.sqlite` integration provides `SQLiteScheduler` and typed
run handles for applications that want built-in job admission and local
dispatch. `OutputCursor` remains part of the core port API. For a complete
example, see [workflow and host ports](../guides/host-ports.md).

## Send and close inputs

| Operation | Behavior |
| --- | --- |
| `await run.port(Ports.items).send(value, idempotency_key=None)` | Durably enqueue input without waiting for the workflow to accept it. |
| `await run.port(Ports.items).close()` | Enqueue closure after earlier values. |

The scheduler delivers queued input to the local run owner in insertion order.
A successful send confirms durable enqueueing, not consumption. New sends to
closing or closed inputs, terminal runs, or runs with cancellation requested
raise `PortClosedError`. Closing an already closed input is a no-op. A workflow
can finish or be cancelled before reading an enqueued message. An interrupted
send may already have committed.

To retry a send, reuse its `idempotency_key` and encoded value. An identical
retry is deduplicated, including after input closure. Reusing the key with a
different value raises `PostConflictError`. Without a key, each send creates a
new message.

Use handles from the single active scheduler that owns the database file.
Ownership covers all namespaces; a second active scheduler on that file raises
`StorageError`. Sending input does not acquire or replace the run's write claim.

## Read outputs

| Operation | Behavior |
| --- | --- |
| `run.port(Ports.events).reader(after=None, prefetch=64)` | Create an independent output reader, optionally resuming from a cursor. |
| `async for value in run.port(Ports.events)` | Iterate a fresh output reader. |

Readers drain committed values before ending. Recorded workflow failures are
observed through `run.result()`. If a run is blocked or scheduling fails without
a workflow outcome, the reader drains its committed values and then raises the
same scheduling error as `run.result()`. This includes
`HistoryMismatchError`, `ContractMismatchError`, and
`duron.contrib.sqlite.RunFailedError`. Its cursor retains the last yielded value. After
resolving a recoverable block, create a new reader from that cursor.

`prefetch` must be a positive integer. It bounds reader buffering without
applying backpressure to the producer.

## Resume from a cursor

Persist the reader's `cursor` alongside the consumer's committed work. Store both
its opaque `stream` identity and its `offset`. After reconnecting, reconstruct
an `OutputCursor` and pass it to `run.port(Ports.events).reader(after=cursor)`.

A cursor belongs to one persisted run and output port. It remains valid across
reconnects. The same run ID in another namespace or database identifies a
different run and cannot use that cursor.

## Reader and scheduler lifetime

Dropping a reader leaves execution running and workflow ports open. Closing
the scheduler stops local execution and wakes pending result and output waits
with `RuntimeError` once the store closes. Open a new scheduler context, reopen
the run, and recreate its readers to continue reading. If an unfinished effect
blocks recovery, its committed output is still available.

## ::: duron.OutputCursor

## SQLite integration API

## ::: duron.contrib.sqlite
