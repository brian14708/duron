# `duron.log` module

`LogEntry` is Duron's canonical durable record. Each entry is a flat JSON
object with `id`, `ts`, `source`, and `type` fields, followed by fields for its
entry type. `encode_log_entry()` produces compact UTF-8 JSON with sorted keys.
`decode_log_entry()` validates the same format. Stream routing is derived from
the entry by `entry_stream_id()`.

The core exports `LogReader`, `LogStore`, and `ClaimToken`. A store assigns an
ordered offset to each entry, supports reads by offset, and can filter by the
derived stream ID. A write claim gives one session exclusive ownership of a
run log. `append()` atomically writes a batch. Retrying a batch with the same
entry IDs and contents returns the original offsets. Partial retries, duplicate
IDs within a batch, and changed contents under an existing ID fail.

`create()` atomically initializes an empty run log with its first entry. It
does not acquire a claim. Callers must retain a claim for later appends and
release it when the execution session ends.

## SQLite integration

`duron.contrib.sqlite.SQLiteStore` implements `LogStore` and can also support the
optional SQLite host. It stores the canonical JSON entry as the record's sole
data source and derives indexed fields from that entry.

```python
from duron.contrib.sqlite import SQLiteStore

async with SQLiteStore("app.db") as store:
    ...
```

SQLite uses WAL mode and `synchronous=FULL`. It rejects unsupported database
schemas and provides no schema migration. Each `SQLiteStore(":memory:")` owns
an independent transient database.

## API

## ::: duron.log
