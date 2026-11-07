"""Write deadlines exclude local connection and executor queues."""

from __future__ import annotations

import asyncio
import contextvars
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator


_write_deadline: contextvars.ContextVar[
    tuple[asyncio.Timeout, asyncio.Task[object] | None] | None
] = contextvars.ContextVar("duron.write_deadline", default=None)


@asynccontextmanager
async def write_timeout(seconds: float) -> AsyncGenerator[None, None]:
    """Bound storage execution and retries, excluding local queue waiting."""
    async with asyncio.timeout(seconds) as deadline:
        token = _write_deadline.set((deadline, asyncio.current_task()))
        try:
            yield
        finally:
            _write_deadline.reset(token)


@contextmanager
def pause_write_timeout() -> Generator[
    Callable[[float | None], None] | None, None, None
]:
    """Pause the caller's budget until admission or thread execution begins.

    Yields:
        A callback to resume on the host loop at the supplied start time, or
        None when the caller has no write budget. Context exit also resumes it.

    """
    state = _write_deadline.get()
    if state is None or state[1] is not asyncio.current_task():
        yield None
        return
    deadline, _owner = state
    when = deadline.when()
    if when is None or deadline.expired():
        yield None
        return
    loop = asyncio.get_running_loop()
    remaining = max(0.0, when - loop.time())
    deadline.reschedule(None)
    paused = True

    def resume(started_at: float | None = None) -> None:
        nonlocal paused
        if paused:
            paused = False
            if not deadline.expired():
                deadline.reschedule(
                    (loop.time() if started_at is None else started_at) + remaining
                )

    try:
        yield resume
    finally:
        resume()
