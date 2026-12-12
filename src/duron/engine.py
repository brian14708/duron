"""Host-neutral APIs for starting and driving durable workflow runs."""

from __future__ import annotations

# pyright: reportPrivateUsage=false
# ruff: file-ignore[private-member-access]
import asyncio
import functools
from dataclasses import dataclass
from typing import TYPE_CHECKING, Generic, cast
from typing_extensions import ParamSpec, TypeVar

from duron._api.ports import Input, _check_port
from duron._execution.errors import decode_error
from duron._execution.posting import event_id
from duron._history.encoding import random_id
from duron._runtime.machine import RunMachine
from duron._runtime.state import WaitCondition
from duron.errors import PortClosedError, RunCancelledError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from duron._api.workflow import Workflow
    from duron._hints import JSONValue
    from duron.execution import Executor
    from duron.log import LogStore

_P = ParamSpec("_P")
_T = TypeVar("_T")
_V = TypeVar("_V")


@dataclass(frozen=True, slots=True)
class Completed(Generic[_T]):
    """A run reached its durable terminal outcome."""

    result: _T


@dataclass(frozen=True, slots=True)
class Waiting:
    """A run that can resume on input or a durable deadline."""

    deadline: float | None
    input_ports: tuple[str, ...]


RunOutcome = Completed[_T] | Waiting


class Engine:
    """Create per-run sessions over a user-supplied log store.

    The engine does not own or close the store. Hosts decide when to start or
    resume sessions and how to persist their scheduling state.
    """

    def __init__(self, store: LogStore, *, executor: Executor | None = None) -> None:
        self._store = store
        self._executor = executor

    async def start(
        self,
        workflow: Workflow[_P, _T],
        run_id: str,
        /,
        *args: _P.args,
        **kwargs: _P.kwargs,
    ) -> RunSession[_T]:
        return await self._open(workflow, run_id, workflow.ref._encode(*args, **kwargs))

    async def resume(
        self, workflow: Workflow[_P, _T], run_id: str, /
    ) -> RunSession[_T]:
        return await self._open(workflow, run_id, None)

    async def _open(
        self, workflow: Workflow[_P, _T], run_id: str, inputs: bytes | None
    ) -> RunSession[_T]:
        machine = await RunMachine.load(
            self._store, workflow, run_id, inputs, executor=self._executor
        )
        return RunSession(machine)


class RunSession(Generic[_T]):
    """One claimed run attempt created by :class:`Engine`."""

    def __init__(self, machine: object) -> None:
        self._machine = cast("RunMachine[_T]", machine)
        self._cancelled = asyncio.Event()
        self._started = False
        self._running = False
        self._closed = False

    @property
    def id(self) -> str:
        return self._machine.run_id

    async def __aenter__(self) -> RunSession[_T]:
        if self._closed:
            msg = "run session is closed"
            raise RuntimeError(msg)
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def close(self) -> None:
        """Release the run claim after the driver exits.

        Raises:
            RuntimeError: If the session is being driven.

        """
        if self._running:
            msg = "stop driving the session before closing it"
            raise RuntimeError(msg)
        if not self._closed:
            self._closed = True
            await self._machine.__aexit__(None, None, None)

    def cancel(self) -> None:
        """Request cancellation in the current or upcoming drive.

        Raises:
            RuntimeError: If the session has ended.

        """
        if self._closed or (self._started and not self._running):
            msg = "run session has ended"
            raise RuntimeError(msg)
        self._cancelled.set()

    async def send(
        self, port: Input[_V], value: _V, /, *, idempotency_key: str | None = None
    ) -> None:
        """Commit a typed input to the log while the run is live.

        An idempotency key must contain 1 to 1024 UTF-8 bytes.

        Raises:
            TypeError: If the port is not an input.

        """
        _check_port(
            port,
            self._machine.workflow.ref._port_set._ports,
            self._machine.workflow.name,
        )
        if not isinstance(cast("object", port), Input):
            msg = "send requires a workflow input port"
            raise TypeError(msg)
        payload = self._machine.workflow.codec.encode_json(value, port.item_type)
        await self._deliver(port.name, payload, key=idempotency_key)

    async def close_input(self, port: Input[_V], /) -> None:
        """Commit closure of a declared input.

        Raises:
            TypeError: If the port is not an input.

        """
        _check_port(
            port,
            self._machine.workflow.ref._port_set._ports,
            self._machine.workflow.name,
        )
        if not isinstance(cast("object", port), Input):
            msg = "close_input requires a workflow input port"
            raise TypeError(msg)
        await self._deliver(port.name, None, closed=True)

    async def _deliver(
        self,
        port: str,
        value: JSONValue,
        *,
        key: str | None = None,
        closed: bool = False,
    ) -> None:
        async with self._machine.ingress:
            if not self._running or not self._machine.accepting_input:
                msg = "run session is unavailable for delivery"
                raise PortClosedError(msg)
            message_id = (
                event_id(self._machine.run_seed, "__input__:" + port, key, "input")
                if key is not None
                else random_id()
            )
            await self._machine.accept_input(
                port, value, event_id=message_id, closed=closed
            )

    async def run(
        self, *, deliver: Callable[[RunSession[_T]], Awaitable[None]] | None = None
    ) -> RunOutcome[_T]:
        """Drive one attempt to a committed outcome or a safe wait.

        The delivery callback runs after replay and before the session can
        park. Use it to deliver queued host inputs. Effects keep the session
        live until their executor reports an outcome. Committed workflow
        failures propagate as ApplicationError.

        Returns:
            The committed result or the wait needed to resume the workflow.

        Raises:
            RuntimeError: If this session already ran or closed.
            RunCancelledError: If the workflow has a committed cancellation.

        """
        if self._closed:
            msg = "run session is closed"
            raise RuntimeError(msg)
        if self._started:
            msg = "run session can only be run once"
            raise RuntimeError(msg)
        self._started = True
        self._running = True
        try:
            outcome = await self._machine.run(
                self._cancelled,
                idle_timeout=0,
                deliver=functools.partial(deliver, self)
                if deliver is not None
                else None,
            )
            assert outcome is not None
            if isinstance(outcome, WaitCondition):
                return Waiting(outcome.deadline, outcome.input_ports)
            if "error" in outcome:
                error = decode_error(outcome["error"])
                if isinstance(error, asyncio.CancelledError):
                    msg = f"run {self.id!r} was cancelled"
                    raise RunCancelledError(msg) from error
                raise error
            assert "result" in outcome
            ref = self._machine.workflow.ref
            return Completed(ref.codec.decode_json(outcome["result"], ref.result_type))
        finally:
            self._running = False


__all__ = ("Completed", "Engine", "RunOutcome", "RunSession", "Waiting")
