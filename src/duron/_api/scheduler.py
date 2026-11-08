"""Typed scheduler contract."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Self
from typing_extensions import ParamSpec, TypeVar

if TYPE_CHECKING:
    from types import TracebackType

    from duron._api.reference import WorkflowRef
    from duron._api.run import Run
    from duron._api.workflow import Workflow

_P = ParamSpec("_P")
_T = TypeVar("_T")


class Scheduler(ABC):
    """Abstract scheduler contract for typed submission and observation."""

    @abstractmethod
    async def __aenter__(self) -> Self: ...

    @abstractmethod
    async def __aexit__(
        self,
        _type: type[BaseException] | None,
        _value: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None: ...

    @abstractmethod
    async def shutdown(
        self,
        *,
        timeout: float = 30.0,  # ruff: ignore[async-function-with-timeout]  # Bounds draining, not cleanup.
    ) -> tuple[str, ...]:
        """Drain active effects and close, returning run IDs forced to stop.

        New submissions and effect calls stop being admitted. Waiting workflows
        remain recoverable. After ``timeout`` seconds, remaining local runs are
        stopped and their cleanup is awaited. Repeated calls share the first
        shutdown operation and its timeout.
        """
        ...

    @abstractmethod
    async def submit(
        self,
        workflow: Workflow[_P, _T] | WorkflowRef[_P, _T],
        run_id: str,
        /,
        *args: _P.args,
        **kwargs: _P.kwargs,
    ) -> Run[_T]: ...

    @abstractmethod
    async def open(
        self, workflow: Workflow[_P, _T] | WorkflowRef[_P, _T], run_id: str, /
    ) -> Run[_T]: ...


__all__ = ("Scheduler",)
