"""Immutable port declarations and typed execution capabilities."""

# pyright: reportPrivateUsage=false
# ruff: file-ignore[private-member-access]

from __future__ import annotations

import inspect
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import (
    TYPE_CHECKING,
    ClassVar,
    Generic,
    Self,
    TypeAlias,
    TypeGuard,
    cast,
    get_args,
)
from typing_extensions import Protocol, TypeVar, override

from duron._execution.validation import validate_schema
from duron.errors import WorkflowDefinitionError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Container
    from contextlib import AbstractAsyncContextManager

    from duron._hints import TypeHint

_T = TypeVar("_T")
_T_co = TypeVar("_T_co", covariant=True)
_T_contra = TypeVar("_T_contra", contravariant=True)


@dataclass(frozen=True, slots=True)
class OutputCursor:
    """Position in one persisted output stream."""

    stream: str
    offset: int

    def __post_init__(self) -> None:
        if not self.stream:
            msg = "output cursor stream must be a nonempty identity"
            raise ValueError(msg)
        if self.offset < 0:
            msg = "output cursor offset must be a non-negative integer"
            raise ValueError(msg)


__all__ = ("_check_port", "_stream_name_for_port", "_utc_from_us", "_validate_port_set")


class _NamedPort:
    kind: str = "port"
    __orig_class__: object
    _name: str
    _qualified_name: str
    __slots__: tuple[str, ...] = ("__orig_class__", "_name", "_qualified_name")

    @override
    def __setattr__(self, name: str, value: object) -> None:
        if hasattr(self, name):
            msg = "port declarations are immutable"
            raise AttributeError(msg)
        object.__setattr__(self, name, value)

    @override
    def __delattr__(self, name: str) -> None:
        msg = "port declarations are immutable"
        raise AttributeError(msg)

    @property
    def name(self) -> str:
        name: str | None = getattr(self, "_name", None)
        if name is None:
            msg = "port must be declared on a PortSet"
            raise WorkflowDefinitionError(msg)
        return name

    @override
    def __repr__(self) -> str:
        qualified_name = getattr(self, "_qualified_name", None)
        if qualified_name is None:
            return f"{type(self).__name__}()"
        return f"{type(self).__name__}({qualified_name})"

    def _bind(self, owner: type[PortSet], name: str) -> Self:
        """Create an immutable named copy of this declaration.

        Returns:
            A bound declaration with the supplied public name.

        """
        bound = object.__new__(type(self))
        if hasattr(self, "__orig_class__"):
            bound.__orig_class__ = self.__orig_class__
        bound._name = name
        bound._qualified_name = f"{owner.__module__}.{owner.__qualname__}.{name}"
        return bound


class _ItemPort(_NamedPort, Generic[_T_co]):
    __slots__ = ()

    @property
    def item_type(self) -> TypeHint[_T_co]:
        return cast("TypeHint[_T_co]", _declared_type(self, 0))


class Input(_ItemPort[_T]):
    """An input queue consumed by its workflow or effect."""

    kind = "input"
    __slots__ = ()


class Output(_ItemPort[_T]):
    """An independently readable durable event log."""

    kind = "output"
    __slots__ = ()


# Collections need only read immutable metadata; concrete declarations retain
# invariant payload types for binding both reading and writing capabilities.
_Port: TypeAlias = _ItemPort[object]


class _PortSetMeta(type):
    @override
    def __setattr__(cls, name: str, value: object) -> None:
        if "_ports" in vars(cls) and (
            name == "_ports"
            or isinstance(value, _NamedPort)
            or any(port.name == name for port in cast("type[PortSet]", cls)._ports)
        ):
            msg = "port sets are immutable after declaration"
            raise WorkflowDefinitionError(msg)
        super().__setattr__(name, value)

    @override
    def __delattr__(cls, name: str) -> None:
        if name == "_ports" or any(
            port.name == name for port in cast("type[PortSet]", cls)._ports
        ):
            msg = "port sets are immutable after declaration"
            raise WorkflowDefinitionError(msg)
        super().__delattr__(name)


class PortSet(metaclass=_PortSetMeta):
    """Declare named ports once as class attributes, without instantiation."""

    _ports: ClassVar[tuple[_Port, ...]] = ()

    def __new__(cls) -> Self:
        msg = (
            f"{cls.__qualname__} is a port declaration; "
            "use the class without instantiation"
        )
        raise WorkflowDefinitionError(msg)

    @override
    def __init_subclass__(cls) -> None:
        super().__init_subclass__()
        if "_ports" in vars(cls):
            msg = "_ports is a reserved PortSet attribute"
            raise WorkflowDefinitionError(msg)
        for name in inspect.get_annotations(cls):
            if not name.startswith("_") and name not in vars(cls):
                msg = (
                    f"{cls.__qualname__}.{name} needs a declaration value; "
                    "use Input[T]() or Output[T]()"
                )
                raise WorkflowDefinitionError(msg)
        ports: dict[str, _Port] = {}
        for base in cls.__bases__:
            if not issubclass(base, PortSet):
                continue
            for port in base._ports:
                if port.name in ports and ports[port.name] is not port:
                    msg = f"ambiguous inherited port {port.name!r}"
                    raise WorkflowDefinitionError(msg)
                ports[port.name] = port
        for name, value in vars(cls).items():
            if name in ports:
                msg = f"cannot override inherited port {name!r}"
                raise WorkflowDefinitionError(msg)
            if not isinstance(value, (Input, Output)):
                continue
            if name.startswith("_"):
                msg = "ports need public names"
                raise WorkflowDefinitionError(msg)
            bound = cast("_Port", value)._bind(cls, name)
            try:
                validate_schema(bound.item_type)
            except TypeError as error:
                msg = (
                    f"{bound!r} requires a concrete supported payload type; "
                    "use Input[T]() or Output[T]()"
                )
                raise WorkflowDefinitionError(msg) from error
            setattr(cls, name, bound)
            ports[name] = bound
        for port in ports.values():
            if inspect.getattr_static(cls, port.name) is not port:
                msg = f"inherited port {port!r} is shadowed in {cls.__qualname__}"
                raise WorkflowDefinitionError(msg)
        cls._ports = tuple(ports.values())


class NoPorts(PortSet):
    """The port contract for ordinary argument/result workflows."""


def _validate_port_set(port_set: object) -> TypeGuard[type[PortSet]]:
    return isinstance(port_set, type) and issubclass(port_set, PortSet)


class _InputOwner(Protocol):
    async def _receive(self, port: Input[_T], /) -> _T: ...

    async def _receive_many(
        self, port: Input[_T], /, *, max_items: int | None = None, wait: bool = True
    ) -> list[_T]: ...

    def _interruptible(self, port: Input[_T]) -> AbstractAsyncContextManager[None]: ...


class _OutputOwner(Protocol):
    async def _emit(
        self, port: Output[_T], value: _T, /, *, idempotency_key: str | None = None
    ) -> None: ...


@dataclass(frozen=True, slots=True, eq=False)
class Receiver(Generic[_T_co]):
    """A workflow input capability, also selectable without consuming losers."""

    _owner: _InputOwner
    _port: Input[_T_co]

    async def receive(self) -> _T_co:
        return await self._owner._receive(self._port)

    async def receive_many(
        self, *, max_items: int | None = None, wait: bool = True
    ) -> list[_T_co]:
        return await self._owner._receive_many(
            self._port, max_items=max_items, wait=wait
        )

    def interruptible(self) -> AbstractAsyncContextManager[None]:
        return self._owner._interruptible(self._port)


class EffectReceiver(Protocol[_T_co]):
    """A FIFO effect input; a closed, drained input raises ChannelClosedError."""

    async def receive(self) -> _T_co: ...


class Sender(Protocol[_T_contra]):
    async def send(
        self, value: _T_contra, /, *, idempotency_key: str | None = None
    ) -> None: ...
    async def close(self) -> None: ...


@dataclass(frozen=True, slots=True, eq=False)
class Emitter(Generic[_T]):
    _owner: _OutputOwner
    _port: Output[_T]

    async def emit(self, value: _T) -> None:
        await self._owner._emit(self._port, value)


@dataclass(frozen=True, slots=True, eq=False)
class EffectEmitter(Generic[_T]):
    """An effect output supporting explicit semantic retry keys."""

    _owner: _OutputOwner
    _port: Output[_T]

    async def emit(self, value: _T, *, idempotency_key: str | None = None) -> None:
        await self._owner._emit(self._port, value, idempotency_key=idempotency_key)


class PortReader(Protocol[_T_co]):
    """An output iterator with a resumable durable cursor."""

    @property
    def cursor(self) -> OutputCursor: ...
    def __aiter__(self) -> AsyncIterator[_T_co]: ...
    async def __anext__(self) -> _T_co: ...


class Reader(Protocol[_T_co]):
    def reader(
        self, *, after: OutputCursor | None = None, prefetch: int = 64
    ) -> PortReader[_T_co]: ...
    def __aiter__(self) -> AsyncIterator[_T_co]: ...


def _stream_name_for_port(port: _NamedPort) -> str:
    return f"__{port.kind}__:{port.name}"


def _check_port(port: _Port, declared: Container[_Port], workflow_name: str) -> None:
    if port not in declared:
        msg = f"{workflow_name!r} used undeclared port {port!r}"
        raise WorkflowDefinitionError(msg)


def _utc_from_us(ts_us: int) -> datetime:
    return datetime.fromtimestamp(ts_us / 1_000_000, tz=UTC)


def _declared_type(obj: _NamedPort, index: int) -> TypeHint[object]:
    args: tuple[TypeHint[object], ...] = get_args(getattr(obj, "__orig_class__", None))
    if len(args) > index:
        return args[index]
    msg = f"port {obj.name!r} requires a subscripted payload type"
    raise TypeError(msg)
