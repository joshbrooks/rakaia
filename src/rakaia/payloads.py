"""Turn an event's dict into a frozen dataclass, and back.

Handlers are given dicts. An app that would rather name its fields declares a frozen
dataclass and converts here, with nothing beyond the standard library (ADR 0011).

Conversion never guesses: text is not turned into a number, and a `bool` is not an
`int`. A field the event has and the class does not is ignored, so a producer can add
one without breaking a reader. Everything `encode_payload` returns is plain JSON, and
`decode_payload` turns it back into an equal value.
"""

from __future__ import annotations

import dataclasses
import functools
import inspect
import math
import types
import typing
from collections.abc import Callable, Mapping
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from enum import Enum, Flag
from typing import Any
from uuid import UUID

from .errors import RakaiaError

SUPPORTED = (
    "str, int, float, bool, Decimal, datetime, date, UUID, an Enum of text or whole "
    "numbers, a frozen dataclass, tuple[T, ...], dict[str, T] and T | None"
)


class PayloadMismatchError(RakaiaError, ValueError):
    """An event does not fit the dataclass it was to be read as.

    ``path`` says which field and ``expected`` what belongs there. The value itself is
    never included, because events carry personal and financial data: a key of a
    `dict` field is written as ``[*]`` for the same reason.
    """

    code = "payload_mismatch"

    def __init__(self, path: str, expected: str = "") -> None:
        super().__init__(f"{path}: {expected}" if expected else path)
        self.path = path
        self.expected = expected


class _Mismatch(Exception):
    """A value that does not fit, before the path to it is known."""

    def __init__(self, expected: str) -> None:
        self.expected = expected
        self.steps: list[str] = []


# Converters return this rather than raise inside an `except`, so the exception a
# parser raised, whose message quotes the value, is never attached to ours.
_BAD: Any = object()


def decode_payload[T](payload_type: type[T], event: Mapping[str, Any]) -> T:
    """Build a `payload_type` from an event's dict.

    Raises `PayloadMismatchError` if a field without a default is missing or a value has
    the wrong type, and `TypeError` if `payload_type` cannot be a payload at all. An
    exception from the class's own ``__post_init__`` is left as it is.
    """
    check_payload_type(payload_type)
    try:
        return _decode_dataclass(payload_type, event)
    except _Mismatch as exc:
        problem = _public_error(payload_type, exc)
    raise problem


def encode_payload(payload: Any) -> dict[str, Any]:
    """The event dict for a frozen dataclass; the inverse of `decode_payload`.

    A value is checked against its field's declared type, because a dataclass does not
    check its own: a wrong one raises `PayloadMismatchError` here rather than in
    whichever handler reads the event later. A timezone is kept as its offset.
    """
    payload_type = type(payload)
    check_payload_type(payload_type)
    try:
        return _encode_dataclass(payload_type, payload)
    except _Mismatch as exc:
        problem = _public_error(payload_type, exc)
    raise problem


@functools.cache
def check_payload_type(payload_type: type) -> None:
    """Raise `TypeError` unless `payload_type` is a frozen dataclass whose fields,
    nested ones included, all have a supported type."""
    _check_dataclass(payload_type, _name(payload_type), set())


def payload_classes(payload_type: type) -> list[type]:
    """Every dataclass and enum a payload is made of, itself first."""
    found: list[type] = []

    def visit(hint: Any) -> None:
        if isinstance(hint, type) and hint not in _SCALARS and hint not in found:
            if issubclass(hint, Enum):
                found.append(hint)
            elif dataclasses.is_dataclass(hint):
                found.append(hint)
                for _name, inner, _required in _fields(hint):
                    visit(inner)
        for arg in typing.get_args(hint):
            visit(arg)

    visit(payload_type)
    return found


def payload_shape(cls: type) -> list[str]:
    """What a value of `cls` is read as, one line per field or enum member.

    Field types are the ones in force rather than the ones written: with
    ``Money = Decimal`` and ``total: Money``, an edit to ``Money`` changes what a
    handler is given and leaves the text of the class alone.
    """
    if issubclass(cls, Enum):
        return [f"{name}={m.value!r}" for name, m in cls.__members__.items()]
    return [f"{name}: {_type_text(hint)}" for name, hint, _required in _fields(cls)]


def _type_text(hint: Any) -> str:
    # Written out because the repr of a union differs between Python versions.
    inner = _optional(hint)
    if inner is not None:
        return f"{_type_text(inner)} | None"
    args = typing.get_args(hint)
    if args:
        inside = ", ".join("..." if a is Ellipsis else _type_text(a) for a in args)
        return f"{_name(typing.get_origin(hint))}[{inside}]"
    return _name(hint)


def _public_error(payload_type: type, exc: _Mismatch) -> PayloadMismatchError:
    path = payload_type.__qualname__ + "".join(reversed(exc.steps))
    return PayloadMismatchError(path, exc.expected)


# -- what a field may be ------------------------------------------------------


def _read_fields(cls: type) -> tuple[tuple[str, Any, bool], ...]:
    """``(name, declared type, required)`` for each field."""
    hints = typing.get_type_hints(cls)
    return tuple(
        (
            f.name,
            hints[f.name],
            f.default is dataclasses.MISSING
            and f.default_factory is dataclasses.MISSING,
        )
        for f in dataclasses.fields(cls)
    )


# Only for a class that passed the check, so one refused for a passing reason (a test's
# frozen clock) is looked at afresh next time.
_fields = functools.cache(_read_fields)


def _check_dataclass(cls: Any, where: str, seen: set[type]) -> None:
    if not isinstance(cls, type) or not dataclasses.is_dataclass(cls):
        raise TypeError(f"{where} is not a dataclass")
    if not cls.__dataclass_params__.frozen:  # type: ignore[attr-defined]
        raise TypeError(f"{where} must be frozen: @dataclass(frozen=True)")
    if cls in seen:
        return
    seen.add(cls)
    try:
        fields = _read_fields(cls)
    except (NameError, AttributeError, SyntaxError) as exc:
        raise TypeError(
            f"{where} has a field type that cannot be found: {exc}. Define or import "
            "it at the top level of the module"
        ) from exc
    if set(inspect.signature(cls).parameters) != {
        f.name for f in dataclasses.fields(cls)
    }:
        raise TypeError(f"{where} must be built from exactly its fields")
    for name, hint, _required in fields:
        _check_hint(hint, f"{where}.{name}", seen)


def _check_hint(hint: Any, where: str, seen: set[type]) -> None:
    if hint in _SCALARS:
        return None
    inner = _optional(hint)
    if inner is not None:
        return _check_hint(inner, where, seen)
    origin, args = typing.get_origin(hint), typing.get_args(hint)
    if origin is tuple and len(args) == 2 and args[1] is Ellipsis:
        return _check_hint(args[0], where, seen)
    if origin is dict and len(args) == 2 and args[0] is str:
        return _check_hint(args[1], where, seen)
    if isinstance(hint, type) and issubclass(hint, Enum):
        if not issubclass(hint, Flag) and all(_plain(member.value) for member in hint):
            return None
    elif dataclasses.is_dataclass(hint):
        return _check_dataclass(hint, f"{where} ({_name(hint)})", seen)
    raise TypeError(f"{where} cannot be {_name(hint)}. Supported: {SUPPORTED}")


def _plain(value: object) -> bool:
    return type(value) in (str, int)


def _optional(hint: Any) -> Any:
    """``T`` for ``T | None``; None for anything else, a wider union included."""
    if typing.get_origin(hint) not in (typing.Union, types.UnionType):
        return None
    args = typing.get_args(hint)
    others = [a for a in args if a is not types.NoneType]
    return others[0] if len(others) == 1 else None


def _name(hint: Any) -> str:
    return hint.__qualname__ if isinstance(hint, type) else str(hint)


# -- reading ------------------------------------------------------------------


def _decode_dataclass(cls: type, value: Any) -> Any:
    if not isinstance(value, Mapping):
        raise _wrong("an object", value)
    given: dict[str, Any] = {}
    for name, hint, required in _fields(cls):
        if name in value:
            given[name] = _at(f".{name}", _decode, hint, value[name])
        elif required:
            raise _at_step(f".{name}", _Mismatch("missing"))
    return cls(**given)


def _decode(hint: Any, value: Any) -> Any:
    if hint in _SCALARS:
        expected, read, _write = _SCALARS[hint]
        return _converted(read, value, expected)
    inner = _optional(hint)
    if inner is not None:
        return None if value is None else _decode(inner, value)
    origin, args = typing.get_origin(hint), typing.get_args(hint)
    if origin is tuple:
        if not isinstance(value, list | tuple):
            raise _wrong("a list", value)
        return tuple(
            _at(f"[{i}]", _decode, args[0], item) for i, item in enumerate(value)
        )
    if origin is dict:
        return _each_value(_decode, args[1], value)
    if issubclass(hint, Enum):
        for member in hint:
            if type(member.value) is type(value) and member.value == value:
                return member
        raise _wrong_choice(hint, value)
    return _decode_dataclass(hint, value)


# -- writing ------------------------------------------------------------------


def _encode_dataclass(cls: type, value: Any) -> dict[str, Any]:
    # A subclass would come back as the declared class, without its own fields.
    if type(value) is not cls:
        raise _wrong(cls.__qualname__, value)
    return {
        name: _at(f".{name}", _encode, hint, getattr(value, name))
        for name, hint, _required in _fields(cls)
    }


def _encode(hint: Any, value: Any) -> Any:
    if hint in _SCALARS:
        expected, _read, write = _SCALARS[hint]
        return _converted(write, value, expected)
    inner = _optional(hint)
    if inner is not None:
        return None if value is None else _encode(inner, value)
    origin, args = typing.get_origin(hint), typing.get_args(hint)
    if origin is tuple:
        if not isinstance(value, tuple):
            raise _wrong("a tuple", value)
        return [_at(f"[{i}]", _encode, args[0], item) for i, item in enumerate(value)]
    if origin is dict:
        return _each_value(_encode, args[1], value)
    if issubclass(hint, Enum):
        if not isinstance(value, hint):
            raise _wrong(f"a {hint.__qualname__}", value)
        return value.value
    return _encode_dataclass(hint, value)


# -- one value at a time ------------------------------------------------------


def _each_value(
    convert: Callable[[Any, Any], Any], hint: Any, value: Any
) -> dict[str, Any]:
    if not isinstance(value, Mapping) or not all(type(k) is str for k in value):
        raise _wrong("an object with text keys", value)
    return {k: _at("[*]", convert, hint, item) for k, item in value.items()}


def _at(step: str, convert: Callable[[Any, Any], Any], hint: Any, value: Any) -> Any:
    try:
        return convert(hint, value)
    except _Mismatch as exc:
        raise _at_step(step, exc)


def _at_step(step: str, exc: _Mismatch) -> _Mismatch:
    exc.steps.append(step)
    return exc


def _converted(convert: Callable[[Any], Any], value: Any, expected: str) -> Any:
    result = convert(value)
    if result is _BAD:
        raise _wrong(expected, value)
    return result


def _wrong(expected: str, value: object) -> _Mismatch:
    return _Mismatch(f"expected {expected}, got {type(value).__name__}")


def _wrong_choice(hint: type[Enum], value: object) -> _Mismatch:
    choices = ", ".join(repr(member.value) for member in hint)
    if type(value) in {type(member.value) for member in hint}:
        return _Mismatch(f"expected one of {choices}, got something else")
    return _wrong(f"one of {choices}", value)


def _same(kind: type) -> Callable[[Any], Any]:
    return lambda value: value if type(value) is kind else _BAD


def _text(value: Any) -> Any:
    return value if isinstance(value, str) else _BAD


def _float(value: Any) -> Any:
    if type(value) not in (int, float):
        return _BAD
    try:
        number = float(value)
    except OverflowError:
        return _BAD
    return number if math.isfinite(number) else _BAD


def _read_decimal(value: Any) -> Any:
    # Through text, so 0.1 is the 0.1 that was written and not its binary neighbour.
    if type(value) not in (str, int, float):
        return _BAD
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):  # ValueError: an int of 4,300+ digits
        return _BAD
    return number if number.is_finite() else _BAD


def _write_decimal(value: Any) -> Any:
    return str(value) if isinstance(value, Decimal) and value.is_finite() else _BAD


def _parsed(parse: Callable[[str], Any]) -> Callable[[Any], Any]:
    def read(value: Any) -> Any:
        if not isinstance(value, str):
            return _BAD
        try:
            return parse(value)
        except ValueError:
            return _BAD

    return read


def _read_datetime(value: Any) -> Any:
    # A date alone would become midnight, which nobody wrote.
    return _BAD if _read_date(value) is not _BAD else _parse_datetime(value)


_read_date = _parsed(date.fromisoformat)
_parse_datetime = _parsed(datetime.fromisoformat)


def _write_datetime(value: Any) -> Any:
    return value.isoformat() if isinstance(value, datetime) else _BAD


def _write_date(value: Any) -> Any:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value.isoformat()
    return _BAD


_SCALARS: dict[Any, tuple[str, Callable[[Any], Any], Callable[[Any], Any]]] = {
    str: ("text", _text, _text),
    int: ("a whole number", _same(int), _same(int)),
    float: ("a number", _float, _float),
    bool: ("true or false", _same(bool), _same(bool)),
    Decimal: ("a decimal, as text or a number", _read_decimal, _write_decimal),
    datetime: ("an ISO date and time", _read_datetime, _write_datetime),
    date: ("an ISO date", _read_date, _write_date),
    UUID: (
        "a UUID",
        _parsed(UUID),
        lambda value: str(value) if isinstance(value, UUID) else _BAD,
    ),
}
