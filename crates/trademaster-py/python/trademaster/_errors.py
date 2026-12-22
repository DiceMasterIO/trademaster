"""Argument errors, and the wrapper that turns PyO3's builtin ones into them."""

from __future__ import annotations

import functools
import inspect
from typing import Any, Callable

from ._trademaster import InvalidInputError, TrademasterError


class _ArgumentError(InvalidInputError):
    def __init__(self, field: str, reason: str) -> None:
        super().__init__(f"[InvalidInput] invalid input for `{field}`: {reason}")
        self.field = field
        self.reason = reason
        self.details = {"field": field, "reason": reason}
        self.retryable = False


class ArgumentTypeError(_ArgumentError, TypeError):
    """An argument has the wrong type, is missing or is unknown."""


class ArgumentValueError(_ArgumentError, ValueError):
    """A string argument is not valid Unicode."""


def _argument_name(error: Exception) -> str:
    """The parameter PyO3 was converting, which it records as a note on Python 3.11+."""
    for note in getattr(error, "__notes__", ()):
        prefix, _, name = note.partition("while processing '")
        if not prefix and name:
            return name.rstrip("'")
    return "arguments"


def _strict(method: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(method)
    def call(*args: Any, **kwargs: Any) -> Any:
        try:
            return method(*args, **kwargs)
        except TrademasterError:
            raise
        except TypeError as err:
            raise ArgumentTypeError(_argument_name(err), str(err)) from err
        except UnicodeError as err:
            raise ArgumentValueError(_argument_name(err), str(err)) from err

    return call


def make_strict(cls: type) -> None:
    """Wraps every public method of a native class, including ones added later.

    Constructors cannot be wrapped this way: see :func:`strict_constructor`.
    """
    for name, raw in list(vars(cls).items()):
        if name.startswith("_"):
            continue
        wrapped = _strict(getattr(cls, name))
        setattr(cls, name, staticmethod(wrapped) if isinstance(raw, staticmethod) else wrapped)


def strict_constructor(native: type) -> type:
    """A subclass of a native class whose constructor mistakes are economy errors too."""

    def __new__(cls: type, *args: Any, **kwargs: Any) -> Any:
        return _strict(native.__new__)(cls, *args, **kwargs)

    namespace = {
        "__new__": __new__,
        "__slots__": (),
        "__doc__": native.__doc__,
        "__module__": "trademaster",
        "__signature__": inspect.signature(native),
    }
    return type(native.__name__, (native,), namespace)
