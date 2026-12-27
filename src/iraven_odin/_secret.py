"""Containers that keep what a caller gave out of a traceback that prints variables.

The frames of this library and of `raw` hold bodies, headers and queries only in these. The caller's own
frames show what the caller has.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

V = TypeVar("V")


class Hidden:
    """One value that no print shows."""

    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value

    def __repr__(self) -> str:
        return "[hidden]"


class Masked(dict[str, V]):
    """A dict whose print shows the names alone."""

    def __repr__(self) -> str:
        return f"{{{', '.join(f'{name!r}: [hidden]' for name in self)}}}"


class Secret:
    """A secret that the installation gives once. No print and no copy shows it: only `reveal()` gives the text."""

    __slots__ = ("_text",)

    def __init__(self, text: str) -> None:
        self._text = text

    def reveal(self) -> str:
        """The secret itself. Give it to the place that keeps it, and to nothing that prints or logs."""
        return self._text

    def __repr__(self) -> str:
        return "[secret]"

    def __reduce_ex__(self, _: Any) -> Any:
        raise TypeError("a secret is not written down: take it with reveal()")

    def __copy__(self) -> Secret:
        return self

    def __deepcopy__(self, _: Any) -> Secret:
        return self


def hide(value: Any) -> Hidden | None:
    """The value in a `Hidden`; None stays None."""
    if not isinstance(value, Hidden):
        value = Hidden(value)
    return None if value.value is None else value


def reveal(value: Any) -> Any:
    while isinstance(value, Hidden):  # `raw` hides what was hidden before
        value = value.value
    return value


def mask(values: Mapping[str, Any] | None) -> Masked[Any]:
    return values if isinstance(values, Masked) else Masked(values or {})


def bare(error: BaseException) -> BaseException:
    """The error without the frames and the errors below, whose variables hold the request with its key."""
    error.__cause__ = error.__context__ = None
    return error.with_traceback(None)
