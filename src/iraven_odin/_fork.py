"""What a forked process does with the things of its parent: it leaves them alone and makes its own.

A fork copies a connection, and then two processes would read from one socket: an answer for one could reach the
other. It copies a lock that a thread holds, but not the thread. So every object that has such a thing is `Known`,
and its `forked` runs in the child before any other code of the program. When that fails, nobody can say what the
object still holds of the parent, so in the child it is dead: every use of it raises.
"""

from __future__ import annotations

import os
import weakref
from collections.abc import Iterable
from typing import Any


class Part:
    """A connection that belongs to something known."""

    def descriptor(self) -> int:
        """The number of its file, or -1 when it was closed."""
        raise NotImplementedError


class Known:
    def forked(self) -> None:
        """Called in the child. It must not touch a lock, and nothing that could write to a connection."""
        raise NotImplementedError

    def parts(self) -> Iterable[Part]:
        """The connections that must be cut when `forked` failed."""
        return ()


_known: weakref.WeakSet[Known] = weakref.WeakSet()
# Things of the parent. They are kept, because what cleans up after them could take a lock or say goodbye to a server.
_kept: list[Any] = []
_dead: list[object] = []


def known(one: Known) -> None:
    _known.add(one)


def keep(*things: Any) -> None:
    _kept.extend(things)


def dead(*things: object) -> bool:
    return bool(_dead) and any(one is thing for one in _dead for thing in things)


def usable(*things: object) -> None:
    """Raises when one of them could not be made ready for this process."""
    if dead(*things):
        raise RuntimeError(
            "this client was made before a fork and could not be made ready for the forked process: make a new client"
        )


def cut(descriptor: int) -> None:
    """Take this process off a connection. Not a byte is sent and the parent notices nothing: only the number
    of the file changes its meaning, here alone, so that whatever still holds it reaches nothing."""
    if descriptor < 0:
        return  # closed before
    nothing = os.open(os.devnull, os.O_RDWR | os.O_CLOEXEC)
    try:
        os.dup2(nothing, descriptor, inheritable=False)
    finally:
        os.close(nothing)


def _bury(one: Known) -> None:
    """Nothing of it may be used here, and each of its connections is cut by itself."""
    _dead.append(one)
    parts: list[Part] = []
    try:
        parts.extend(one.parts())
    except BaseException:
        pass  # a thread was still making it, so it has no connection yet
    _dead.extend(parts)
    for part in parts:
        try:
            cut(part.descriptor())
        except BaseException:
            try:
                os.close(part.descriptor())  # no other file could be opened; its holder is dead and does not use it
            except BaseException:
                pass  # it has no file


def _forked() -> None:
    for one in list(_known):
        try:
            one.forked()
        except BaseException:  # whatever it was, the others must have their turn
            _bury(one)


if hasattr(os, "register_at_fork"):  # every system but Windows, which has no fork
    os.register_at_fork(after_in_child=_forked)
