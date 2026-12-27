"""Keeps the calls of this library out of the logs of the library below it.

httpcore logs the headers of an answer at the level debug. They can name a user's file, and a server may
repeat a request in them. Only our own calls are left out: other users of httpcore keep their log.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

_ours: ContextVar[bool] = ContextVar("odin_quiet", default=False)


def _keep(record: logging.LogRecord) -> bool:
    return not _ours.get()


for _name in ("connection", "http11", "http2", "proxy", "socks"):
    logging.getLogger(f"httpcore.{_name}").addFilter(_keep)


@contextmanager
def quiet() -> Iterator[None]:
    token = _ours.set(True)
    try:
        yield
    finally:
        _ours.reset(token)
