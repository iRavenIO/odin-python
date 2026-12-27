"""The connections. They add bounds and checks that httpx does not have.

The rule for all of them: **a connection is used again only when its request was sent whole (for a chunked body: the
final chunk included) and its answer was read whole. In every other case it is closed, at once, and never returned to
the pool. When in doubt, close.** Otherwise the next request, with its key, could stand inside the body of the last
one. httpcore cannot be asked: it counts a request as sent before its last piece is written. So `Heads` follows both
directions, and a connection that is not clean refuses the next request by itself, before a byte of it is written.

- An answer of success (2xx) that comes before the request was sent whole is no success, but an error.
- Closing the client ends the calls that wait, with an error of the library. A task that nobody cancelled never sees a
  `CancelledError`, and one that was cancelled does.
- The blocking form: every wait on a socket ends with the time limit of the call. httpx has only a limit
  for one wait, so a server that sends a byte now and then would hold a call for as long as it likes.
- Both forms: a server may send only so many interim answers (1xx) before the answer itself.
- Both forms: a connection on which something came after the end of an answer is closed and not used again.
- Both forms: an answer that comes while a request is still being sent ends the sending, and is read.
- Both forms: a forked process uses no connection of its parent (`_fork.py`).

httpx uses httpcore for its connections; the classes here plug into the place httpcore has for this.
"""

from __future__ import annotations

import asyncio
import re
import socket
import ssl
import threading
import time
import weakref
from collections.abc import Callable, Coroutine, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

import httpcore
import httpx

from . import _wire
from ._fork import Known, Part, cut, dead, keep, known, usable

# The same as in pyproject.toml; a test compares them.
SUPPORTED = "httpx>=0.29.0,<0.29.1 and httpcore>=1.0.9,<1.0.10"
MOST_INTERIM = 20
MOST_EARLY = 100_000  # bytes before the end of a head; h11 takes no more either
PIECE = 1 << 18  # that the async form sends before it begins the next
HEAD_END = re.compile(rb"\n\r?\n")  # as h11 reads it
LINE_END = re.compile(rb"\n")
STATUS = re.compile(rb"HTTP/\d\.\d (\d\d\d)")
CODING = re.compile(rb"(?im)^transfer-encoding:(.*)$")
LENGTH = re.compile(rb"(?im)^content-length:(.*)$")
FINAL = b"0\r\n\r\n"  # the end of a chunked body, as h11 writes it, in a piece of its own
CHUNK = re.compile(rb"([0-9a-fA-F]{1,16})[ \t]*(?:;[^\n]*)?\r?\n")

# What is left of the call that this thread makes, in seconds. None is no limit.
_left: ContextVar[Callable[[], float | None] | None] = ContextVar("odin_left", default=None)


@contextmanager
def limited(left: Callable[[], float | None]) -> Iterator[None]:
    token = _left.set(left)
    try:
        yield
    finally:
        _left.reset(token)


def _shorter(timeout: float | None, late: type[Exception]) -> float | None:
    """The time one wait may take: not longer than the whole call still has."""
    ask = _left.get()
    left = None if ask is None else ask()
    if left is None:
        return timeout
    if left <= 0:
        raise late("the time limit of the call")
    return left if timeout is None else min(timeout, left)


class Closed(httpcore.ReadError):
    """The client was closed while a call waited, or before it began."""


class Unfinished(httpcore.RemoteProtocolError):
    """The server said yes before it had the whole request."""


def why(error: httpx.RequestError) -> str:
    """The reason of a failure after which nothing is sent again, or "" for any other. httpx puts its own error
    around ours."""
    cause = error.__cause__
    return "closed" if isinstance(cause, Closed) else "unfinished" if isinstance(cause, Unfinished) else ""


class Heads:
    """Follows the requests and the answers of one connection as far as their ends.

    It counts the interim answers, and it cuts off what comes after the end of an answer. h11 would keep
    such a rest and read it as the answer to the next request, which may be that of another user.
    """

    def __init__(self) -> None:
        self._writing = False  # a part of the request is being sent, or its sending failed
        self._begun = False  # the next part belongs to the body
        self._owed: int | None = 0  # what is missing of the body; None until the final chunk
        self._part = "head"  # then length, size, data, trailer, done; or unknown, when only a close can end it
        self._used = False
        self._more = False  # something came after the end of an answer
        self.answered = False  # the head of the answer has come
        self._status = b""
        self._head_only = False
        self._interim = 0
        self._need = 0
        self._text = bytearray()  # a head or a line that has not ended

    @property
    def whole(self) -> bool:
        """Whether the request was sent to its end."""
        return self._owed == 0 and not self._writing

    @property
    def clean(self) -> bool:
        """Whether the connection may be used again: it is new, or both sides came to their ends, and nothing more."""
        return not self._used or (self.whole and self._part == "done" and not self._more)

    def asked(self, data: bytes) -> None:
        """A part of a request will be sent: its head, a piece of its body, or the final chunk. Interim answers may
        come between them. After a part that failed nothing is sent, and a new request needs a clean connection."""
        if self._writing or (self.whole and not self.clean):
            raise httpcore.ConnectionNotAvailable  # httpcore closes this connection, and takes another one
        if self.whole:
            self._begun, self._used, self.answered = False, True, False
            self._head_only = data[:5] == b"HEAD "
            self._part, self._interim, self._status = "head", 0, b""
            self._text.clear()
        self._writing = True

    def sent(self, data: bytes) -> None:
        """All of that part is out."""
        self._writing = False
        if not self._begun:
            self._begun = True
            length = LENGTH.search(data)
            self._owed = None if CODING.search(data) else int(length[1]) if length else 0
        elif self._owed is not None:
            self._owed -= len(data)
        elif data == FINAL:
            self._owed = 0

    def believed(self, data: bytes) -> bytes:
        """The data, unless it is a yes to a request that was not sent whole."""
        if self._status[:1] == b"2" and not self.whole:
            raise Unfinished("the server answered before it had the whole request")
        return data

    def got(self, data: bytes) -> bytes:
        """What of the data belongs to the answer."""
        at = 0
        while at < len(data) and self._part != "unknown":
            if self._part == "done":
                self._more = True
                return data[:at]
            if self._part in ("length", "data"):
                step = min(self._need, len(data) - at)
                self._need -= step
                at += step
                if not self._need:
                    self._part = "done" if self._part == "length" else "size"
            else:
                at = self._words(data, at)
        return data

    def _words(self, data: bytes, at: int) -> int:
        """Reads on in a head or a line; gives the place behind it."""
        before = len(self._text)
        self._text += data[at:]
        end = (HEAD_END if self._part == "head" else LINE_END).search(self._text, max(0, before - 3))
        if end is None:
            return len(data)
        cut = end.end()
        text = bytes(self._text[:cut])
        del end  # it holds the buffer, which could not shrink
        self._text.clear()
        if self._part == "head":
            self._begin(text)
        elif self._part == "trailer":
            self._part = "trailer" if text.strip(b"\r\n") else "done"
        else:
            size = CHUNK.fullmatch(text)
            self._need = int(size[1], 16) + 2 if size else 0  # with the line end behind the chunk
            self._part = "unknown" if not size else "trailer" if self._need == 2 else "data"
        return at + cut - before

    def _begin(self, head: bytes) -> None:
        status = STATUS.match(head)
        if status and status[1].startswith(b"1"):
            self._interim += 1
            if self._interim > MOST_INTERIM:
                raise httpcore.RemoteProtocolError("too many interim answers")
            return
        self.answered = True
        self._status = status[1] if status else b""
        coding = [value.strip().lower() for value in CODING.findall(head)]
        lengths = LENGTH.findall(head)
        if self._head_only or (status and status[1] in (b"204", b"304")):
            self._part = "done"
        elif coding:
            self._part = "size" if coding == [b"chunked"] else "unknown"
        elif len(lengths) == 1 and re.fullmatch(rb"\d{1,18}", lengths[0].strip()):
            self._need = int(lengths[0])
            self._part = "length" if self._need else "done"
        else:
            self._part = "unknown"


def _descriptor(stream: httpcore.NetworkStream | httpcore.AsyncNetworkStream) -> int:
    connection = stream.get_extra_info("socket")
    return -1 if connection is None else int(connection.fileno())


class Early:
    """What arrives while a request is still being sent. The answer itself ends the sending: the server has decided.
    httpcore takes a `WriteError` as that end, and reads the answer. An interim answer does not end it."""

    def __init__(self, heads: Heads) -> None:
        self._heads = heads
        self._kept = bytearray()
        self.over = False  # nothing more of this request is sent

    def came(self, data: bytes) -> bool:
        """Whether nothing more is sent: the answer began, the server closed, or it says too much without a head."""
        self._kept += self._heads.got(data)
        self.over = self._heads.answered or not data or len(self._kept) > MOST_EARLY
        return self.over

    def take(self) -> bytes:
        kept = bytes(self._kept)
        self._kept.clear()
        self.over = False
        return kept


class Streams(weakref.WeakSet[Any]):
    """The connections of one client: for a fork, and for its end."""

    def __init__(self) -> None:
        super().__init__()
        self.closed = False
        self._steps: set[asyncio.Future[Any]] = set()  # connections that are being made, in the async form

    @contextmanager
    def open(self) -> Iterator[None]:
        """What fails inside because the client was closed says so. A cancellation goes through as it is."""
        if not self.closed:
            try:
                yield
            except (httpcore.NetworkError, httpcore.ProtocolError, httpcore.TimeoutException):
                if not self.closed:
                    raise
            else:
                if not self.closed:
                    return
        raise Closed("the client was closed")

    async def step(self, work: Coroutine[Any, Any, _wire.AsyncLine]) -> _wire.AsyncLine:
        """Waits for a step on the way to a connection, which the end of the client ends too."""
        if self.closed:
            work.close()
            raise Closed("the client was closed")
        task = asyncio.ensure_future(work)
        self._steps.add(task)
        taken = False
        try:
            await asyncio.wait([task])
            taken = not task.cancelled() and not self.closed
        finally:
            self._steps.discard(task)
            await _wire.end(task)
            if not taken and not task.cancelled() and task.exception() is None:
                await task.result().aclose()
        if not taken:
            raise Closed("the client was closed")
        return task.result()

    async def end(self) -> None:
        self.closed = True
        for task in list(self._steps):
            await _wire.end(task)


class Stream(httpcore.NetworkStream, Part):
    def __init__(self, inner: _wire.Line, all_streams: Streams) -> None:
        self._inner = inner
        self._heads = Heads()
        self._early = Early(self._heads)
        self._all = all_streams
        self._all.add(self)

    def descriptor(self) -> int:
        return _descriptor(self._inner)

    def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        usable(self)
        with self._all.open():
            data = self._early.take()
            if not data:
                data = self._heads.got(self._inner.read(max_bytes, _shorter(timeout, httpcore.ReadTimeout)))
            data = self._heads.believed(data)
        return data

    def write(self, buffer: bytes, timeout: float | None = None) -> None:
        """Sends, and looks at the same time whether something comes back."""
        usable(self)
        if not buffer:
            return
        with self._all.open():
            self._heads.asked(buffer)
            failure = self._inner.talk(buffer, lambda: _shorter(timeout, httpcore.WriteTimeout), self._early.came)
            if failure is not None:
                raise failure("the request could not be sent")
            self._heads.sent(buffer)

    def close(self) -> None:
        if not dead(self):
            self._inner.close()

    def start_tls(
        self, ssl_context: ssl.SSLContext, server_hostname: str | None = None, timeout: float | None = None
    ) -> httpcore.NetworkStream:
        try:
            with self._all.open():
                line = self._inner.start_tls(ssl_context, server_hostname, _shorter(timeout, httpcore.ConnectTimeout))
            return Stream(line, self._all)
        except BaseException:
            self._inner.close()
            raise

    def get_extra_info(self, info: str) -> Any:
        if info == "is_readable" and not self._heads.clean:
            return True  # httpcore asks this before it uses a connection again, and closes a readable one
        return self._inner.get_extra_info(info)


class Backend(httpcore.NetworkBackend):
    def __init__(self) -> None:
        self.streams = Streams()

    def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[Any] | None = None,
    ) -> httpcore.NetworkStream:
        line = None
        try:
            with self.streams.open():
                wait = _shorter(timeout, httpcore.ConnectTimeout)
                begun = time.monotonic()
                addresses = _look_up(host, port, wait)
                left = None if wait is None else wait - (time.monotonic() - begun)
                line = _wire.dial(addresses, port, left, socket_options or ())
            return Stream(line, self.streams)
        except Closed:
            if line is not None:
                line.close()
            raise


def _look_up(host: str, port: int, wait: float | None) -> list[str]:
    """The addresses of a name. The system's call has no time limit, so it runs in a thread of its own."""
    found: list[str] = []

    def ask() -> None:
        try:
            for *_, address in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM):
                if str(address[0]) not in found:
                    found.append(str(address[0]))
        except (OSError, UnicodeError):
            pass

    asking = threading.Thread(target=ask, name="odin-look-up", daemon=True)
    asking.start()
    asking.join(wait)
    if asking.is_alive():
        raise httpcore.ConnectTimeout("the name was not found in time")
    return found


class AsyncStream(httpcore.AsyncNetworkStream, Part):
    """What waits on the socket are tasks of its own. `aclose` ends them, and the call that waited for one gets an
    error: only the cancellation of its own task may reach it as such."""

    def __init__(self, inner: Any, all_streams: Streams) -> None:
        self._inner = inner
        self._heads = Heads()
        self._early = Early(self._heads)
        # What is being read. A write begins it and a read may end it. It is not cancelled while the connection is
        # used, because what it had taken from the socket would be lost.
        self._reading: asyncio.Future[bytes] | None = None
        self._sending: asyncio.Future[None] | None = None
        self._closed = False
        self._all = all_streams
        self._all.add(self)

    def descriptor(self) -> int:
        return _descriptor(self._inner)

    def _listen(self) -> asyncio.Future[bytes]:
        if self._reading is None:
            self._reading = asyncio.ensure_future(self._inner.read(1 << 16))
        return self._reading

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        usable(self)
        with self._all.open():
            data = self._early.take()
            if not data:
                if self._closed:
                    raise httpcore.ReadError("the connection was closed")
                reading = self._listen()
                done, _ = await asyncio.wait([reading], timeout=timeout)
                if not done:
                    raise httpcore.ReadTimeout("nothing came in time")
                self._reading = None
                if reading.cancelled():
                    raise httpcore.ReadError("the connection was closed")
                data = self._heads.got(reading.result())
            data = self._heads.believed(data)
        return data

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        """Sends, and looks at the same time whether something comes back."""
        usable(self)
        if not buffer:
            return
        with self._all.open():
            self._heads.asked(buffer)
            rest = memoryview(buffer)
            while rest:
                if self._early.over or self._heard() or self._closed:
                    raise httpcore.WriteError("the answer came first")
                sending = self._sending = asyncio.ensure_future(self._inner.write(bytes(rest[:PIECE])))
                try:
                    while not sending.done():
                        both: list[asyncio.Future[Any]] = [sending, self._listen()]
                        done, _ = await asyncio.wait(both, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
                        if not done:
                            raise httpcore.WriteTimeout("the request could not be sent")
                        # An answer beside a piece that is out ends only what is left, and there may be nothing left.
                        if self._heard() and not sending.done():
                            raise httpcore.WriteError("the request could not be sent")
                finally:
                    await _wire.end(sending)
                if sending.cancelled() or sending.exception() is not None:
                    raise httpcore.WriteError("the request could not be sent")
                rest = rest[PIECE:]
            self._heads.sent(buffer)

    def _heard(self) -> bool:
        """Takes what came. Whether nothing more is sent."""
        reading = self._reading
        if reading is None or not reading.done():
            return False
        self._reading = None
        # After an error `read` tries once more: the system names a break once, and may still have the answer.
        return reading.cancelled() or reading.exception() is not None or self._early.came(reading.result())

    async def aclose(self) -> None:
        if not dead(self):
            self._closed = True
            try:
                for task in (self._sending, self._reading):
                    if task is not None:
                        await _wire.end(task)
            finally:
                await self._inner.aclose()

    async def start_tls(
        self, ssl_context: ssl.SSLContext, server_hostname: str | None = None, timeout: float | None = None
    ) -> httpcore.AsyncNetworkStream:
        try:
            return AsyncStream(await self._all.step(self._inner.start_tls(ssl_context, server_hostname, timeout)), self._all)
        except BaseException:
            await self._inner.aclose()  # also when the step was ended before it began
            raise

    def get_extra_info(self, info: str) -> Any:
        if info == "is_readable" and not self._heads.clean:
            return True  # httpcore asks this before it uses a connection again, and closes a readable one
        return self._inner.get_extra_info(info)


class AsyncBackend(httpcore.AsyncNetworkBackend):
    """Its time limit is that of the task around the call, so it needs none of its own."""

    def __init__(self) -> None:
        self.streams = Streams()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        with self.streams.open():
            line = await self.streams.step(_wire.connect(host, port, timeout, socket_options or ()))
        return AsyncStream(line, self.streams)


LIMITS: dict[str, Any] = {"max_connections": 100, "max_keepalive_connections": 20, "keepalive_expiry": 5.0}


def _check(transport: object, pool: type[object]) -> None:
    """Without this, another httpx would run with no time limit and no bound, and nobody would see it."""
    found = getattr(transport, "_pool", None)
    if not isinstance(found, pool) or not hasattr(found, "_network_backend"):
        raise RuntimeError(
            f"{type(transport).__name__} has no _pool of the type httpcore.{pool.__name__} with a _network_backend, "
            f"so the limits of a call would not hold. Supported: {SUPPORTED}. "
            f"Installed: httpx {httpx.__version__} and httpcore {httpcore.__version__}"
        )


class Connections(httpx.HTTPTransport, Known):
    """httpx's transport over our connections. Its translation of httpcore's errors stays."""

    def __init__(self, verify: ssl.SSLContext | None) -> None:
        context = verify or httpx.create_ssl_context(trust_env=False)
        super().__init__(verify=context, trust_env=False)
        _check(self, httpcore.ConnectionPool)
        self._context = context
        self._begin()
        known(self)

    def _begin(self, closed: bool = False) -> None:
        backend = Backend()
        self._streams = backend.streams
        self._streams.closed = closed
        self._pool = httpcore.ConnectionPool(ssl_context=self._context, network_backend=backend, **LIMITS)

    def parts(self) -> Iterable[Part]:
        return list(self._streams)

    def forked(self) -> None:
        keep(self._pool)
        for stream in self.parts():
            cut(stream.descriptor())
        self._begin(self._streams.closed)

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        usable(self)
        return super().handle_request(request)

    def close(self) -> None:
        """Ends the calls that wait in other threads."""
        if not dead(self):
            self._streams.closed = True
            super().close()


class AsyncConnections(httpx.AsyncHTTPTransport, Known):
    """The async form of `Connections`."""

    def __init__(self, verify: ssl.SSLContext | None) -> None:
        context = verify or httpx.create_ssl_context(trust_env=False)
        super().__init__(verify=context, trust_env=False)
        _check(self, httpcore.AsyncConnectionPool)
        self._context = context
        self._begin()
        known(self)

    def _begin(self, closed: bool = False) -> None:
        backend = AsyncBackend()
        self._streams = backend.streams
        self._streams.closed = closed
        self._pool = httpcore.AsyncConnectionPool(ssl_context=self._context, network_backend=backend, **LIMITS)

    def parts(self) -> Iterable[Part]:
        return list(self._streams)

    def forked(self) -> None:
        keep(self._pool)
        for stream in self.parts():
            cut(stream.descriptor())
        self._begin(self._streams.closed)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        usable(self)
        return await super().handle_async_request(request)

    async def aclose(self) -> None:
        """Ends the calls that wait in other tasks."""
        if not dead(self):
            await self._streams.end()
            await super().aclose()
