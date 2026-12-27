"""One connection, in both forms: bytes, with or without TLS, on a socket.

A server that refuses a large body answers and closes. Then a write fails while the answer already waits in the
socket. The streams of asyncio close the socket at that moment, and TLS on a socket reads nothing more after it.
Both would lose the answer. So the async form uses the socket itself, and TLS works in memory in both.

TLS speaks by itself too: it answers a server that asks for a certificate, for new keys, or for another handshake.
So after every step of it, what it has put out is sent. After a write that did not end, nothing is sent any more.
"""

from __future__ import annotations

import asyncio
import selectors
import socket
import ssl
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from typing import Any

import httpcore

PIECE = 1 << 14  # of what is sent: one record of TLS
TAKEN = 1 << 16  # at most, from the socket at once
HEAD_START = 0.25  # seconds that an address of a name has before the next one is tried beside it (RFC 8305)
BOTH = selectors.EVENT_READ | selectors.EVENT_WRITE


class Tls:
    """TLS in memory: what goes in and out are bytes, and somebody else moves them."""

    def __init__(self, context: ssl.SSLContext, name: str | None) -> None:
        self._in, self._out = ssl.MemoryBIO(), ssl.MemoryBIO()
        self.inside = context.wrap_bio(self._in, self._out, server_hostname=name)

    def seal(self, data: memoryview) -> int:
        """How much of the data it took. 0 when more must come first: the server shakes hands again."""
        try:
            return self.inside.write(data)
        except ssl.SSLWantReadError:
            return 0

    def speaks(self) -> bool:
        """Whether it has something to send."""
        return self._out.pending > 0

    def out(self) -> bytes:
        return self._out.read()

    def came(self, data: bytes) -> None:
        if data:
            self._in.write(data)
        else:
            self._in.write_eof()

    def read(self, most: int) -> bytes | None:
        """What the server said, b"" at the end, or None when more must come first."""
        try:
            return self.inside.read(most)
        except ssl.SSLWantReadError:
            return None
        except (ssl.SSLZeroReturnError, ssl.SSLEOFError):
            return b""

    def shaken(self) -> bool:
        """Whether the handshake is over. Otherwise more must come first."""
        try:
            self.inside.do_handshake()
        except ssl.SSLWantReadError:
            return False
        return True

    def left(self) -> bool:
        """Whether something came that nobody read."""
        return bool(self.inside.pending() or self._in.pending)


def _readable(connection: socket.socket) -> bool:
    if connection.fileno() < 0:
        return True
    with selectors.DefaultSelector() as selector:
        selector.register(connection, selectors.EVENT_READ)
        return bool(selector.select(0))


def _left(end: float | None) -> float | None:
    if end is None:
        return None
    left = end - time.monotonic()
    if left <= 0:
        raise socket.timeout
    return left


def _socket(family: int, options: Iterable[Any]) -> socket.socket:
    connection = socket.socket(family, socket.SOCK_STREAM)
    try:
        connection.setblocking(False)
        connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        for option in options:
            connection.setsockopt(*option)
    except BaseException:
        connection.close()
        raise
    return connection


class _Line:
    """What the two forms share."""

    def __init__(self, connection: socket.socket, tls: Tls | None = None) -> None:
        self._socket = connection
        self._tls = tls
        self._cut = False  # a write did not end: what follows would stand in the middle of it, so nothing does

    def get_extra_info(self, info: str) -> Any:
        if info == "socket":
            return self._socket
        if info == "ssl_object":
            return None if self._tls is None else self._tls.inside
        if info == "is_readable":  # a closed one counts as readable
            return (self._tls is not None and self._tls.left()) or _readable(self._socket)
        return None

    def _last_word(self) -> None:
        """TLS gave up and says why, for example that it does not trust the server. The socket takes that at once or
        not at all."""
        if self._tls is not None and self._tls.speaks() and not self._cut:
            self._cut = True
            self._socket.settimeout(0)
            try:
                self._socket.send(self._tls.out())
            except OSError:
                pass


class Line(_Line, httpcore.NetworkStream):
    """The blocking form. One thread uses it, and another one may close it."""

    def __init__(self, connection: socket.socket, tls: Tls | None = None) -> None:
        super().__init__(connection, tls)
        self._unsent = memoryview(b"")  # that the socket did not take yet
        self._lock = threading.Lock()  # for the two below
        self._used = False  # a thread may wait on the socket now
        self._ended = False

    @contextmanager
    def _use(self) -> Iterator[None]:
        with self._lock:
            if self._ended:
                raise httpcore.ReadError("the connection was closed")
            self._used = True
        try:
            yield
        finally:
            with self._lock:
                self._used = False
                if self._ended:
                    self._socket.close()

    def close(self) -> None:
        """A thread that waits on the socket is woken, and closes it itself. If it were closed under that thread, the
        thread would not wake on macOS, and its number could already be that of another connection."""
        with self._lock:
            self._ended = True
            try:
                self._socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            if not self._used:
                self._socket.close()

    def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        with self._use():
            data = self._read(max_bytes, timeout)
        return data

    def _read(self, max_bytes: int, timeout: float | None) -> bytes:
        end = None if timeout is None else time.monotonic() + timeout
        failure: type[Exception] = httpcore.ReadError
        try:
            while True:
                if self._tls is None:
                    return self._take(max_bytes, end)
                data = self._tls.read(max_bytes)
                self._push()
                if data is not None:
                    return data
                self._tls.came(self._take(TAKEN, end))
        except socket.timeout:
            failure = httpcore.ReadTimeout
        except OSError:
            self._last_word()
        raise failure("the connection broke")

    def _take(self, most: int, end: float | None) -> bytes:
        """Waits for something to come. What the socket did not take yet goes out meanwhile: the server may wait for it."""
        if self._unsent and not self._cut:
            with selectors.DefaultSelector() as selector:
                selector.register(self._socket, BOTH)
                while self._unsent and not self._cut:
                    found = selector.select(_left(end))
                    if found and found[0][1] & selectors.EVENT_READ:
                        break
                    self._push()
        self._socket.settimeout(_left(end))
        return self._socket.recv(most)

    def _speaks(self) -> bool:
        return bool(self._unsent) or (self._tls is not None and self._tls.speaks())

    def _push(self) -> None:
        """Sends what TLS has put out, as far as the socket takes it now. A failure is not told: an answer may still
        wait in the socket."""
        if self._cut or not self._speaks():
            return
        self._socket.settimeout(0)
        try:
            while self._speaks():
                if not self._unsent and self._tls is not None:
                    self._unsent = memoryview(self._tls.out())
                self._unsent = self._unsent[self._socket.send(self._unsent):]
        except BlockingIOError:
            pass
        except OSError:
            self._cut = True

    def talk(self, data: bytes, wait: Callable[[], float | None], heard: Callable[[bytes], bool]) -> type[Exception] | None:
        """Sends, and hands on at the same time what comes. It stops when `heard` says so. Gives what went wrong."""
        with self._use():
            failure = self._talk(data, wait, heard)
        return failure

    def _talk(self, data: bytes, wait: Callable[[], float | None], heard: Callable[[bytes], bool]) -> type[Exception] | None:
        if self._cut:
            return httpcore.WriteError
        self._cut = True  # until all of it is out
        rest = memoryview(data)
        self._socket.settimeout(0)
        with selectors.DefaultSelector() as selector:
            selector.register(self._socket, BOTH)
            while rest or self._speaks():
                left = wait()  # the clock is asked before each piece
                try:
                    # Before each piece, and not only when the selector says so: on macOS it may name one of the two.
                    if any(map(heard, self._came())):
                        return httpcore.WriteError
                    if not self._unsent:
                        rest = self._next(rest)
                    if self._unsent:
                        self._unsent = self._unsent[self._socket.send(self._unsent):]
                        continue
                    selector.modify(self._socket, selectors.EVENT_READ)  # TLS waits for the server
                except BlockingIOError:
                    pass
                except OSError:
                    return httpcore.WriteError
                if not selector.select(left):
                    return httpcore.WriteTimeout
                selector.modify(self._socket, BOTH)
        self._cut = False
        return None

    def _next(self, rest: memoryview) -> memoryview:
        """Makes the next piece ready to be sent. Gives what is left after it."""
        if self._tls is None:
            self._unsent = rest[:PIECE]
            return rest[PIECE:]
        rest = rest[self._tls.seal(rest[:PIECE]) if rest else 0:]
        self._unsent = memoryview(self._tls.out())
        return rest

    def _came(self) -> Iterator[bytes]:
        """What has arrived by now."""
        while True:
            try:
                data = self._socket.recv(TAKEN)
            except BlockingIOError:
                return
            if self._tls is None:
                yield data
            else:
                self._tls.came(data)
                while said := self._tls.read(TAKEN):
                    yield said
                if said is not None:
                    yield said
            if not data:
                raise ConnectionResetError

    def write(self, buffer: bytes, timeout: float | None = None) -> None:
        if failure := self.talk(buffer, lambda: timeout, lambda _: False):
            raise failure("the request could not be sent")

    def start_tls(self, ssl_context: ssl.SSLContext, server_hostname: str | None = None, timeout: float | None = None) -> Line:
        end = None if timeout is None else time.monotonic() + timeout
        failure: type[Exception] = httpcore.ConnectError
        try:
            tls = Tls(ssl_context, server_hostname)
            line = Line(self._socket, tls)
            try:
                while not tls.shaken():
                    line._push()
                    tls.came(line._take(TAKEN, end))
            except ssl.SSLError:
                line._last_word()
                raise
            line._push()
            if not line._cut:
                return line
        except socket.timeout:
            failure = httpcore.ConnectTimeout
        except OSError:
            pass
        except BaseException:
            self._socket.close()
            raise
        self._socket.close()
        raise failure("no TLS with the server")


def dial(addresses: list[str], port: int, timeout: float | None, options: Iterable[Any]) -> Line:
    """A connection to the first address that takes one. Each has a head start before the next, and those that have
    not answered are tried on beside it."""
    end = None if timeout is None else time.monotonic() + timeout
    failure: type[Exception] = httpcore.ConnectError
    waiting = list(addresses)
    with selectors.DefaultSelector() as selector:
        try:
            while waiting or selector.get_map():
                if waiting and (begun := _begin(waiting.pop(0), port, options)):
                    selector.register(begun, selectors.EVENT_WRITE)
                left = _left(end)
                if waiting:
                    left = HEAD_START if left is None else min(left, HEAD_START)
                for key, _ in selector.select(left) if selector.get_map() else ():
                    connection = key.fileobj
                    assert isinstance(connection, socket.socket)
                    selector.unregister(connection)
                    if connection.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR) == 0:
                        return Line(connection)
                    connection.close()
        except socket.timeout:
            failure = httpcore.ConnectTimeout
        finally:
            for key in list(selector.get_map().values()):
                assert isinstance(key.fileobj, socket.socket)
                key.fileobj.close()
    raise failure("no connection to the server")


def _begin(address: str, port: int, options: Iterable[Any]) -> socket.socket | None:
    """A socket that is being connected, or None when that failed at once."""
    try:
        connection = _socket(socket.AF_INET6 if ":" in address else socket.AF_INET, options)
    except OSError:
        return None
    try:
        connection.connect((address, port))
    except BlockingIOError:
        pass
    except OSError:
        connection.close()
        return None
    return connection


async def end(task: asyncio.Future[Any]) -> None:
    """Stops a task and waits until it is off the socket. Its error is seen, so that asyncio does not print it."""
    if not task.done():
        task.cancel()
        await asyncio.wait([task])
    if not task.cancelled():
        task.exception()


class AsyncLine(_Line, httpcore.AsyncNetworkStream):
    """The async form. It may be read and written at the same time, each by one task. Its waits have no limit of their
    own: the time limit is that of the task around the call."""

    def __init__(self, connection: socket.socket, tls: Tls | None = None) -> None:
        super().__init__(connection, tls)
        self._sending = asyncio.Lock()  # one task at a time gives bytes to the socket
        self._moved = asyncio.Event()  # something came from the server
        self._pushing: asyncio.Future[None] | None = None  # sends what TLS says while the call reads

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        loop = asyncio.get_running_loop()
        try:
            while True:
                if self._tls is None:
                    return await loop.sock_recv(self._socket, max_bytes)
                data = self._tls.read(max_bytes)
                self._push()
                if data is not None:
                    return data
                self._tls.came(await loop.sock_recv(self._socket, TAKEN))
                self._moved.set()
        except OSError:
            if not self._sending.locked():
                self._last_word()
        raise httpcore.ReadError("the connection broke")

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        """Somebody must read meanwhile: TLS may have to hear from the server before it takes the next piece."""
        try:
            if self._cut:
                raise ConnectionResetError
            if self._tls is None:
                await asyncio.get_running_loop().sock_sendall(self._socket, buffer)
                return
            rest = memoryview(buffer)
            while rest:
                self._moved.clear()
                taken = self._tls.seal(rest)
                rest = rest[taken:]
                await self._send()
                if not taken:
                    await self._moved.wait()
            return
        except OSError:
            self._cut = True
        except BaseException:
            self._cut = True
            raise
        raise httpcore.WriteError("the request could not be sent")

    async def _send(self) -> None:
        """Sends what TLS has put out, also what it puts out meanwhile."""
        assert self._tls is not None
        async with self._sending:
            while not self._cut:
                data = self._tls.out()
                if not data:
                    return
                try:
                    await asyncio.get_running_loop().sock_sendall(self._socket, data)
                except BaseException:
                    self._cut = True
                    raise
        raise ConnectionResetError

    def _push(self) -> None:
        """Sends what TLS says, beside the reading: the server may first want to be read before it takes it."""
        assert self._tls is not None
        if self._tls.speaks() and not self._cut and (self._pushing is None or self._pushing.done()):
            self._pushing = asyncio.ensure_future(self._try_to_send())

    async def _try_to_send(self) -> None:
        try:
            await self._send()
        except OSError:
            pass  # an answer may still wait in the socket

    async def aclose(self) -> None:
        self._cut = True
        try:
            if self._pushing is not None:
                await end(self._pushing)
        finally:
            self._socket.close()
        await asyncio.sleep(0)  # the loop ends what httpcore left open, before the caller may stop it

    async def start_tls(
        self, ssl_context: ssl.SSLContext, server_hostname: str | None = None, timeout: float | None = None
    ) -> AsyncLine:
        failure: type[Exception] = httpcore.ConnectError
        try:
            line = AsyncLine(self._socket, Tls(ssl_context, server_hostname))
            await asyncio.wait_for(line._shake(), timeout)
            return line
        except asyncio.TimeoutError:  # before OSError, which it is from Python 3.11 on
            failure = httpcore.ConnectTimeout
        except OSError:
            pass
        except BaseException:
            self._socket.close()
            raise
        self._socket.close()
        raise failure("no TLS with the server")

    async def _shake(self) -> None:
        assert self._tls is not None
        loop = asyncio.get_running_loop()
        try:
            while not self._tls.shaken():
                await self._send()
                self._tls.came(await loop.sock_recv(self._socket, TAKEN))
        except ssl.SSLError:
            self._last_word()
            raise
        await self._send()


async def connect(host: str, port: int, timeout: float | None, options: Iterable[Any]) -> AsyncLine:
    """The async form of `dial`, with the search for the addresses of the name."""
    loop = asyncio.get_running_loop()
    until = None if timeout is None else loop.time() + timeout
    failure: type[Exception] = httpcore.ConnectError
    found: list[Any] = []
    try:
        found = await asyncio.wait_for(loop.getaddrinfo(host, port, type=socket.SOCK_STREAM), timeout)
    except asyncio.TimeoutError:
        failure = httpcore.ConnectTimeout
    except (OSError, UnicodeError):
        pass
    waiting = list(dict.fromkeys((family, address) for family, _, _, _, address in found))
    tries: set[asyncio.Future[socket.socket]] = set()
    try:
        while waiting or tries:
            if waiting:
                tries.add(asyncio.ensure_future(_reach(*waiting.pop(0), options)))
            left = None if until is None else until - loop.time()
            if left is not None and left <= 0:
                failure = httpcore.ConnectTimeout
                break
            if waiting:
                left = HEAD_START if left is None else min(left, HEAD_START)
            done, _ = await asyncio.wait(tries, timeout=left, return_when=asyncio.FIRST_COMPLETED)
            for one in done:
                tries.discard(one)
                if one.exception() is None:
                    return AsyncLine(one.result())
    finally:
        for one in tries:
            await end(one)
            if not one.cancelled() and one.exception() is None:
                one.result().close()  # two answered at the same time
    raise failure("no connection to the server")


async def _reach(family: int, address: Any, options: Iterable[Any]) -> socket.socket:
    connection = _socket(family, options)
    try:
        await asyncio.get_running_loop().sock_connect(connection, address)
    except BaseException:
        connection.close()
        raise
    return connection
