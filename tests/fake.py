"""A fake installation on a real socket, and one way to call both forms of the library."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import select
import signal
import socket
import ssl
import threading
import traceback
import warnings
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

from iraven_odin import AsyncOdin, Odin

# Made up for these tests.
KEY = "odk_01testtesttesttesttesttest_abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQ"


@dataclass
class Reply:
    status: int = 200
    body: bytes | str = "{}"
    headers: dict[str, str] = field(default_factory=dict)
    # With pieces the answer is chunked. `end`: "whole" ends it, "cut" closes the connection in the
    # middle, "hold" waits until the caller goes, "endless" repeats the last piece until then.
    pieces: list[bytes] | None = None
    end: str = "whole"
    # Sent before the answer: this many interim answers, or the answer byte by byte with pauses.
    interim: int = 0
    slow: bool = False
    slow_reader: bool = False  # takes the body of the request a little at a time
    extra: bytes = b""  # sent in one piece with the end of the answer
    after: threading.Event | None = None  # the answer waits for this
    pause: threading.Event | None = None  # the last piece waits for this
    echo: bool = False  # the body names the connection and the path that was asked for
    framed: bool = True  # False: neither a length nor chunks, the end is the end of the connection


DROP = Reply(status=0)
HOLD = Reply(status=-1)


@dataclass
class Seen:
    method: str
    url: str
    headers: dict[str, str]
    body: bytes


class Server:
    """Gives the replies in turn, and the last one from then on."""

    def __init__(self, *replies: Reply, tls: ssl.SSLContext | None = None) -> None:
        self.tls = tls
        self.replies = replies
        self.seen: list[Seen] = []
        self.ended = threading.Event()  # a connection came to its end
        self.gone = threading.Event()  # a caller went while an answer was held or endless
        self.finished = threading.Event()  # a slow part came to its end with the caller still there
        self.lock = threading.Lock()
        self.socket = socket.create_server(("127.0.0.1", 0))
        self.url = f"http{'s' if tls else ''}://127.0.0.1:{self.socket.getsockname()[1]}"
        self.open: list[socket.socket] = []
        threading.Thread(target=self.accept, daemon=True).start()

    def close(self) -> None:
        with self.lock:
            for one in [self.socket, *self.open]:
                try:
                    one.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                one.close()

    def accept(self) -> None:
        while True:
            try:
                connection, _ = self.socket.accept()
            except OSError:
                return
            with self.lock:
                self.open.append(connection)
                number = len(self.open)
            threading.Thread(target=self.serve, args=(connection, number), daemon=True).start()

    def serve(self, connection: socket.socket, number: int) -> None:
        try:
            if self.tls:
                connection = self.tls.wrap_socket(connection, server_side=True)
            with connection, connection.makefile("rb") as reader:
                while self.one(connection, reader, number):
                    pass
        except (OSError, ValueError):
            pass
        self.ended.set()

    def one(self, connection: socket.socket, reader: Any, number: int) -> bool:
        first = reader.readline().decode("latin-1").split(" ")
        if len(first) != 3:
            return False
        headers = {}
        while line := reader.readline().decode("latin-1").strip():
            name, value = line.split(":", 1)
            headers[name.lower()] = value.strip()
        size = int(headers.get("content-length", "0"))
        with self.lock:
            reply = self.replies[min(len(self.seen) + 1, len(self.replies)) - 1]
        body = b""
        while reply.slow_reader and len(body) < size:
            piece = reader.read1(min(65536, size - len(body)))
            if not piece:
                return False
            body += piece
            if len(body) > size // 2:  # far more than the buffers on the way can hold
                self.finished.set()
            self.gone.wait(0.01)
        body += reader.read(size - len(body))
        with self.lock:
            self.seen.append(Seen(first[0], first[1], headers, body))
        if reply is DROP:
            return False
        if reply is HOLD:
            self.wait(connection)
            return False
        if reply.after is not None:
            reply.after.wait(30)
        data = reply.body.encode() if isinstance(reply.body, str) else reply.body
        if reply.echo:
            data = json.dumps({"connection": number, "path": first[1]}).encode()
        lines = [f"HTTP/1.1 {reply.status} x", *(f"{n}: {v}" for n, v in reply.headers.items())]
        if reply.pieces is not None:
            lines.append("transfer-encoding: chunked")
        elif reply.framed and reply.status != 204:
            lines.append(f"content-length: {len(data)}")
        for _ in range(reply.interim):
            connection.sendall(b"HTTP/1.1 103 x\r\nlink: a\r\n\r\n")
        head = "\r\n".join([*lines, "", ""]).encode("latin-1")
        for index in range(1000 if reply.slow else 0):
            connection.sendall(b"HTTP/1.1 200 x\r\nx: "[index:index + 1] or b"y")
            self.gone.wait(0.02)
        if reply.slow:
            self.finished.set()
        whole = head.split(b"\r\n", 1)[1].join([b"\r\n", b""]) if reply.slow else head
        empty = reply.status in (204, 304) or first[0] == "HEAD"
        connection.sendall(whole + (reply.extra if empty else b""))
        if empty:
            return True
        if reply.pieces is None:
            connection.sendall(data + reply.extra)
            return reply.framed
        for index, piece in enumerate(reply.pieces):
            if reply.pause is not None and index == len(reply.pieces) - 1:
                reply.pause.wait(30)
            connection.sendall(b"%x\r\n%b\r\n" % (len(piece), piece))
        if reply.end == "whole":
            connection.sendall(b"0\r\n\r\n" + reply.extra)
            return True
        if reply.end == "hold":
            self.wait(connection)
        try:
            # As good as endless, and a library that never stops still ends its test.
            for _ in range(400_000 if reply.end == "endless" else 0):
                connection.sendall(b"%x\r\n%b\r\n" % (len(reply.pieces[-1]), reply.pieces[-1]))
        except OSError:
            self.gone.set()
        return False

    def wait(self, connection: socket.socket) -> None:
        select.select([connection], [], [])
        self.gone.set()


class Saga(Server):
    """Takes spans, scores and files. `script` holds the replies for a path in turn, the last one from then on;
    without one, everything is taken. `store` is where files are uploaded to: another server."""

    def __init__(self, store: str = "", tls: ssl.SSLContext | None = None, **script: list[Reply]) -> None:
        self.store = store
        self.script = script
        self.taken: dict[str, list[Any]] = {"spans": [], "scores": []}
        self.asked: list[tuple[str, dict[str, str], Any]] = []
        self.some = threading.Condition()
        super().__init__(tls=tls)

    def one(self, connection: socket.socket, reader: Any, number: int) -> bool:
        first = reader.readline().decode("latin-1").split(" ")
        if len(first) != 3:
            return False
        headers = {}
        while line := reader.readline().decode("latin-1").strip():
            name, value = line.split(":", 1)
            headers[name.lower()] = value.strip()
        body = reader.read(int(headers.get("content-length", "0")))
        kind = first[1].rsplit("/", 1)[-1]
        sent: Any = json.loads(body) if body else None
        with self.lock:
            self.seen.append(Seen(first[0], first[1], headers, body))
            replies = self.script.get(kind, [])
            reply = (replies.pop(0) if len(replies) > 1 else replies[0]) if replies else self.good(kind, sent)
        with self.some:
            self.asked.append((kind, headers, sent))
            if reply.status in (201, 202) and kind in self.taken:
                self.taken[kind] += sent[kind]
            self.some.notify_all()
        if reply is DROP:
            return False
        if reply is HOLD:
            self.wait(connection)
            return False
        if reply.after is not None:
            reply.after.wait(30)
        data = reply.body.encode() if isinstance(reply.body, str) else reply.body
        lines = [f"HTTP/1.1 {reply.status} x", *(f"{n}: {v}" for n, v in reply.headers.items())]
        connection.sendall("\r\n".join([*lines, f"content-length: {len(data)}", "", ""]).encode("latin-1") + data)
        return True

    def good(self, kind: str, value: Any) -> Reply:
        if kind == "spans":
            return Reply(202, json.dumps({"accepted": len(value["spans"])}))
        if kind == "scores":
            return Reply(201, json.dumps({"ids": [f"scr_{index}" for index in range(len(value["scores"]))]}))
        if kind == "media":
            return Reply(200, json.dumps(self.upload(value)))
        return Reply()

    def upload(self, value: Any) -> Any:
        checksum = base64.b64encode(bytes.fromhex(value["sha256"])).decode()
        return {
            "reference": f"odin-media://{value['sha256']}/{value['type']}",
            "upload": {
                "url": f"{self.store}/bucket/{value['sha256']}?X-Amz-Signature=made-up-signature",
                "method": "PUT",
                "headers": {"content-type": value["type"], "x-amz-checksum-sha256": checksum},
                "expires_at": "2099-01-01T00:00:00Z",
            },
        }

    def until(self, ready: Callable[[], bool]) -> None:
        """Waits until requests have made this true."""
        with self.some:
            assert self.some.wait_for(ready, 30), self.asked

    def named(self) -> dict[str, Any]:
        """The spans that were taken, by their names."""
        return {span["name"]: span for span in self.taken["spans"]}


class Installation(Server):
    """Answers by the route: the first line whose pattern fits "METHOD /path?query". What fits none is a 404."""

    def __init__(self, **routes: tuple[str, Callable[[Seen], Reply]]) -> None:
        self.routes = [(re.compile(pattern), answer) for pattern, answer in routes.values()]
        super().__init__()

    def one(self, connection: socket.socket, reader: Any, number: int) -> bool:
        first = reader.readline().decode("latin-1").split(" ")
        if len(first) != 3:
            return False
        headers = {}
        while line := reader.readline().decode("latin-1").strip():
            name, value = line.split(":", 1)
            headers[name.lower()] = value.strip()
        seen = Seen(first[0], first[1], headers, reader.read(int(headers.get("content-length", "0"))))
        with self.lock:
            self.seen.append(seen)
            fits = [answer for pattern, answer in self.routes if pattern.match(f"{seen.method} {seen.url}")]
            reply = fits[0](seen) if fits else no(404, "not_found")
        data = reply.body.encode() if isinstance(reply.body, str) else reply.body
        lines = [f"HTTP/1.1 {reply.status} x", *(f"{n}: {v}" for n, v in reply.headers.items())]
        connection.sendall("\r\n".join([*lines, f"content-length: {len(data)}", "", ""]).encode("latin-1") + data)
        return True


class Mass(Server):
    """Takes and gives a file of any size without holding it: `size` bytes, made of one block."""

    BLOCK = bytes(range(256)) * 256

    def __init__(self, size: int) -> None:
        self.size = size
        self.taken = 0
        self.right = True  # each byte that came is the one that was sent
        super().__init__()

    def one(self, connection: socket.socket, reader: Any, number: int) -> bool:
        first = reader.readline().decode("latin-1").split(" ")
        if len(first) != 3:
            return False
        left = 0
        while line := reader.readline().decode("latin-1").strip():
            if line.lower().startswith("content-length:"):
                left = int(line.split(":")[1])
        while left and (piece := reader.read(min(left, len(self.BLOCK)))):
            self.right = self.right and self.BLOCK.startswith(piece)
            self.taken += len(piece)
            left -= len(piece)
        size = self.size if first[0] == "GET" else 2
        checksum = hashlib.sha256()
        for _ in range(size // len(self.BLOCK)):
            checksum.update(self.BLOCK)
        connection.sendall((f'HTTP/1.1 200 x\r\nodin-version: 1\r\nodin-file-id: fil_1\r\netag: "{checksum.hexdigest()}"\r\n'
                            f"content-length: {size}\r\n\r\n").encode())
        if first[0] != "GET":
            connection.sendall(b"{}")
        else:
            for _ in range(size // len(self.BLOCK)):
                connection.sendall(self.BLOCK)
        return True


class Child:
    """A forked process that does `work`, whose result must be JSON."""

    def __init__(self, work: Callable[[], Any]) -> None:
        self.read, write = os.pipe()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # a fork beside threads is what is tested
            self.process = os.fork()
        if self.process == 0:
            try:
                os.close(self.read)
                try:
                    text = json.dumps(work())
                except BaseException:
                    text = json.dumps("the child failed: " + traceback.format_exc())
                os.write(write, text.encode())
            finally:
                os._exit(0)
        os.close(write)

    def result(self) -> Any:
        """A child that hangs is ended, and has no result."""
        text = b""
        while select.select([self.read], [], [], 20)[0]:
            piece = os.read(self.read, 65536)
            if not piece:
                break
            text += piece
        else:
            os.kill(self.process, signal.SIGKILL)
            text = b'"the child hung"'
        os.close(self.read)
        os.waitpid(self.process, 0)
        found = json.loads(text)
        assert not str(found).startswith("the child "), found
        return found


class Blocking:
    name = "blocking"

    def client(self, **options: Any) -> Any:
        return Odin(**options)

    def run(self, function: Any, /, *arguments: Any, **options: Any) -> Any:
        """Call a method, or a function of `raw`, in this form."""
        return function(*arguments, **options)

    def raw(self, module: Any, name: str) -> Any:
        return getattr(module, name)

    def list(self, stream: Any) -> list[Any]:
        return list(stream)

    def next(self, stream: Any) -> Any:
        return next(stream)

    def close(self, stream: Any) -> None:
        stream.close()

    def inside(self, block: Any, work: Callable[[Any], Any]) -> Any:
        """Does `work` in a block of a trace."""
        with block as one:
            return work(one)

    def left(self, server: Server) -> bool:
        """Whether the server saw the caller go."""
        return server.gone.wait(30)

    def finish(self) -> None:
        pass


class Later(Blocking):
    name = "async"

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()

    def client(self, **options: Any) -> Any:
        return AsyncOdin(**options)

    def run(self, function: Any, /, *arguments: Any, **options: Any) -> Any:
        return self.loop.run_until_complete(function(*arguments, **options))

    def raw(self, module: Any, name: str) -> Any:
        return getattr(module, name + "_async")

    def list(self, stream: AsyncIterator[Any]) -> list[Any]:
        async def collect() -> list[Any]:
            return [item async for item in stream]

        return self.loop.run_until_complete(collect())

    def next(self, stream: Any) -> Any:
        return self.run(stream.__anext__)

    def close(self, stream: Any) -> None:
        self.run(stream.aclose)

    def inside(self, block: Any, work: Callable[[Any], Any]) -> Any:
        async def go() -> Any:
            async with block as one:
                return work(one)

        # A block waits for nothing, so one step ends it; without a loop of its own, one can stand in another.
        try:
            go().send(None)
        except StopIteration as stop:
            return stop.value
        raise AssertionError("a block waited for something")

    def left(self, server: Server) -> bool:
        # The loop must turn for a connection to be closed.
        return self.loop.run_until_complete(self.loop.run_in_executor(None, server.gone.wait, 30))

    def finish(self) -> None:
        for task in (left := asyncio.all_tasks(self.loop)):
            task.cancel()
        self.loop.run_until_complete(asyncio.wait(left)) if left else None
        self.loop.run_until_complete(self.loop.shutdown_asyncgens())
        self.loop.close()


def no(status: int, code: str, **headers: str) -> Reply:
    error = {"code": code, "message": "plain words", "request_id": "rqs_1", "details": {"field": "a"}}
    return Reply(status, json.dumps({"error": error}), {k.replace("_", "-"): v for k, v in headers.items()})


def pages(*bodies: Any) -> Iterator[Reply]:
    return (Reply(body=json.dumps(body)) for body in bodies)
