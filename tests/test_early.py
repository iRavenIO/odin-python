"""An answer that arrives while the body of the request is still being sent."""

import asyncio
import hashlib
import json
import socket
import ssl
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpcore
import pytest

from iraven_odin import OdinError, _net, _wire
from iraven_odin._net import Heads

MIB = 1 << 20
REFUSALS = {409: "version_conflict", 413: "space_full"}


class Early:
    """A raw server that answers as soon as it has the head of a request. `after` is what it does then: "close"
    closes at once, "read" takes the rest first, "stop" keeps the connection open and takes nothing more. "silent" does not answer."""

    def __init__(self, after: str, *answers: tuple[int, str, bytes], tls: ssl.SSLContext | None = None) -> None:
        self.after = after
        self.answers = list(answers)
        self.requests: list[bytes] = []
        self.taken = 0  # bytes of all requests together, as far as it read them
        self.loop = asyncio.new_event_loop()
        self.tasks: set[asyncio.Task[Any]] = set()
        ready = threading.Event()

        async def begin() -> None:
            self.server = await asyncio.start_server(self.serve, "127.0.0.1", 0, ssl=tls)
            port = self.server.sockets[0].getsockname()[1]
            self.url = f"http{'s' if tls else ''}://127.0.0.1:{port}"
            ready.set()

        def work() -> None:
            self.loop.run_until_complete(begin())
            self.loop.run_forever()

        self.thread = threading.Thread(target=work, daemon=True)
        self.thread.start()
        assert ready.wait(30)

    async def serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.tasks.add(task)
        try:
            while True:
                head = await reader.readuntil(b"\r\n\r\n")
                self.requests.append(head)
                self.taken += len(head)
                status, code, interim = self.answers[min(len(self.requests), len(self.answers)) - 1]
                body = json.dumps({"error": {"code": code, "message": "no"}} if status >= 400 else {"commit": 1}).encode()
                if status == 200 and head.startswith(b"GET"):
                    body = b"old"
                answer = (f"HTTP/1.1 {status} x\r\nodin-version: {len(self.requests)}\r\nodin-file-id: fil_1\r\n"
                          f"etag: \"{hashlib.sha256(body).hexdigest()}\"\r\ncontent-length: {len(body)}\r\n\r\n").encode() + body
                length = int(head.lower().partition(b"content-length:")[2].split(b"\r\n")[0] or b"0")
                if self.after == "silent":
                    await asyncio.Event().wait()
                writer.write(interim)
                if status != 200:
                    writer.write(answer)
                    await writer.drain()
                    if self.after == "close":
                        return
                    if self.after == "stop":
                        await asyncio.Event().wait()
                got = 0
                while got < length:
                    piece = await reader.read(min(1 << 16, length - got))
                    if not piece:
                        return
                    got += len(piece)
                    self.taken += len(piece)
                if status != 200:
                    return
                writer.write(answer)
                await writer.drain()
        except (OSError, EOFError):
            pass
        finally:
            writer.close()
            self.tasks.discard(task)

    def close(self) -> None:
        async def end() -> None:
            self.server.close()
            for task in list(self.tasks):
                task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)

        asyncio.run_coroutine_threadsafe(end(), self.loop).result(30)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(30)
        self.loop.close()


@pytest.fixture
def early() -> Iterator[Any]:
    made: list[Early] = []

    def make(*arguments: Any, **options: Any) -> Early:
        made.append(Early(*arguments, **options))
        return made[-1]

    yield make
    for one in made:
        one.close()


@pytest.mark.parametrize("way", ["write", "upload"])
@pytest.mark.parametrize("size", [1, 5, 64])
@pytest.mark.parametrize("status", [409, 413])
@pytest.mark.parametrize("after", ["close", "read", "stop"])
def test_an_early_refusal_is_the_answer(
    form: Any, client: Any, early: Any, waits: Any, tmp_path: Path, after: str, status: int, size: int, way: str
) -> None:
    there = early(after, (status, REFUSALS[status], b""))
    files = client(there.url, timeout=60).space().files
    local = tmp_path / "large"
    with local.open("wb") as out:
        out.truncate(size * MIB)
    with pytest.raises(OdinError) as caught:
        if way == "upload":
            form.run(files.upload, "a", local, base=1)
        else:
            form.run(files.write, "a", bytes(size * MIB), base=1)
    assert (caught.value.status, caught.value.code) == (status, REFUSALS[status])
    assert len(there.requests) == 1 and waits == [], "a refusal is not a broken connection"
    most = {"close": 1 << 10, "stop": 1 << 10, "read": size * MIB + (1 << 10)}[after]
    assert there.taken <= most
    if after == "read" and size == 64:
        assert there.taken < size * MIB, "it stops sending"


@pytest.mark.parametrize("after", ["close", "read", "stop"])
def test_an_early_refusal_over_TLS(form: Any, client: Any, early: Any, tls: Any, waits: Any, after: str) -> None:
    there = early(after, (409, "version_conflict", b""), tls=tls[0])
    files = client(there.url, timeout=60, verify=tls[1]).space().files
    with pytest.raises(OdinError) as caught:
        form.run(files.write, "a", bytes(16 * MIB), base=1)
    assert caught.value.code == "version_conflict" and len(there.requests) == 1 and waits == []


@pytest.mark.parametrize("secure", [False, True], ids=["plain", "TLS"])
def test_a_large_body_arrives_whole(form: Any, client: Any, early: Any, tls: Any, tmp_path: Path, secure: bool) -> None:
    """Also behind interim answers, which are not the answer, and on a connection that is used again."""
    there = early("read", (200, "", b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 x\r\na: b\r\n\r\n"), tls=tls[0] if secure else None)
    files = client(there.url, timeout=60, **({"verify": tls[1]} if secure else {})).space().files
    for _ in range(3):
        assert form.run(files.write, "a", bytes(5 * MIB), base=1) == {"commit": 1}
    assert len(there.requests) == 3 and there.taken == 15 * MIB + sum(map(len, there.requests))
    assert len({id(task) for task in there.tasks}) == 1, "one connection"


def test_too_many_interim_answers_while_sending(form: Any, client: Any, early: Any) -> None:
    there = early("stop", (409, "", b"HTTP/1.1 103 x\r\n\r\n" * 40))
    with pytest.raises(OdinError) as caught:
        form.run(client(there.url, timeout=60).space().files.write, "a", bytes(5 * MIB), base=1)
    assert caught.value.details["reason"] == "incomplete"


def test_what_ends_the_sending() -> None:
    def came(*pieces: bytes) -> list[bool]:
        heads = Heads()
        heads.asked(b"PUT ")
        coming = _net.Early(heads)
        return [coming.came(piece) for piece in pieces]

    assert came(b"HTTP/1.1 100 x\r\n\r\n", b"HTTP/1.1 409", b" x\r\n\r\n") == [False, False, True]
    assert came(b"") == [True], "the server closed"
    assert came(b"HTTP/1.1 409 x\r\na: ", b"x" * 100_000) == [False, True], "a head without an end"


class Quick(httpcore.AsyncNetworkStream):
    """A server whose answer is there in the moment in which a piece has gone out."""

    def __init__(self) -> None:
        self.sent: list[bytes] = []
        self.out = asyncio.Event()

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        self.sent.append(buffer)
        self.out.set()

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        await self.out.wait()
        self.out.clear()
        return b"HTTP/1.1 409 x\r\ncontent-length: 0\r\n\r\n"

    async def aclose(self) -> None:
        pass


def test_an_answer_beside_the_last_piece_is_no_break() -> None:
    async def go() -> None:
        inner = Quick()
        stream = _net.AsyncStream(inner, _net.Streams())
        for number in range(3):  # a whole request each time, so the connection stays good
            await stream.write(b"GET / HTTP/1.1\r\n\r\n")
            assert (await stream.read(1 << 16)).startswith(b"HTTP/1.1 409") and len(inner.sent) == number + 1
        await stream.write(b"PUT / HTTP/1.1\r\ncontent-length: 8\r\n\r\n")
        with pytest.raises(httpcore.WriteError):
            await stream.write(b"the body")
        assert (await stream.read(1 << 16)).startswith(b"HTTP/1.1 409") and len(inner.sent) == 4, "the body was not sent"
        with pytest.raises(httpcore.ConnectionNotAvailable):
            await stream.write(b"GET / HTTP/1.1\r\n\r\n")
        assert len(inner.sent) == 4, "nothing follows a request that was not sent whole"
        await stream.aclose()

    asyncio.run(go())


def test_interim_answers_are_counted_over_the_whole_request() -> None:
    heads = Heads()
    head = b"PUT / HTTP/1.1\r\ncontent-length: 100\r\n\r\n"
    heads.asked(head)
    heads.got(b"HTTP/1.1 103 x\r\n\r\n" * 20)
    heads.sent(head)
    heads.asked(b"a part of its body")
    with pytest.raises(httpcore.RemoteProtocolError):
        heads.got(b"HTTP/1.1 103 x\r\n\r\n")


def test_what_TLS_still_holds_counts_as_something_that_came(tls: Any) -> None:
    """Otherwise a connection would be used again on which something came after the end of an answer."""
    ours, theirs = socket.socketpair()

    def talk() -> None:
        with tls[0].wrap_socket(theirs, server_side=True) as there:
            there.sendall(b"one")
            there.sendall(b"two")
            sent.set()
            over.wait(30)

    sent, over = threading.Event(), threading.Event()
    thread = threading.Thread(target=talk, daemon=True)
    thread.start()
    line = _wire.Line(ours).start_tls(tls[1], "127.0.0.1", 30)
    assert sent.wait(30)
    assert line.read(100, 30) == b"one" and line.get_extra_info("is_readable")
    assert line.read(100, 30) == b"two" and not line.get_extra_info("is_readable")
    over.set()
    thread.join(30)
    line.close()


def test_an_update_sees_an_early_conflict(form: Any, client: Any, early: Any) -> None:
    there = early("close", (200, "", b""), (409, "version_conflict", b""), (200, "", b""), (200, "", b""))
    assert form.run(client(there.url, timeout=60).space().files.update, "a", lambda old: "x" * (5 * MIB)) == {"commit": 1}
    assert [head.split()[0] for head in there.requests] == [b"GET", b"PUT", b"GET", b"PUT"]


def test_a_time_limit_while_nobody_reads(form: Any, client: Any, early: Any, waits: Any) -> None:
    there = early("silent", (409, "", b""))
    with pytest.raises(OdinError) as caught:
        form.run(client(there.url, timeout=1).space().files.write, "a", bytes(64 * MIB), base=1)
    assert caught.value.details["reason"] == "timeout" and len(there.requests) == 1
