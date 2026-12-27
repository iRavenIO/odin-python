"""When a connection is used again, when it is closed, and what a closed client says to a call that waits."""

import asyncio
import gc
import re
import select
import socket
import ssl
import struct
import subprocess
import threading
import time
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from typing import Any

import httpcore
import httpx
import pytest

from fake import KEY, Blocking, Later
from iraven_odin import AsyncOdin, Odin, OdinError, _net, _wire
from iraven_odin._http import Upload

MIB = 1 << 20
OK = b'HTTP/1.1 200 x\r\ncontent-type: application/json\r\ncontent-length: 8\r\n\r\n{"a": 1}'
CONTINUE = b"HTTP/1.1 100 Continue\r\n\r\n"
EVENTS = b"HTTP/1.1 200 x\r\ncontent-type: text/event-stream\r\ncontent-length: 99\r\n\r\ndata: 1\n\n"


def refusal(status: int, code: str) -> bytes:
    body = b'{"error": {"code": "%b", "message": "no"}}' % code.encode()
    return b"HTTP/1.1 %d x\r\ncontent-length: %d\r\n\r\n%b" % (status, len(body), body)


class Peer:
    """One connection as the server sees it. Every byte that came is kept."""

    def __init__(self, connection: socket.socket, number: int, there: "Raw") -> None:
        self.socket, self.number, self.there = connection, number, there
        self.got = bytearray()
        self.at = 0  # what was looked at

    def take(self) -> bool:
        piece = self.socket.recv(1 << 16)
        self.got += piece
        return bool(piece)

    def until(self, mark: bytes) -> bool:
        """Reads as far as the mark. False when the client went before."""
        while (found := self.got.find(mark, self.at)) < 0:
            if not self.take():
                return False
        self.at = found + len(mark)
        return True

    def head(self) -> bool:
        return self.until(b"\r\n\r\n")

    def say(self, data: bytes) -> None:
        self.socket.sendall(data)
        self.there.said.set()

    def rest(self) -> None:
        """Takes all that still comes, and answers each request in it."""
        while self.head():
            self.say(OK)

    def reset(self) -> None:
        """Closes so that the client's next write fails."""
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.socket.close()


class Raw:
    """A server that does what `play` says with each connection, and then takes what still comes."""

    def __init__(self, play: Callable[[Peer], None], tls: ssl.SSLContext | None = None) -> None:
        self.play, self.tls = play, tls
        self.said, self.over = threading.Event(), threading.Event()
        self.odin: Any = None  # the client whose connection a body looks at
        self.last: Any = None
        self.all_taken = threading.Event()
        self.peers: list[Peer] = []
        self.failures: list[str] = []
        self.threads: list[threading.Thread] = []
        self.socket = socket.create_server(("127.0.0.1", 0))
        self.port = self.socket.getsockname()[1]
        self.url = f"http{'s' if tls else ''}://127.0.0.1:{self.port}"
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self) -> None:
        while True:
            try:
                connection, address = self.socket.accept()
            except OSError:
                return
            if address == self.last:
                connection.close()
                self.all_taken.set()
                continue
            peer = Peer(connection, len(self.peers) + 1, self)
            self.peers.append(peer)
            thread = threading.Thread(target=self.serve, args=(peer,), daemon=True)
            thread.start()
            self.threads.append(thread)

    def serve(self, peer: Peer) -> None:
        try:
            if self.tls is not None:
                peer.socket = self.tls.wrap_socket(peer.socket, server_side=True)
            self.play(peer)
            peer.rest()
        except (OSError, ValueError) as error:
            self.failures.append(str(error))
        finally:
            peer.socket.close()

    def close(self) -> None:
        self.over.set()
        for one in [self.socket, *(peer.socket for peer in self.peers)]:
            try:
                one.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.socket.close()
        for thread in self.threads:
            thread.join(30)

    def arrived(self) -> None:
        """Waits, in the blocking form, until what the server said lies in the client's socket, or was taken from it."""
        assert self.said.wait(30)
        if self.odin is not None:
            streams = open_streams(self.odin)
            if not any(one._early._kept for one in streams):
                assert select.select([streams[0].get_extra_info("socket")], [], [], 30)[0]

    async def arrived_async(self) -> None:
        """The same in the async form, until the loop has taken it."""
        assert await asyncio.to_thread(self.said.wait, 30)

        async def look() -> None:
            while not any(one._early._kept or (one._reading is not None and one._reading.done()) for one in open_streams(self.odin)):
                await asyncio.sleep(0)

        if self.odin is not None:
            await asyncio.wait_for(look(), 30)

    def ended(self) -> list[bytes]:
        """All bytes of each connection, when the client has gone. A connection of the test's own comes last, so none
        that was made before it is left out."""
        with socket.socket() as own:
            own.bind(("127.0.0.1", 0))
            self.last = own.getsockname()
            own.connect(("127.0.0.1", self.port))
            assert self.all_taken.wait(30)
        for thread in list(self.threads):
            thread.join(30)
            assert not thread.is_alive(), "a connection is still open"
        return [bytes(peer.got) for peer in self.peers]


def open_streams(odin: Any) -> list[Any]:
    return [one for one in list(odin.http._transport._streams) if one.descriptor() >= 0]


@pytest.fixture
def raw() -> Iterator[Any]:
    made: list[Raw] = []

    def make(play: Callable[[Peer], None], tls: ssl.SSLContext | None = None) -> Raw:
        made.append(Raw(play, tls))
        return made[-1]

    yield make
    for one in made:
        one.close()


def requests(data: bytes) -> list[tuple[bytes, bool]]:
    """Reads what one connection carried as a server does: the first line of each request, and whether it was whole.
    Anything that stands where it may not stand is an error."""
    found: list[tuple[bytes, bool]] = []
    while data:
        head, end, data = data.partition(b"\r\n\r\n")
        assert re.match(rb"[A-Z]+ /\S* HTTP/1\.1\r\n", head + b"\r\n"), head[:60]
        whole = bool(end)
        if b"transfer-encoding: chunked" in head.lower():
            whole = False
            while data and not whole:
                size, _, data = data.partition(b"\r\n")
                assert re.fullmatch(rb"[0-9a-f]+", size), f"inside a body: {size[:60]!r}"
                whole = size == b"0"
                data = data[int(size, 16) + 2:]
        elif length := re.search(rb"content-length: (\d+)", head.lower()):
            whole = len(data) >= int(length[1])
            data = data[int(length[1]):]
        found.append((head.split(b"\r\n")[0], whole))
    return found


class Body(Upload):
    """Two pieces of five bytes. Before the second one, or at the end, it waits until the server has spoken."""

    def __init__(self, there: Raw, early: bool, fails: bool = False) -> None:
        self.there, self.early, self.fails, self.size = there, early, fails, 10

    def __iter__(self) -> Iterator[bytes]:
        yield b"hello"
        if self.early:
            self.there.arrived()
        if self.fails:
            raise ZeroDivisionError
        yield b"world"

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield b"hello"
        if self.early:
            await self.there.arrived_async()
        if self.fails:
            raise ZeroDivisionError
        yield b"world"


@pytest.fixture(scope="session")
def papers(tmp_path_factory: pytest.TempPathFactory) -> tuple[str, str]:
    """A certificate that serves both sides, and its key."""
    folder = tmp_path_factory.mktemp("papers")
    key, certificate = str(folder / "key.pem"), str(folder / "cert.pem")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=test",
                    "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", key, "-out", certificate],
                   check=True, capture_output=True, timeout=60)
    return certificate, key


@pytest.fixture(scope="session")
def quiet_tls(papers: tuple[str, str]) -> tuple[ssl.SSLContext, ssl.SSLContext]:
    """The two sides of TLS. The server sends no tickets, so what comes first is its answer."""
    there = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    there.load_cert_chain(*papers)
    there.num_tickets = 0
    return there, ssl.create_default_context(cafile=papers[0])


@pytest.fixture(params=[False, True], ids=["plain", "TLS"])
def secure(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


@pytest.fixture
def pair(raw: Any, client: Any, quiet_tls: Any, secure: bool) -> Callable[..., tuple[Raw, Any]]:
    """A raw server and a client for it."""

    def make(play: Callable[[Peer], None], **options: Any) -> tuple[Raw, Any]:
        there = raw(play, quiet_tls[0] if secure else None)
        there.odin = client(there.url, **{"timeout": 60, **options}, **({"verify": quiet_tls[1]} if secure else {}))
        return there, there.odin

    return make


def shut(form: Any, odin: Any) -> None:
    form.run(odin.close if form.name == "blocking" else odin.aclose)


class Pausing(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A body without a length: a piece, and then its end or a mistake after the server has spoken."""

    def __init__(self, there: Raw, fails: bool) -> None:
        self.there, self.fails = there, fails

    def __iter__(self) -> Iterator[bytes]:
        yield b"hello"
        self.there.arrived()
        if self.fails:
            raise ZeroDivisionError

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield b"hello"
        await self.there.arrived_async()
        if self.fails:
            raise ZeroDivisionError


def post(form: Any, odin: Any, url: str, body: Any) -> int:
    """A request of a vendor's library, over the connections of the client."""
    inner = odin.huginn._client()
    if form.name == "blocking":
        return int(inner.post(url + "/huginn/v1/files", content=iter(body)).status_code)
    return int(form.run(inner.post, url + "/huginn/v1/files", content=body.__aiter__()).status_code)


@pytest.mark.parametrize("fails", [False, True], ids=["whole", "breaks"])
def test_nothing_follows_a_body_without_a_length(form: Any, pair: Any, fails: bool) -> None:
    """The answer comes when all but the end of the body is out. The next request, with its key, must not follow it."""

    def play(peer: Peer) -> None:
        if peer.number == 1 and peer.until(b"hello\r\n"):
            peer.say(refusal(409, "version_conflict"))

    there, odin = pair(play)
    if fails:
        with pytest.raises(ZeroDivisionError):
            post(form, odin, there.url, Pausing(there, True))
    else:
        assert post(form, odin, there.url, Pausing(there, False)) == 409
    assert form.run(odin.http.request, "GET", "/own", answer="json") == {"a": 1}
    shut(form, odin)
    carried = there.ended()
    assert [requests(data) for data in carried] == [[(b"POST /huginn/v1/files HTTP/1.1", False)], [(b"GET /own HTTP/1.1", True)]]
    assert carried[0].endswith(b"\r\n\r\n5\r\nhello\r\n"), "nothing was written after the answer"
    assert carried[0].count(KEY.encode()) == 1


@pytest.mark.parametrize("fails", [False, True], ids=["whole", "breaks"])
def test_nothing_follows_a_body_with_a_length(form: Any, pair: Any, fails: bool) -> None:
    def play(peer: Peer) -> None:
        if peer.number == 1 and peer.until(b"hello"):
            peer.say(refusal(413, "space_full"))

    there, odin = pair(play)
    with pytest.raises(ZeroDivisionError if fails else OdinError):
        form.run(odin.http.request, "PUT", "/file", answer="json", content=Body(there, True, fails))
    assert form.run(odin.http.request, "GET", "/own", answer="json") == {"a": 1}
    shut(form, odin)
    carried = there.ended()
    assert [requests(data) for data in carried] == [[(b"PUT /file HTTP/1.1", False)], [(b"GET /own HTTP/1.1", True)]]
    assert carried[0].endswith(b"\r\n\r\nhello"), "nothing was written after the answer"


def test_nothing_follows_an_early_answer_to_a_file(form: Any, pair: Any, tmp_path: Path) -> None:
    def play(peer: Peer) -> None:
        if peer.number == 1 and peer.head():
            peer.say(refusal(409, "version_conflict"))
            while peer.take():
                pass

    there, odin = pair(play)
    local = tmp_path / "large"
    with local.open("wb") as out:
        out.truncate(32 * MIB)
    with pytest.raises(OdinError) as caught:
        form.run(odin.space().files.upload, "a", local, base=1)
    assert caught.value.code == "version_conflict"
    assert form.run(odin.http.request, "GET", "/own", answer="json") == {"a": 1}
    shut(form, odin)
    first, second = there.ended()
    assert [whole for _, whole in requests(first)] == [False] and requests(second) == [(b"GET /own HTTP/1.1", True)]


def test_nothing_follows_a_write_that_failed(form: Any, pair: Any, waits: Any) -> None:
    def play(peer: Peer) -> None:
        if peer.number == 1 and peer.head():
            peer.reset()

    there, odin = pair(play)
    with pytest.raises((OdinError, httpx.TransportError)):
        post(form, odin, there.url, [bytes(MIB)] * 32 if form.name == "blocking" else Pieces())
    assert form.run(odin.http.request, "GET", "/own", answer="json") == {"a": 1}
    shut(form, odin)
    there.ended()
    assert [line for line, _ in requests(bytes(there.peers[1].got))] == [b"GET /own HTTP/1.1"] and len(there.peers) == 2


@pytest.mark.parametrize("why", ["not sent whole", "something after the answer"])
def test_a_bad_connection_refuses_by_itself(form: Any, pair: Any, monkeypatch: Any, why: str) -> None:
    """httpcore asks whether a connection is good before it uses it again. Between that question and the use another
    thread may have given the connection back. So the connection does not rely on it: here the question is always
    answered with "good", and still the next request goes over another connection, without an error."""
    whole = why != "not sent whole"

    def play(peer: Peer) -> None:
        if peer.number == 1 and peer.until(b"0\r\n\r\n" if whole else b"hello\r\n"):
            peer.say(refusal(409, "version_conflict") + (OK if whole else b""))

    there, odin = pair(play)
    if whole:
        there.odin = None  # the body does not wait
        there.said.set()
    for kind in (_net.Stream, _net.AsyncStream):
        real = kind.get_extra_info
        monkeypatch.setattr(kind, "get_extra_info", lambda self, info, real=real: False if info == "is_readable" else real(self, info))
    assert post(form, odin, there.url, Pausing(there, False)) == 409
    assert form.run(odin.http.request, "GET", "/own", answer="json") == {"a": 1}
    shut(form, odin)
    first, second = there.ended()
    assert [line for line, _ in requests(first)] == [b"POST /huginn/v1/files HTTP/1.1"] and requests(second) == [(b"GET /own HTTP/1.1", True)]


def test_when_a_request_counts_as_whole() -> None:
    def whole(head: bytes, *pieces: bytes) -> list[bool]:
        heads = _net.Heads()
        found: list[bool] = []
        for part in (head + b"\r\n\r\n", *pieces):
            heads.asked(part)
            assert not heads.whole, "while it is being sent"
            heads.sent(part)
            found.append(heads.whole)
        heads.got(refusal(409, "version_conflict"))
        assert heads.clean == heads.whole, "the answer alone does not make the connection good"
        return found

    assert whole(b"GET / HTTP/1.1") == [True]
    assert whole(b"PUT / HTTP/1.1\r\nContent-Length: 0") == [True]
    assert whole(b"PUT / HTTP/1.1\r\nContent-Length: 5", b"he", b"llo") == [False, False, True]
    assert whole(b"PUT / HTTP/1.1\r\nContent-Length: 5", b"hello!") == [False, False]
    assert whole(b"PUT / HTTP/1.1\r\nTransfer-Encoding: chunked", b"5\r\nhello\r\n", b"0\r\n\r\n") == [False, False, True]


class Pieces:
    async def __aiter__(self) -> AsyncIterator[bytes]:
        for _ in range(32):
            yield bytes(MIB)


def test_a_connection_is_kept_after_whole_requests(form: Any, pair: Any) -> None:
    """The other side of the rule: also a chunked body whose end was sent, and a refusal that came after it."""

    def play(peer: Peer) -> None:
        if peer.until(b"0\r\n\r\n"):
            peer.say(refusal(409, "version_conflict"))

    there, odin = pair(play)
    there.odin = None  # the body does not wait
    there.said.set()
    assert post(form, odin, there.url, Pausing(there, False)) == 409
    for _ in range(2):
        assert form.run(odin.http.request, "GET", "/own", answer="json") == {"a": 1}
    shut(form, odin)
    assert [requests(data) for data in there.ended()] == [
        [(b"POST /huginn/v1/files HTTP/1.1", True), (b"GET /own HTTP/1.1", True), (b"GET /own HTTP/1.1", True)]]


@pytest.mark.parametrize("before", [b"", CONTINUE], ids=["at once", "after an interim answer"])
def test_a_yes_before_the_whole_request_is_no_success(form: Any, pair: Any, waits: Any, before: bytes) -> None:
    def play(peer: Peer) -> None:
        if peer.head():
            peer.say(before + OK)
            while peer.take():
                pass

    there, odin = pair(play)
    with pytest.raises(OdinError) as caught:
        form.run(odin.space().files.write, "a", bytes(16 * MIB), base=1)
    assert caught.value.status == 0 and caught.value.details == {"reason": "incomplete"}
    assert waits == [] and len(there.peers) == 1, "it is not sent again"
    shut(form, odin)
    assert [whole for _, whole in requests(there.ended()[0])] == [False]


def outcome(form: Any, work: Callable[[], Any]) -> Any:
    try:
        return work()
    except OdinError as error:
        return error.status, error.code, error.details.get("reason")


def early(answer: bytes) -> Callable[[Peer], None]:
    def play(peer: Peer) -> None:
        if peer.until(b"\r\n\r\nhello"):
            peer.say(answer)
            while peer.take():
                pass

    return play


def after_the_body(*answers: bytes) -> Callable[[Peer], None]:
    def play(peer: Peer) -> None:
        if peer.head():
            peer.say(answers[0])
            if peer.until(b"helloworld"):
                for answer in answers[1:]:
                    peer.say(answer)

    return play


def goes(answer: bytes) -> Callable[[Peer], None]:
    def play(peer: Peer) -> None:
        if peer.until(b"helloworld"):
            peer.say(answer)
            raise ConnectionAbortedError  # it closes

    return play


def silent(peer: Peer) -> None:
    while peer.take():
        pass


FULL, CONFLICT = refusal(413, "space_full"), refusal(409, "version_conflict")
# The server, whether the body waits for it, the time limit, what the call gives, and its connections.
SERVERS: dict[str, tuple[Callable[[Peer], None], bool, float, Any, int]] = {
    "an early 409": (early(CONFLICT), True, 60, (409, "version_conflict", None), 1),
    "an early 413": (early(FULL), True, 60, (413, "space_full", None), 1),
    "an early 200": (early(OK), True, 60, (0, "", "incomplete"), 1),
    "an early 200 behind a 100": (early(CONTINUE + OK), True, 60, (0, "", "incomplete"), 1),
    "an early 307": (early(b"HTTP/1.1 307 x\r\nlocation: /b\r\ncontent-length: 0\r\n\r\n"), True, 60, (307, "", None), 1),
    "an early 409 and nothing after its head": (early(CONFLICT[:-10]), True, 1, (409, "", None), 1),
    "a 100 and then the answer": (after_the_body(CONTINUE, OK), True, 60, {"a": 1}, 1),
    "no answer and a close": (goes(b""), False, 60, (0, "", "incomplete"), 4),
    "a close inside the answer": (goes(OK[:-3]), False, 60, (0, "", "incomplete"), 4),
    "a close inside the head": (goes(OK[:20]), False, 60, (0, "", "incomplete"), 4),
    "an answer in many pieces": (after_the_body(CONTINUE, *(OK[i:i + 1] for i in range(len(OK)))), False, 60, {"a": 1}, 1),
    "no answer": (silent, False, 0.5, (0, "", "timeout"), 1),
}


@pytest.mark.parametrize("name", SERVERS)
def test_the_same_server_for_both_forms(name: str, secure: bool, raw: Any, quiet_tls: Any) -> None:
    """Each form gives the same result or error, makes the same connections, and writes the same number of bytes. A
    call after it finds a good connection."""
    play, waits, limit, expected, connections = SERVERS[name]
    seen = []
    for form in (Blocking(), Later()):
        there = raw(play, quiet_tls[0] if secure else None)
        odin = form.client(base_url=there.url, key=KEY, timeout=limit, **({"verify": quiet_tls[1]} if secure else {}))
        there.odin = odin
        result = outcome(form, lambda: form.run(odin.http.request, "PUT", "/file", answer="json", content=Body(there, waits)))
        made = len(there.peers)
        there.play = lambda peer: None
        after = outcome(form, lambda: form.run(odin.with_timeout(60).http.request, "GET", "/own", answer="json"))
        shut(form, odin)
        carried = there.ended()
        form.finish()
        assert (result, made, after) == (expected, connections, {"a": 1}), form.name
        assert [requests(data) for data in carried], "every byte stands where it may"
        seen.append([len(data) for data in carried])
    assert seen[0] == seen[1]


# What a call waits for, when the client is closed or the task is cancelled.
def hold(peer: Peer) -> None:
    peer.head()
    peer.there.over.wait(60)


def begin(peer: Peer) -> None:
    if peer.head():
        peer.say(EVENTS)
        peer.there.over.wait(60)


WAITING = ["an answer", "a stream", "to send", "a connection", "the handshake"]


class Waits:
    """An async client whose call waits for something, for as long as nobody ends it."""

    def __init__(self, raw: Any, tls: Any, what: str, secure: bool, monkeypatch: Any) -> None:
        self.what = what
        there = raw(begin if what == "a stream" else hold, tls[0] if secure and what != "the handshake" else None)
        self.there: Raw = there
        self.begun = asyncio.Event()
        address = there.url
        if what == "the handshake":
            address = there.url.replace("http:", "https:")
        if what == "a connection":
            async def never(*_: Any) -> None:
                self.begun.set()
                await asyncio.Event().wait()

            monkeypatch.setattr(asyncio.get_running_loop(), "sock_connect", never)
        self.odin = AsyncOdin(base_url=address, key=KEY, timeout=60, verify=tls[1])

    async def call(self) -> Any:
        if self.what == "to send":
            return await self.odin.http.request("PUT", "/a", answer="json", content=bytes(64 * MIB))
        if self.what != "a stream":
            return await self.odin.http.request("GET", "/a", answer="json")
        found = []
        async for event in await self.odin.http.request("GET", "/a", answer="events"):
            found.append(event)
            self.begun.set()
        return found

    async def ready(self) -> None:
        """Until the call waits where it should."""
        def there() -> bool:
            peers = self.there.peers
            if self.what in ("a stream", "a connection"):
                return self.begun.is_set()
            return bool(peers) and bool(peers[0].got or self.what == "the handshake")

        async def look() -> None:
            while not there():
                await asyncio.sleep(0.001)
            for _ in range(50):
                await asyncio.sleep(0)

        await asyncio.wait_for(look(), 30)


def run(work: Any) -> Any:
    return asyncio.run(asyncio.wait_for(work, 50))


@pytest.mark.parametrize("what", WAITING)
def test_closing_the_client_ends_a_call_that_waits(what: str, secure: bool, raw: Any, tls: Any, monkeypatch: Any, waits: Any) -> None:
    async def go() -> None:
        one = Waits(raw, tls, what, secure, monkeypatch)
        seen: list[Any] = []

        async def caller() -> None:
            try:
                seen.append(await one.call())
            except BaseException as error:
                seen.append(error)

        task = asyncio.create_task(caller())
        await one.ready()
        await one.odin.aclose()
        await asyncio.wait([task], timeout=10)
        assert len(seen) == 1, "the call still waits"
        assert isinstance(seen[0], OdinError), f"a task that nobody cancelled got {seen[0]!r}"
        assert seen[0].status == 0 and seen[0].details == {"reason": "closed"} and "closed" in str(seen[0])
        assert waits == [] and len(one.there.peers) <= 1, "it is not sent again"
        assert [stream for stream in one.odin.http._transport._streams if stream.descriptor() >= 0] == []  # type: ignore[attr-defined]

    run(go())


@pytest.mark.parametrize("what", WAITING)
def test_a_task_that_is_cancelled_is_cancelled(what: str, secure: bool, raw: Any, tls: Any, monkeypatch: Any) -> None:
    async def go() -> None:
        before = asyncio.all_tasks()
        one = Waits(raw, tls, what, secure, monkeypatch)
        task = asyncio.create_task(one.call())
        await one.ready()
        task.cancel()
        await asyncio.wait([task], timeout=30)
        assert task.done() and task.cancelled()
        assert [stream for stream in one.odin.http._transport._streams if stream.descriptor() >= 0] == []  # type: ignore[attr-defined]
        assert asyncio.all_tasks() == before, "nothing goes on"
        await one.odin.aclose()

    run(go())


@pytest.mark.parametrize("what", ["an answer", "a stream", "to send"])
def test_closing_the_client_ends_a_call_in_another_thread(what: str, secure: bool, raw: Any, tls: Any, waits: Any) -> None:
    there = raw(begin if what == "a stream" else hold, tls[0] if secure else None)
    odin = Odin(base_url=there.url, key=KEY, timeout=60, verify=tls[1])
    seen: list[Any] = []
    begun = threading.Event()

    def caller() -> None:
        try:
            if what == "to send":
                odin.http.request("PUT", "/a", answer="json", content=bytes(64 * MIB))
            elif what == "an answer":
                odin.http.request("GET", "/a", answer="json")
            else:
                for _ in odin.http.request("GET", "/a", answer="events"):
                    begun.set()
        except BaseException as error:
            seen.append(error)

    thread = threading.Thread(target=caller, daemon=True)
    thread.start()
    end = time.monotonic() + 30
    while not (begun.is_set() if what == "a stream" else there.peers and there.peers[0].got):
        assert time.monotonic() < end
        time.sleep(0.001)
    used = open_streams(odin)  # held here, or the end of the object would close the socket
    odin.close()
    thread.join(30)
    assert not thread.is_alive(), "the call still waits"
    assert len(used) == 1 and used[0].descriptor() == -1, "the socket is still open"
    assert isinstance(seen[0], OdinError) and seen[0].details == {"reason": "closed"}
    assert waits == [] and len(there.peers) == 1


def test_the_thread_that_waits_closes_the_socket() -> None:
    ours, theirs = socket.socketpair()
    ours.setblocking(False)
    line = _wire.Line(ours)
    seen: list[BaseException] = []

    def read() -> None:
        try:
            line.read(100, 30)
        except httpcore.ReadError as error:
            seen.append(error)

    thread = threading.Thread(target=read, daemon=True)
    thread.start()
    end = time.monotonic() + 30
    while not line._used:
        assert time.monotonic() < end
        time.sleep(0.001)
    line.close()
    thread.join(20)
    assert not thread.is_alive() and ours.fileno() == -1
    theirs.close()


def test_a_closed_client_makes_no_connection(form: Any, pair: Any, waits: Any) -> None:
    there, odin = pair(lambda peer: None)
    shut(form, odin)
    assert outcome(form, lambda: form.run(odin.http.request, "GET", "/own", answer="json")) == (0, "", "closed")
    assert waits == [] and there.ended() == []


def test_a_connection_that_is_there_too_late_is_closed() -> None:
    ours, theirs = socket.socketpair()

    async def go() -> None:
        streams = _net.Streams()

        async def work() -> _wire.AsyncLine:
            streams.closed = True  # the client is closed in the moment in which the connection is ready
            return _wire.AsyncLine(ours)

        with pytest.raises(_net.Closed):
            await streams.step(work())

    run(go())
    assert ours.fileno() == -1
    theirs.close()


def test_nothing_is_on_the_socket_when_it_is_closed() -> None:
    """The loop would go on watching the number of a closed socket, which the next connection may get."""
    busy: set[str] = set()
    left: list[set[str]] = []

    class Slow:
        """A line whose waits need some turns of the loop to end."""

        async def read(self, max_bytes: int) -> bytes:
            await self.wait("read")
            return b""

        async def write(self, buffer: bytes) -> None:
            await self.wait("write")

        async def wait(self, what: str) -> None:
            busy.add(what)
            try:
                await asyncio.Event().wait()
            finally:
                for _ in range(10):
                    await asyncio.sleep(0)
                busy.remove(what)

        async def aclose(self) -> None:
            left.append(set(busy))

    async def go() -> None:
        stream = _net.AsyncStream(Slow(), _net.Streams())
        task = asyncio.create_task(stream.write(b"GET / HTTP/1.1\r\n\r\n"))
        while len(busy) < 2:
            await asyncio.sleep(0)
        await stream.aclose()
        with pytest.raises(httpcore.WriteError):
            await task

    run(go())
    assert left == [set()]


def test_a_stream_that_another_task_closes(raw: Any) -> None:
    async def go() -> None:
        there = raw(begin)
        async with AsyncOdin(base_url=there.url, key=KEY, timeout=60) as odin:
            stream = await odin.http.request("GET", "/a", answer="events")
            await stream.__anext__()

            async def more() -> Any:
                try:
                    return await stream.__anext__()
                except BaseException as error:
                    return error

            task = asyncio.create_task(more())
            for _ in range(20):
                await asyncio.sleep(0)
            await stream.aclose()
            found = await task
            assert isinstance(found, ValueError) and "closed" in str(found), repr(found)

    run(go())


# TLS that has something to say while nothing of ours is sent.
@pytest.mark.parametrize("size", [0, 8 * MIB], ids=["while it reads", "while it sends"])
def test_a_server_that_asks_for_the_certificate_later(form: Any, raw: Any, client: Any, papers: Any, size: int) -> None:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(*papers)
    context.load_verify_locations(papers[0])
    context.verify_mode, context.post_handshake_auth = ssl.CERT_OPTIONAL, True
    shown: list[bool] = []

    def play(peer: Peer) -> None:
        there: Any = peer.socket
        assert peer.head() and there.getpeercert(True) is None
        there.verify_client_post_handshake()
        peer.say(CONTINUE + (b"" if size else OK[:10]))
        there.settimeout(0.05)
        end = time.monotonic() + 10
        while there.getpeercert(True) is None and time.monotonic() < end:
            try:
                peer.take()
            except TimeoutError:
                pass
        shown.append(there.getpeercert(True) is not None)
        there.settimeout(None)
        while len(peer.got) - peer.at < size and peer.take():
            pass
        peer.at = len(peer.got)
        peer.say(OK if size else OK[10:])

    ours = ssl.create_default_context(cafile=papers[0])
    ours.load_cert_chain(*papers)
    ours.post_handshake_auth = True
    there = raw(play, context)
    odin = client(there.url, timeout=60, verify=ours)
    assert form.run(odin.http.request, "PUT", "/a", answer="json", content=bytes(size)) == {"a": 1}
    assert shown == [True], "the certificate did not arrive"
    assert form.run(odin.http.request, "GET", "/own", answer="json") == {"a": 1} and len(there.peers) == 1


class Program:
    """The server of the program `openssl`, which can shake hands again. Its output is read in a thread."""

    def __init__(self, papers: tuple[str, str]) -> None:
        with socket.create_server(("127.0.0.1", 0)) as one:
            self.port = one.getsockname()[1]
        self.process = subprocess.Popen(
            ["openssl", "s_server", "-accept", f"127.0.0.1:{self.port}", "-cert", papers[0], "-key", papers[1], "-tls1_2",
             "-state"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.said = bytearray()
        self.more = threading.Condition()
        self.thread = threading.Thread(target=self.read, daemon=True)
        self.thread.start()

    def read(self) -> None:
        assert self.process.stdout is not None
        while piece := self.process.stdout.read1(1 << 16):  # type: ignore[attr-defined]
            with self.more:
                self.said += piece
                self.more.notify_all()

    def until(self, mark: bytes, times: int = 1) -> bool:
        with self.more:
            return self.more.wait_for(lambda: self.said.count(mark) >= times, 20)

    def type(self, data: bytes) -> None:
        assert self.process.stdin is not None
        self.process.stdin.write(data)
        self.process.stdin.flush()

    def close(self) -> None:
        self.process.kill()
        self.process.wait()
        self.thread.join(30)
        for pipe in (self.process.stdin, self.process.stdout):
            assert pipe is not None
            pipe.close()


@pytest.mark.parametrize("size", [0, 8 * MIB], ids=["while it reads", "while it sends"])
def test_a_server_of_TLS_1_2_that_shakes_hands_again(form: Any, client: Any, papers: Any, size: int) -> None:
    there = Program(papers)
    try:
        assert there.until(b"ACCEPT")
        again: list[bool] = []

        def serve() -> None:
            if there.until(b"PUT /a HTTP/1.1"):
                there.type(b"r\n")
                again.append(there.until(b"read finished", 2))
                if there.until(b"the end of it"):
                    there.type(OK.replace(b": 8", b": 9") + b"\n")

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        odin = client(f"https://127.0.0.1:{there.port}", timeout=45, verify=ssl.create_default_context(cafile=papers[0]))
        found = outcome(form, lambda: form.run(odin.http.request, "PUT", "/a", answer="json", content=b"x" * size + b"the end of it"))
        thread.join(60)
        assert again == [True] and found == {"a": 1}
        shut(form, odin)
    finally:
        there.close()


def test_what_TLS_says_goes_out_while_the_line_reads(form: Any, quiet_tls: Any) -> None:
    """More than the socket takes at once, and the server speaks only when it has all of it."""
    ours, theirs = socket.socketpair()
    ours.setblocking(False)
    size, got = 4 * MIB, []

    def talk() -> None:
        with quiet_tls[0].wrap_socket(theirs, server_side=True) as there:
            left = size
            while left and (piece := there.recv(1 << 16)):
                left -= len(piece)
            got.append(size - left)
            there.sendall(b"all of it")

    thread = threading.Thread(target=talk, daemon=True)
    thread.start()

    async def go() -> bytes:
        line = await _wire.AsyncLine(ours).start_tls(quiet_tls[1], "127.0.0.1", 30)
        assert line._tls is not None
        line._tls.seal(memoryview(bytes(size)))
        try:
            return await asyncio.wait_for(line.read(100), 20)
        finally:
            await line.aclose()

    if form.name == "blocking":
        line = _wire.Line(ours).start_tls(quiet_tls[1], "127.0.0.1", 30)
        assert line._tls is not None
        line._tls.seal(memoryview(bytes(size)))
        assert line.read(100, 20) == b"all of it"
        line.close()
    else:
        assert run(go()) == b"all of it"
    thread.join(30)
    assert got == [size]


def test_a_line_whose_write_was_cut_sends_nothing_more(form: Any, secure: bool, quiet_tls: Any) -> None:
    """What follows would stand in the middle of what was cut, also a word of TLS itself."""
    ours, theirs = socket.socketpair()
    ours.setblocking(False)
    pair: list[Any] = []

    def shake() -> None:
        pair.append(quiet_tls[0].wrap_socket(theirs, server_side=True) if secure else theirs)

    thread = threading.Thread(target=shake, daemon=True)
    thread.start()

    def cut(line: Any) -> None:
        thread.join(30)
        line._tls.seal(memoryview(b"a word of TLS")) if secure else None

    async def go() -> None:
        line = _wire.AsyncLine(ours)
        line = await line.start_tls(quiet_tls[1], "127.0.0.1", 30) if secure else line
        cut(line)
        task = asyncio.create_task(line.write(bytes(16 * MIB)))
        for _ in range(20):
            await asyncio.sleep(0)
        assert not task.done()
        task.cancel()
        await asyncio.wait([task])
        with pytest.raises(httpcore.WriteError):
            await asyncio.wait_for(line.write(b"the next request"), 20)
        await line.aclose()

    if form.name == "blocking":
        line = _wire.Line(ours)
        line = line.start_tls(quiet_tls[1], "127.0.0.1", 30) if secure else line
        cut(line)
        with pytest.raises(httpcore.WriteTimeout):
            line.write(bytes(16 * MIB), 0)
        with pytest.raises(httpcore.WriteError):
            line.write(b"the next request", 20)
        line.close()
    else:
        run(go())
    got = bytearray()
    try:
        while piece := pair[0].recv(1 << 16):
            got += piece
    except OSError:
        pass
    pair[0].close()
    assert b"the next request" not in got


def test_a_server_that_is_not_trusted_is_told_why(form: Any, raw: Any, client: Any, tls: Any, waits: Any) -> None:
    there = raw(lambda peer: None, tls[0])
    assert outcome(form, lambda: form.run(client(there.url).http.request, "GET", "/", answer="json")) == (0, "", "not_connected")
    there.ended()
    assert len(there.failures) == 4 and all("alert" in failure for failure in there.failures), there.failures


# The addresses of a name.
def names(port: int, *addresses: str) -> Any:
    return lambda *_, **__: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port)) for address in addresses]


def reach(form: Any, port: int, timeout: float | None, inside: Callable[[Any], None] = lambda _: None) -> Any:
    """Connects to a name with no more than 20 seconds of patience. Gives the stream or the error, or None."""
    found: list[Any] = []
    if form.name == "blocking":
        def work() -> None:
            try:
                found.append(_net.Backend().connect_tcp("odin.example.com", port, timeout))
            except Exception as error:
                found.append(error)

        thread = threading.Thread(target=work, daemon=True)
        thread.start()
        thread.join(20)
        return found[0] if found else None

    async def go() -> Any:
        task = asyncio.ensure_future(_net.AsyncBackend().connect_tcp("odin.example.com", port, timeout))
        await asyncio.wait([task], timeout=20)
        if not task.done():
            task.cancel()
            await asyncio.wait([task])
            return None
        return task.exception() or task.result()

    return form.run(go)


def test_a_dead_address_does_not_hold_up_the_next(form: Any, raw: Any, monkeypatch: Any) -> None:
    """Without a time limit there is no share of it, so only a head start leads to the second address. 127.0.0.2 gives
    no answer on macOS, and is refused on Linux."""
    there = raw(silent)
    monkeypatch.setattr(socket, "getaddrinfo", names(there.port, "127.0.0.2", "127.0.0.1"))
    found = reach(form, there.port, None)
    assert found is not None, "it still waits for the dead address"
    assert found.get_extra_info("socket").getpeername()[0] == "127.0.0.1"
    form.run(found.close if form.name == "blocking" else found.aclose)


def test_a_good_address_is_the_only_one_that_is_tried(form: Any, raw: Any, monkeypatch: Any) -> None:
    there = raw(silent)
    monkeypatch.setattr(socket, "getaddrinfo", names(there.port, "127.0.0.1", "127.0.0.1"))
    found = reach(form, there.port, 30)
    assert found.get_extra_info("socket").getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY)
    form.run(found.close if form.name == "blocking" else found.aclose)
    there.ended()
    assert len(there.peers) == 1


def test_two_addresses_that_answer_at_once_leave_one_connection(monkeypatch: Any) -> None:
    made: list[socket.socket] = []

    async def go() -> None:
        both = asyncio.Event()

        async def reached(*_: Any) -> socket.socket:
            own = socket.socket()
            made.append(own)
            if len(made) == 2:
                both.set()
            await both.wait()
            return own

        monkeypatch.setattr(_wire, "_reach", reached)
        monkeypatch.setattr(_wire, "HEAD_START", 0.001)
        monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", lookup)
        line = await _wire.connect("odin.example.com", 1, 30, ())
        assert sorted(one.fileno() >= 0 for one in made) == [False, True]
        await line.aclose()

    async def lookup(*_: Any, **__: Any) -> Any:
        return names(1, "127.0.0.1", "127.0.0.2")()

    asyncio.run(go())
    assert [one.fileno() for one in made] == [-1, -1]


# No socket stays open.
@pytest.fixture
def left_open(monkeypatch: Any) -> Callable[[], int]:
    """How many of the sockets that the library made from now on are open."""
    real, made = socket.socket, []

    class Counted(real):  # type: ignore[valid-type,misc]
        def __init__(self, *arguments: Any, **options: Any) -> None:
            super().__init__(*arguments, **options)
            if options.get("fileno") is None and len(arguments) < 4:
                made.append(self)

    monkeypatch.setattr(socket, "socket", Counted)
    return lambda: len([one for one in made if one.fileno() >= 0])


def test_an_address_without_a_server_leaves_no_socket(form: Any, monkeypatch: Any, left_open: Any) -> None:
    with socket.create_server(("127.0.0.1", 0)) as gone:
        port = gone.getsockname()[1]
    monkeypatch.setattr(socket, "getaddrinfo", names(port, "127.0.0.1", "127.0.0.1"))
    before = left_open()
    found = reach(form, port, 30)
    assert isinstance(found, httpcore.ConnectError) and left_open() == before


def test_addresses_that_never_answer_leave_no_socket(form: Any, monkeypatch: Any, left_open: Any) -> None:
    monkeypatch.setattr(socket, "getaddrinfo", names(9, "127.0.0.2", "127.0.0.2"))
    before = left_open()
    found = reach(form, 9, 0.6)
    assert isinstance(found, (httpcore.ConnectTimeout, httpcore.ConnectError)) and left_open() == before


@pytest.mark.parametrize("what", ["a refused certificate", "a time limit", "a cancelled task"])
def test_a_handshake_that_fails_leaves_no_socket(what: str, tls: Any) -> None:
    """Asked of `_wire.py` itself, where nobody above closes the socket as well."""
    ours, theirs = socket.socketpair()
    ours.setblocking(False)

    def answer() -> None:
        try:
            tls[0].wrap_socket(theirs, server_side=True).close()
        except OSError:
            pass

    thread = threading.Thread(target=answer, daemon=True)

    async def go() -> None:
        line = _wire.AsyncLine(ours)
        if what == "a refused certificate":
            thread.start()
            with pytest.raises(httpcore.ConnectError):
                await line.start_tls(ssl.create_default_context(), "127.0.0.1", 30)
        elif what == "a time limit":
            with pytest.raises(httpcore.ConnectTimeout):
                await line.start_tls(tls[1], "127.0.0.1", 0.05)
        else:
            task = asyncio.create_task(line.start_tls(tls[1], "127.0.0.1", 30))
            while not _waits(theirs):
                await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    run(go())
    assert ours.fileno() == -1
    if thread.ident:
        thread.join(30)
    theirs.close()


def _waits(connection: socket.socket) -> bool:
    try:
        return bool(connection.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT))
    except BlockingIOError:
        return False


def test_a_blocking_handshake_that_fails_leaves_no_socket(tls: Any) -> None:
    ours, theirs = socket.socketpair()
    with pytest.raises(httpcore.ConnectTimeout):
        _wire.Line(ours).start_tls(tls[1], "127.0.0.1", 0.05)
    assert ours.fileno() == -1
    theirs.close()


def test_the_rest_of_a_record_is_given_to_the_reader(tls: Any) -> None:
    """One record is larger than what the reader takes. Its rest is no longer in the socket but inside TLS."""
    ours, theirs = socket.socketpair()
    over = threading.Event()

    def talk() -> None:
        with tls[0].wrap_socket(theirs, server_side=True) as there:
            there.sendall(b"onetwo")
            over.wait(30)

    thread = threading.Thread(target=talk, daemon=True)
    thread.start()
    line = _wire.Line(ours).start_tls(tls[1], "127.0.0.1", 30)
    assert line.read(3, 30) == b"one"
    assert line.get_extra_info("is_readable"), "something is left"
    assert line.read(100, 30) == b"two" and not line.get_extra_info("is_readable")
    over.set()
    thread.join(30)
    line.close()
    gc.collect()
