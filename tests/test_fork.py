"""A forked process never uses what belongs to its parent: a connection, an answer, a lock or a thread.

Every system but Windows has fork; there `conftest.py` leaves this file out.
"""

import asyncio
import gc
import os
import socket
import subprocess
import sys
import threading
import types
from contextlib import nullcontext
from functools import partial
from typing import Any

import pytest

from fake import KEY, Child, Reply, Server
from iraven_odin import AsyncOdin, Odin, OdinError, _fork, _net
from test_auth import APP, ONE

ECHO = Reply(echo=True)


@pytest.fixture(params=["plain", "TLS"])
def place(request: Any, server: Any, tls: Any) -> Any:
    """Starts a server and gives it with the options of a client for it."""

    def start(*replies: Reply) -> tuple[Server, dict[str, Any]]:
        there = server(*replies, tls=tls[0] if request.param == "TLS" else None)
        return there, {"base_url": there.url, "timeout": 15, **({"verify": tls[1]} if request.param == "TLS" else {})}

    return start


def ask(form: Any, odin: Any, path: str) -> int:
    """The number of the connection that the answer came on. The answer must be that of this very question."""
    answer = form.run(odin.http.request, "GET", path, answer="json")
    assert answer["path"] == path, answer
    number = answer["connection"]
    assert isinstance(number, int)
    return number


def test_parent_and_children_never_share_a_connection(form: Any, place: Any) -> None:
    there, options = place(ECHO)
    odin = form.client(**options)
    first = ask(form, odin, "/before")

    def work(name: str) -> list[int]:
        own = type(form)()  # an event loop does not cross a fork
        return sorted({ask(own, odin.for_user("usr_1"), f"/{name}/{number}") for number in range(40)})

    children = [Child(partial(work, name)) for name in ("one", "two", "three")]
    mine = {ask(form, odin, f"/parent/{number}") for number in range(40)}
    used = [child.result() for child in children]
    assert all(isinstance(numbers, list) and len(numbers) == 1 for numbers in used), used
    assert len({first, *(numbers[0] for numbers in used)}) == 4
    mine.add(ask(form, odin, "/after"))
    assert mine == {first}, "the connection of the parent is as it was"


def test_a_closed_client_stays_closed_in_a_child(form: Any, place: Any) -> None:
    there, options = place(ECHO)
    odin = form.client(**options)
    form.run(odin.close if form.name == "blocking" else odin.aclose)

    def work() -> Any:
        try:
            return ask(type(form)(), odin, "/child")
        except OdinError as error:
            return error.details

    assert Child(work).result() == {"reason": "closed"} and there.seen == []


def test_a_child_of_a_child(form: Any, place: Any) -> None:
    there, options = place(ECHO)
    odin = form.client(**options)
    first = ask(form, odin, "/one")

    def work() -> Any:
        own = type(form)()
        second = ask(own, odin, "/two")
        third = Child(lambda: ask(type(form)(), odin, "/three")).result()
        return [second, third, ask(own, odin, "/two")]

    second, third, again = Child(work).result()
    assert len({first, second, third}) == 3 and again == second and ask(form, odin, "/one") == first


def test_a_call_in_flight_ends_rightly_in_the_parent(place: Any) -> None:
    go = threading.Event()
    there, options = place(Reply(echo=True, after=go), ECHO)
    answers: list[Any] = []
    with Odin(**options) as odin:
        beside = threading.Thread(target=lambda: answers.append(odin.http.request("GET", "/parent", answer="json")))
        beside.start()
        while not there.seen and beside.is_alive():
            beside.join(0.001)
        child = Child(lambda: odin.http.request("GET", "/child", answer="json"))
        try:
            assert child.result() == {"connection": 2, "path": "/child"}
        finally:
            go.set()
            beside.join(30)
        assert answers == [{"connection": 1, "path": "/parent"}]
        assert odin.http.request("GET", "/again", answer="json") == {"connection": 1, "path": "/again"}


def test_a_task_in_flight_ends_rightly_in_the_parent(place: Any) -> None:
    go = threading.Event()
    there, options = place(Reply(echo=True, after=go), ECHO)

    async def main() -> None:
        async with AsyncOdin(**options) as odin:
            task = asyncio.create_task(odin.http.request("GET", "/parent", answer="json"))
            while not there.seen and not task.done():
                await asyncio.sleep(0)
            child = Child(lambda: asyncio.run(odin.http.request("GET", "/child", answer="json")))
            try:
                assert child.result() == {"connection": 2, "path": "/child"}
            finally:
                go.set()
            assert await task == {"connection": 1, "path": "/parent"}
            assert await odin.http.request("GET", "/again", answer="json") == {"connection": 1, "path": "/again"}

    asyncio.run(main())


@pytest.mark.parametrize("begun", [False, True], ids=["not read", "begun"])
def test_a_stream_belongs_to_the_process_that_opened_it(form: Any, place: Any, begun: bool) -> None:
    go = threading.Event()
    pieces = [b"one " * 5000, b"two", b"three"]
    there, options = place(Reply(pieces=pieces, pause=go), ECHO)
    odin = form.client(**options)
    streams = [form.run(odin.http.request, "GET", "/stream", answer="stream")]
    read = [form.next(streams[0])] if begun else []

    def work() -> list[Any]:
        own, seen = type(form)(), []
        for _ in range(2):
            try:
                own.next(streams[0])
            except OdinError as error:
                seen.append(error.details)
        own.close(streams[0])
        streams.clear()
        gc.collect()
        return [*seen, ask(own, odin, "/child")]

    try:
        assert Child(work).result() == [{"reason": "incomplete"}] * 2 + [2]
    finally:
        go.set()
    assert b"".join(read + form.list(streams[0])) == b"".join(pieces)
    assert ask(form, odin, "/again") == 1


def test_a_child_keeps_no_connection_of_its_parent_open(form: Any, place: Any) -> None:
    """The parent closes its connection while the child lives: the server sees the end."""
    there, options = place(ECHO)
    odin = form.client(**options)
    ask(form, odin, "/before")
    hold, let_go = os.pipe()
    child = Child(lambda: len(os.read(hold, 1)))
    try:
        form.run(odin.close if form.name == "blocking" else odin.aclose)
        assert there.ended.wait(10)
    finally:
        os.write(let_go, b"x")
        assert child.result() == 1
        os.close(hold)
        os.close(let_go)


def test_closing_in_the_child_leaves_the_parent_alone(form: Any, place: Any) -> None:
    there, options = place(ECHO)
    odin = form.client(**options)
    ask(form, odin, "/before")

    def work() -> int:
        own = type(form)()
        own.run(odin.close if form.name == "blocking" else odin.aclose)
        gc.collect()
        return 1

    assert Child(work).result() == 1
    assert ask(form, odin, "/after") == 1


def test_a_lock_that_a_thread_held_does_not_stop_the_child(place: Any) -> None:
    there, options = place(ECHO)
    with Odin(**options) as odin:
        odin.http.request("GET", "/before", answer="json")
        with odin.http._transport._pool._optional_thread_lock:  # type: ignore[attr-defined]
            child = Child(lambda: odin.http.request("GET", "/child", answer="json"))
        assert child.result() == {"connection": 2, "path": "/child"}


# When a client cannot be made ready for the child


def connections(there: Server) -> int:
    """How many connections to this server the process holds, whoever in it holds them."""
    address, count = there.socket.getsockname(), 0
    for number in range(1024):
        try:
            one = socket.socket(fileno=number)
        except OSError:
            continue  # not open, or not a socket
        try:
            count += one.getpeername() == address
        except OSError:
            pass  # it listens, or its other side has gone
        finally:
            one.detach()
    return count


def problem(form: Any, function: Any, *arguments: Any, **options: Any) -> str:
    try:
        form.run(function, *arguments, **options)
    except RuntimeError as error:
        return str(error)
    except OdinError as error:
        return f"OdinError: {error}"
    return "no error"


@pytest.mark.parametrize("failure", ["after the first", "no file can be opened"])
def test_a_client_that_a_fork_broke_reaches_nothing(form: Any, place: Any, monkeypatch: Any, failure: str) -> None:
    there, options = place(Reply(pieces=[b"a"]), ECHO)
    odin = form.client(**options)
    stream = form.run(odin.http.request, "GET", "/one", answer="stream")
    assert ask(form, odin, "/two") == 2
    assert form.list(stream) == [b"a"] and connections(there) == 2
    asked = len(there.seen)
    if failure == "after the first":
        done: list[int] = []

        def once(descriptor: int) -> None:
            if done:
                raise ValueError("made up")
            done.append(descriptor)
            _fork.cut(descriptor)

        monkeypatch.setattr(_net, "cut", once)
    else:
        monkeypatch.setattr(os, "devnull", "/missing/file")

    def work() -> list[Any]:
        own = type(form)()
        found: list[Any] = [connections(there)]
        for client in (odin, odin.for_user("usr_1"), odin.with_timeout(None)):
            found.append(problem(own, client.http.request, "GET", "/child", answer="json"))
            found.append(problem(own, client.auth.verify, ONE.token(there.url), audience=APP))
        own.run(odin.close if form.name == "blocking" else odin.aclose)
        gc.collect()
        return [*found, connections(there)]

    # A thread of the parent is in the pool at this moment: nothing in the child may wait for it.
    with odin.http._transport._pool._optional_thread_lock if form.name == "blocking" else nullcontext():
        child = Child(work)
    first, *problems, last = child.result()
    assert (first, last) == (0, 0)
    assert len(problems) == 6 and len(set(problems)) == 1
    assert "fork" in problems[0] and "make a new client" in problems[0]
    assert len(there.seen) == asked and connections(there) == 2
    assert {ask(form, odin, "/three"), ask(form, odin, "/four")} <= {1, 2}


def test_a_stream_or_a_key_set_that_a_fork_broke(form: Any, place: Any, monkeypatch: Any) -> None:
    go = threading.Event()
    there, options = place(Reply(pieces=[b"a", b"b"], pause=go), ECHO)
    odin = form.client(**options)
    stream = form.run(odin.http.request, "GET", "/one", answer="stream")

    def fail(*things: Any) -> None:
        raise ValueError("made up")

    monkeypatch.setattr("iraven_odin._stream.keep", fail)
    monkeypatch.setattr("iraven_odin.auth._Keys", fail)

    def work() -> list[str]:
        own = type(form)()
        found = [problem(own, stream.__next__ if form.name == "blocking" else stream.__anext__),
                 problem(own, odin.auth.verify, ONE.token(there.url), audience=APP)]
        own.close(stream)
        return [*found, str(ask(own, odin, "/child"))]

    try:
        *problems, number = Child(work).result()
    finally:
        go.set()
    assert all("make a new client" in one for one in problems) and number == "2", problems
    assert form.list(stream) == [b"a", b"b"]


# Traces


def test_a_child_sends_its_own_spans_and_not_those_of_the_parent(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin = client(there.url)

    def block(name: str) -> None:
        with odin.span(name):
            pass

    with odin.trace("open at the fork") as t:
        block("waits in the parent")

        def work() -> Any:
            own = type(form)()
            block("of the child")
            with t.span("joined by name"):
                pass
            t.__exit__(None, None, None)  # not the child's to report
            waiting = odin.stats().spans_waiting
            return [waiting, own.run(odin.flush, 15)]

        with odin._traces._lock:  # held by the parent at this moment
            child = Child(work)
        assert child.result() == [2, True]
    assert form.run(odin.flush, 15)
    names = [span["name"] for span in there.taken["spans"]]
    assert sorted(names) == ["joined by name", "of the child", "open at the fork", "waits in the parent"]
    spans = there.named()
    assert spans["joined by name"]["parent"] == spans["open at the fork"]["span"]
    # A worker process lives longer than the block it was started in, so it does not stay in that trace.
    assert spans["of the child"]["trace"] != spans["open at the fork"]["trace"]


def test_a_child_that_ends_as_a_program_sends_what_waits(saga: Any) -> None:
    there = saga()
    text = ("import os\nfrom iraven_odin import Odin\nodin = Odin()\nwith odin.trace('parent'):\n    pass\n"
            "child = os.fork()\nif not child:\n    with odin.trace('child'):\n        pass\nelse:\n    os.waitpid(child, 0)\n")
    done = subprocess.run([sys.executable, "-W", "ignore", "-c", text], capture_output=True, text=True, timeout=60,
                          env={**os.environ, "ODIN_BASE_URL": there.url, "ODIN_KEY": KEY})
    assert done.returncode == 0 and sorted(span["name"] for span in there.taken["spans"]) == ["child", "parent"], done.stderr


def test_a_child_of_a_block_of_facts_sends_no_content(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin = client(there.url)

    def work() -> Any:
        for block in (odin.span("a"), odin.for_user("usr_1").trace("b", input="the content")):
            with block as one:
                one.output = "the content"
        return type(form)().run(odin.flush, 15)

    with odin.trace("t", capture="facts"):
        assert Child(work).result() is True
    assert sorted(span["name"] for span in there.taken["spans"]) == ["a", "b"]
    assert all(b"the content" not in seen.body for seen in there.seen)


def test_the_client_of_a_vendor_after_a_fork(form: Any, client: Any, server: Any, monkeypatch: Any) -> None:
    monkeypatch.setitem(sys.modules, "openai", types.ModuleType("openai"))
    there = server(ECHO)
    options = client(there.url).huginn.openai()

    def call(own: Any) -> Any:
        return own.run(options["http_client"].post, options["base_url"] + "/chat/completions", json={}).json()["connection"]

    first = call(form)
    assert Child(lambda: call(type(form)())).result() != first and call(form) == first


def test_traces_that_a_fork_broke(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    there = saga()
    odin = client(there.url)

    def fail(*things: Any) -> None:
        raise ValueError("made up")

    monkeypatch.setattr("iraven_odin.trace._send.Sender.forked", fail)

    def work() -> list[str]:
        with odin.trace("t"):  # the program goes on
            pass
        return [problem(type(form)(), odin.flush, 1), problem(type(form)(), lambda: odin.stats())]

    with odin._traces._lock:
        child = Child(work)
    assert all("make a new client" in one for one in child.result())
    assert there.asked == []
