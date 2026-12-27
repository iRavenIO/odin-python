import asyncio
from typing import Any

import pytest

from fake import DROP, KEY, Blocking, Reply, no
from iraven_odin import AsyncOdin, Event, OdinError
from iraven_odin.raw import huginn, muninn, saga

SSE = {"content-type": "text/event-stream; charset=utf-8"}
TWO = [b"data: 1\n\n", b"data: 2\n\n"]


def opened(form: Blocking, odin: Any, answer: str = "events", method: str = "GET") -> Any:
    return form.run(odin.http.request, method, "/saga/v1/live", answer=answer)


def broken(form: Blocking, stream: Any) -> tuple[list[Any], OdinError]:
    """What came before the error; a stream that ends without one fails the test."""
    got = []
    with pytest.raises(OdinError) as caught:
        while True:
            got.append(form.next(stream))
    # The error stays: a second question is not answered with an end.
    with pytest.raises(OdinError):
        form.next(stream)
    return got, caught.value


def test_events_however_the_bytes_are_cut(form: Any, client: Any, server: Any) -> None:
    text = (
        "\ufeff: a comment\r\n\r\nevent: span\r\nid: 7\r\ndata: {\"a\":\r\ndata:  1}\r\n\r\n"
        "data\n\nevent: nothing\n\ndata:gr\u00fc\u00df\u2028e\r\rretry: 5\nunknown: x\ndata: last\n\n"
    ).encode()
    want = [Event("span", '{"a":\n 1}', "7"), Event("message", "", "7"), Event("message", "gr\u00fc\u00df\u2028e", "7"),
            Event("message", "last", "7")]
    for size in (1, 2, 3, 7, len(text)):
        pieces = [text[i:i + size] for i in range(0, len(text), size)]
        there = server(Reply(headers=SSE, pieces=pieces))
        assert form.list(opened(form, client(there.url))) == want, size
        assert there.seen[0].headers["accept"] == "text/event-stream"


@pytest.mark.parametrize("answer", ["events", "stream"])
@pytest.mark.parametrize("reply", [
    Reply(headers=SSE, pieces=TWO, end="cut"),
    Reply(headers={**SSE, "content-length": "999"}, body=b"".join(TWO), framed=False),
    Reply(headers=SSE, body=b"".join(TWO), framed=False),
], ids=["cut chunks", "short length", "no way to know the end"])
def test_a_broken_stream_is_an_error_and_never_an_end(form: Any, client: Any, server: Any, answer: str, reply: Reply) -> None:
    got, error = broken(form, opened(form, client(server(reply).url), answer))
    if answer == "events":
        assert [e.data for e in got] == ["1", "2"]
    else:
        assert b"".join(got) == b"".join(TWO)
    assert error.status == 0 and error.details == {"reason": "incomplete"}
    assert error.__context__ is None and error.__cause__ is None


@pytest.mark.parametrize("rest", [b"data: 3", b"data: 3\n", b"event: x\n", b"dat", b"data: \xc3"])
def test_an_event_without_its_end_is_an_error(form: Any, client: Any, server: Any, rest: bytes) -> None:
    got, error = broken(form, opened(form, client(server(Reply(headers=SSE, pieces=[*TWO, rest])).url)))
    assert len(got) == 2 and error.details == {"reason": "incomplete"} and "3" not in str(error)


@pytest.mark.parametrize("line", [b"data: xxxxxxxxxxxxxxxxx", b"data: x\n", b"data:\n", b": a comment without an end"])
def test_an_event_has_a_largest_size(form: Any, client: Any, server: Any, line: bytes) -> None:
    there = server(Reply(headers=SSE, pieces=[*TWO, line], end="endless"))
    got, error = broken(form, opened(form, client(there.url, max_event_bytes=5000).with_timeout(30)))
    assert [e.data for e in got] == ["1", "2"], "what came before is given"
    assert error.details == {"reason": "event_too_large", "max_event_bytes": 5000}
    assert "max_event_bytes" in str(error) and "5000" in str(error)
    assert form.left(there)


def test_the_size_is_that_of_one_event(form: Any, client: Any, server: Any) -> None:
    many = Reply(headers=SSE, pieces=[b": comment\n" * 100, b"data: " + "\u00fc".encode() * 40 + b"\n\n"] * 100)
    assert len(form.list(opened(form, client(server(many).url, max_event_bytes=100)))) == 100
    one = Reply(headers=SSE, pieces=[b"data: 1\n\ndata: " + b"x" * 100 + b"\n\ndata: 3\n\n"])
    got, error = broken(form, opened(form, client(server(one).url, max_event_bytes=100)))
    assert [e.data for e in got] == ["1"] and error.details["reason"] == "event_too_large"


def test_a_stream_that_says_nothing(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(headers=SSE, pieces=TWO, end="hold"))
    got, error = broken(form, opened(form, client(there.url, timeout=0.3)))
    assert len(got) == 2 and error.details == {"reason": "timeout"}
    assert form.left(there)


def test_a_stream_may_last_longer_than_the_limit(form: Any, client: Any, server: Any, monkeypatch: Any) -> None:
    stream = opened(form, client(server(Reply(headers=SSE, pieces=TWO)).url, timeout=30))
    monkeypatch.setattr("iraven_odin._http._now", lambda: 1e12)
    assert len(form.list(stream)) == 2


@pytest.mark.parametrize("answer", ["events", "stream"])
def test_closing_early_frees_the_connection(form: Any, client: Any, server: Any, answer: str) -> None:
    there = server(Reply(headers=SSE, pieces=TWO, end="hold"))
    odin = client(there.url)
    # More streams than the pool has places: each must give its place back.
    for _ in range(3):
        there.gone.clear()
        stream = opened(form, odin, answer)
        assert form.next(stream)
        form.close(stream)
        form.close(stream)
        assert form.left(there), "the server still sees the caller"
        with pytest.raises(ValueError, match="closed"):
            form.next(stream)
    assert odin.http._transport._pool.connections == []


def test_the_with_block_closes(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(headers=SSE, pieces=TWO, end="hold"))
    odin = client(there.url)

    def blocking() -> None:
        with saga.getLive(odin.http) as events:
            for _ in events:
                raise KeyError("mine")

    async def later() -> None:
        async with await saga.getLive_async(odin.http) as events:
            async for _ in events:
                raise KeyError("mine")

    with pytest.raises(KeyError, match="mine"):
        blocking() if form.name == "blocking" else form.run(later)
    assert form.left(there)


def test_a_cancelled_task_frees_the_connection(server: Any) -> None:
    there = server(Reply(headers=SSE, pieces=TWO, end="hold"))

    async def main() -> None:
        async with AsyncOdin(base_url=there.url, key=KEY) as odin:
            stream = await saga.getLive_async(odin.http)
            two = asyncio.Event()

            async def read() -> None:
                seen = 0
                async for _ in stream:
                    seen += 1
                    if seen == 2:
                        two.set()

            task = asyncio.create_task(read())
            await two.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            transport: Any = odin.http._transport
            assert transport._pool.connections == []

    asyncio.run(main())
    assert there.gone.wait(30)


def test_a_task_cancelled_while_it_closes_frees_the_connection(server: Any) -> None:
    """At every point where the task waits, from the call to the end of the closing."""
    async def main(steps: int) -> bool:
        there = server(Reply(headers=SSE, pieces=TWO, end="hold"))
        async with AsyncOdin(base_url=there.url, key=KEY) as odin:
            transport: Any = odin.http._transport
            stream = await saga.getLive_async(odin.http)
            assert (await stream.__anext__()).data == "1"
            task = asyncio.create_task(stream.aclose())
            for _ in range(steps):
                await asyncio.sleep(0)
            done = task.done()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            assert steps == 0 or transport._pool.connections == [], steps
            return done

    for steps in range(100):
        if asyncio.run(main(steps)):
            return
    pytest.fail("the closing never ended")


def test_a_finished_stream_gives_its_connection_to_the_next_call(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(headers=SSE, pieces=TWO))
    odin = client(there.url)
    for _ in range(3):
        stream = opened(form, odin)
        assert len(form.list(stream)) == 2
        assert form.list(stream) == []
    assert len(there.open) == 1


def test_a_stream_that_does_not_begin(form: Any, client: Any, server: Any, waits: Any) -> None:
    there = server(DROP, Reply(503), Reply(headers=SSE, pieces=TWO))
    assert len(form.list(opened(form, client(there.url)))) == 2 and waits == [0.5, 1]
    with pytest.raises(OdinError) as caught:
        opened(form, client(server(no(403, "forbidden")).url))
    assert (caught.value.status, caught.value.code) == (403, "forbidden")


def test_a_begun_stream_is_never_asked_for_again(form: Any, client: Any, server: Any, waits: Any) -> None:
    there = server(Reply(headers=SSE, pieces=TWO, end="cut"))
    broken(form, opened(form, client(there.url)))
    assert len(there.seen) == 1 and waits == []


def test_an_answer_that_is_not_a_stream(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(headers={"content-type": "application/json"}))
    with pytest.raises(OdinError, match="HTTP 200 with an answer that is not a stream of events"):
        form.run(form.raw(huginn, "createChatCompletion_stream"), client(there.url).http, body={"model": "m"})


def test_a_file_as_a_stream(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(headers={"content-type": "application/gzip"}, pieces=[b"a" * 70_000, b"b"]))
    stream = form.run(form.raw(muninn, "getSpaceExport_stream"), client(there.url).http, space="me")
    assert b"".join(form.list(stream)) == b"a" * 70_000 + b"b"


def test_a_print_of_a_stream_or_an_event_shows_no_content(form: Any, client: Any, server: Any) -> None:
    stream = opened(form, client(server(Reply(headers=SSE, pieces=[b"data: private\n\n"])).url))
    event = form.next(stream)
    assert event.data == "private" and "private" not in repr(event) + repr(stream) + repr(vars(stream))
