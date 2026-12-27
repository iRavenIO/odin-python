"""`Odin(capture="facts")`: a client that sends no content, wherever its calls run."""

import asyncio
import contextvars
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from fake import KEY
from iraven_odin import AsyncOdin, Odin
from iraven_odin.raw import huginn
from test_huginn import CHAT, headers_of, vendor, vendors as vendors
from test_trace import PICTURE, SECRET, flushed, pauses as pauses, step


def in_a_thread(work: Callable[[], Any]) -> None:
    thread = threading.Thread(target=work)
    thread.start()
    thread.join(60)


def in_a_pool(work: Callable[[], Any]) -> None:
    with ThreadPoolExecutor(1) as pool:
        pool.submit(work).result(60)


def in_an_executor(work: Callable[[], Any]) -> None:
    async def main() -> None:
        await asyncio.get_running_loop().run_in_executor(None, work)

    asyncio.run(main())


class Request:
    """The part of anthropic.APIRequest that the middleware uses."""

    path = "/v1/messages"
    headers: dict[str, str] = {}

    def copy(self, *, headers: dict[str, str]) -> dict[str, str]:
        return headers


def test_a_client_of_facts_sends_no_content_whatever_the_context(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin: Any = client(there.url, capture="facts")
    call = form.raw(huginn, "createChatCompletion")
    by_anthropic: list[Any] = []

    async def answer(request: Any) -> Any:
        return request

    @odin.traced("traced", input=True, output=True)  # type: ignore[untyped-decorator]
    def tool(text: str) -> str:
        return text

    def fill(s: Any) -> None:
        s.input = s.output = SECRET
        s.attach(PICTURE + SECRET.encode(), "image/png")
        s.score("helpful", 1, comment=SECRET)

    def work() -> None:
        for one in (odin, odin.for_user("usr_1"), odin.with_timeout(50)):
            form.inside(one.span("a span", input=SECRET), fill)
            form.inside(one.trace("asks for more", input=SECRET, capture="content"), fill)
            tool(SECRET)
            form.run(one.score, "trc_1", "helpful", 1, comment=SECRET)
            form.run(call, one.http, body=CHAT)
            vendor(form, one.huginn.openai())
            [middleware] = one.huginn.anthropic()["middleware"]
            by_anthropic.append(middleware(Request(), lambda request: request) if form.name == "blocking"
                                else form.run(middleware, Request(), answer))

    def generator() -> Iterator[None]:
        work()
        yield

    async def coroutine() -> None:
        work()

    with odin.trace("t", capture="facts"):
        one, two = generator(), coroutine()
        in_a_thread(work)
        in_a_pool(work)
        in_an_executor(work)
    next(one)
    step(two)
    contextvars.Context().run(work)
    flushed(form, odin)
    places = 6
    sent = headers_of(there, "completions")
    assert len(sent) == places * 3 * 2 and all(headers["odin-trace"] == "facts" for headers in sent)
    assert len(by_anthropic) == places * 3 and all(headers["odin-trace"] == "facts" for headers in by_anthropic)
    assert len(there.taken["spans"]) == 1 + places * 3 * 3 and len(there.taken["scores"]) == places * 3 * 3
    assert not any({"input", "output", "media", "comment"} & one.keys() for one in there.taken["spans"] + there.taken["scores"])
    assert all(SECRET.encode() not in seen.body for seen in there.seen) and not headers_of(there, "media")


def test_a_call_that_keeps_nothing_stays_so(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    form.run(form.raw(huginn, "createChatCompletion"), client(there.url, capture="facts").http, body=CHAT, odin_trace="off")
    assert headers_of(there, "completions")[0]["odin-trace"] == "off"


def test_a_client_of_facts_in_the_trace_of_another(form: Any, client: Any, saga: Any) -> None:
    """Its blocks lower what runs inside them, and not the block around."""
    there = saga()
    odin, facts = client(there.url), client(there.url, capture="facts")

    def inside(s: Any) -> None:
        s.output = SECRET
        form.inside(odin.span("inside", input=SECRET), lambda _: None)

    def work(t: Any) -> None:
        t.output = "content"
        form.inside(facts.span("of facts", input=SECRET), inside)
        form.inside(odin.span("beside", input="content"), lambda _: None)

    form.inside(odin.trace("around"), work)
    flushed(form, odin)
    flushed(form, facts)
    spans = there.named()
    assert {name for name, span in spans.items() if {"input", "output"} & span.keys()} == {"around", "beside"}
    assert len({span["trace"] for span in spans.values()}) == 1 and len(spans) == 4
    assert all(SECRET.encode() not in seen.body for seen in there.seen)


@pytest.mark.parametrize("kind", [Odin, AsyncOdin])
def test_what_is_kept_is_one_of_two(kind: Any) -> None:
    for wrong in ("fact", "off", None, True):
        with pytest.raises(ValueError, match="capture"):
            kind(base_url="http://127.0.0.1:1", key=KEY, capture=wrong)
