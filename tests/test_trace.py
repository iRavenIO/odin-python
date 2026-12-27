"""Traces: what a block records, whose child it is, and that the program never waits or fails for it."""

import asyncio
import base64
import contextvars
import copy
import dataclasses
import functools
import gc
import hashlib
import inspect
import json
import logging
import os
import pickle
import re
import subprocess
import sys
import threading
import time
import traceback
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, NamedTuple

import pytest

from fake import DROP, HOLD, KEY, Blocking, Reply, Saga, no
from iraven_odin import AsyncOdin, Odin, OdinError, _context
from iraven_odin.trace import _record, _send, _span

if TYPE_CHECKING:
    from typing_extensions import assert_type

ID = re.compile(r"[A-Za-z0-9._:-]{1,64}")
SECRET = "the-content-of-a-user"
SLEEP = _send.Sender._sleep  # the real one


@Odin(base_url="http://127.0.0.1:1", key=KEY).traced
def module_level() -> Iterator[int]:
    yield 1


@pytest.fixture(autouse=True)
def pauses(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[float]]:
    """The sender writes its waits between two tries down and does not wait."""
    seen: list[float] = []

    def pause(self: Any, seconds: float) -> bool:
        seen.append(seconds)
        return True

    monkeypatch.setattr(_send.Sender, "_sleep", pause)
    monkeypatch.setattr(_send, "SCORE_LATER", 0.0)
    yield seen
    # No sender goes on into the next test.
    for sender in list(_send._senders):
        thread = sender._thread
        sender.ending(0.0)
        if thread is not None:
            thread.join(30)
            assert not thread.is_alive()


def flushed(form: Blocking, odin: Any) -> None:
    assert form.run(odin.flush, 30)


def nothing(_: Any) -> None:
    pass


# What a block records


def test_Span_RecordsTimeResultFailure(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    there = saga()
    odin = client(there.url)
    ticks = iter([100.0, 100.25, 101.0, 102.5, 103.0, 104.0])
    monkeypatch.setattr(_span, "_tick", lambda: next(ticks))
    problem = ValueError(SECRET)

    def work(t: Any) -> str:
        def good(s: Any) -> None:
            s.output = {"found": 2}

        def bad(_: Any) -> None:
            raise problem

        form.inside(t.span("retrieve", kind="retrieval", input="a question"), good)
        with pytest.raises(ValueError) as caught:
            form.inside(t.span("tool", kind="tool", meta={"round": 1}), bad)
        assert caught.value is problem and problem.__context__ is None and problem.__cause__ is None
        return "the result"

    before = datetime.now(timezone.utc)
    assert form.inside(odin.trace("answer", session="ses_1", tags={"feature": "help"}), work) == "the result"
    flushed(form, odin)
    spans = there.named()
    root, retrieve, tool = spans["answer"], spans["retrieve"], spans["tool"]
    assert (root["ms"], retrieve["ms"], tool["ms"]) == (4000, 750, 500)
    assert (root["status"], retrieve["status"], tool["status"]) == ("ok", "ok", "error")
    assert tool["meta"] == {"round": "1", "error": "ValueError"} and SECRET not in json.dumps(spans)
    assert retrieve["input"] == "a question" and json.loads(retrieve["output"]) == {"found": 2}
    assert root["session"] == "ses_1" and retrieve["session"] == "ses_1" and root["tags"] == {"feature": "help"}
    at = {name: datetime.fromisoformat(span["at"].replace("Z", "+00:00")) for name, span in spans.items()}
    # The time of an inner block is that of the outer one and what the steady clock counted since.
    assert at["retrieve"] - at["answer"] == timedelta(seconds=0.25)
    assert at["tool"] - at["answer"] == timedelta(seconds=2.5)
    assert abs(at["answer"] - before) < timedelta(minutes=1)
    for span in spans.values():
        assert ID.fullmatch(span["trace"]) and ID.fullmatch(span["span"])
        assert not span["span"].startswith("cal_") and not span["trace"].startswith("own_")


def test_a_clock_that_is_set_back_changes_no_duration(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    there = saga()
    odin = client(there.url)
    now = [2_000_000_000.0]
    monkeypatch.setattr(_span, "_wall", lambda: now[0])
    assert _span._tick is time.perf_counter  # nobody can set it, so no test can set it back

    def work(t: Any) -> None:
        now[0] -= 3600
        form.inside(t.span("inner"), nothing)

    form.inside(odin.trace("outer"), work)
    flushed(form, odin)
    spans = there.named()
    assert 0 <= spans["inner"]["ms"] <= spans["outer"]["ms"] < 60_000
    assert spans["inner"]["at"] >= spans["outer"]["at"]


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit, asyncio.CancelledError, GeneratorExit])
def test_an_end_that_is_no_exception_goes_on(client: Any, saga: Any, error: type[BaseException]) -> None:
    there = saga()
    with Odin(base_url=there.url, key=KEY) as odin:
        with pytest.raises(error):
            with odin.trace("cut off"):
                raise error()
    status = "ok" if error is GeneratorExit else "error"
    assert there.named()["cut off"]["status"] == status


def test_what_does_not_fit_is_made_to_fit(form: Any, client: Any, saga: Any) -> None:
    """The server refuses a batch for one wrong field, so nothing wrong is sent, and nothing is raised."""
    there = saga()
    odin = client(there.url)

    class Bad:
        def __str__(self) -> str:
            raise RuntimeError("no text")

        __repr__ = __str__

    tags = {"ok": "v" * 300, "Not a name": "x", "number": 3, "yes": True, "none": None, "bad": Bad(),
            **{f"more_{index}": "x" for index in range(20)}}

    def work(t: Any) -> None:
        def inner(s: Any) -> None:
            s.input = Bad()
            s.output = {"a": Bad(), "b": b"bytes", "nan": float("nan"), 3: "three"}

        form.inside(t.span("n" * 300, kind="unheard of"), inner)
        form.inside(t.span(""), nothing)
        form.inside(t.span(Bad()), nothing)
        form.inside(t.span("half a character \ud800"), nothing)

    form.inside(odin.trace("t", tags=tags, session="s" * 300), work)
    flushed(form, odin)
    spans = there.taken["spans"]
    root = there.named()["t"]
    assert len(spans) == 5 and len(root["tags"]) == 16 and len(root["session"]) == 256
    assert root["tags"]["ok"] == "v" * 256 and root["tags"]["number"] == "3" and root["tags"]["yes"] == "true"
    assert not {"Not a name", "none", "bad"} & root["tags"].keys()
    long = there.named()["n" * 200]
    assert long["kind"] == "custom" and long["input"] == "[Bad]"
    assert json.loads(long["output"]) == {"a": "[Bad]", "b": "[bytes]", "nan": "nan", "3": "three"}
    assert all(1 <= len(span["name"]) <= 200 for span in spans)
    assert odin.stats().spans_dropped == 0


# Whose child


def test_Nested_And_Parallel_RightParents(client: Any, saga: Any) -> None:
    there = saga()

    async def main() -> None:
        async with AsyncOdin(base_url=there.url, key=KEY) as odin:
            both = asyncio.Event()

            async def branch(name: str) -> None:
                with odin.span(name):
                    if name == "b":
                        both.set()
                    await both.wait()  # both are open at the same time
                    await asyncio.sleep(0)
                    with odin.span(name + ".inner"):
                        await asyncio.sleep(0)

            with odin.trace("root") as t:
                await asyncio.gather(branch("a"), branch("b"))
                await asyncio.to_thread(lambda: t.span("in a thread").__enter__().__exit__(None, None, None))
                with odin.span("after"):
                    pass

    asyncio.run(main())
    spans = there.named()
    parents = {name: next((n for n, s in spans.items() if s["span"] == span.get("parent")), None) for name, span in spans.items()}
    assert parents == {"root": None, "a": "root", "b": "root", "a.inner": "a", "b.inner": "b", "in a thread": "root", "after": "root"}
    assert len({span["trace"] for span in spans.values()}) == 1 and len({span["span"] for span in spans.values()}) == 7


def test_Nested_And_Parallel_RightParents_in_threads(saga: Any) -> None:
    there = saga()
    gate = threading.Barrier(2)
    with Odin(base_url=there.url, key=KEY) as odin:

        def branch(t: Any, name: str) -> None:
            with t.span(name):
                gate.wait(30)
                with odin.span(name + ".inner"):
                    gate.wait(30)

        with odin.trace("root") as t:
            threads = [threading.Thread(target=branch, args=(t, name)) for name in "ab"]
            for one in threads:
                one.start()
            for one in threads:
                one.join(30)
    spans = there.named()
    assert {spans[name]["parent"] for name in "ab"} == {spans["root"]["span"]}
    assert all(spans[name + ".inner"]["parent"] == spans[name]["span"] for name in "ab")
    assert len({span["trace"] for span in spans.values()}) == 1


def test_two_requests_of_a_server_never_share_a_trace(saga: Any) -> None:
    """A worker that the first request started lives on, with the context of that request."""
    there = saga()

    async def main() -> None:
        async with AsyncOdin(base_url=there.url, key=KEY) as odin:
            jobs: asyncio.Queue[str] = asyncio.Queue()
            workers: list[asyncio.Task[None]] = []
            inside = asyncio.Event()

            async def worker() -> None:
                while True:
                    name = await jobs.get()
                    with odin.span("job of " + name):
                        pass
                    jobs.task_done()

            async def request(name: str) -> None:
                with odin.trace(name):
                    if not workers:
                        workers.append(asyncio.create_task(worker()))
                    if name == "one":
                        await inside.wait()
                    else:
                        inside.set()
                    await asyncio.sleep(0)
                    with odin.span("step of " + name):
                        pass

            await asyncio.gather(*(asyncio.create_task(request(name)) for name in ("one", "two")))
            await asyncio.create_task(request("three"))
            jobs.put_nowait("three")
            await jobs.join()
            workers[0].cancel()

    asyncio.run(main())
    spans = there.named()
    traces = {name: spans[name]["trace"] for name in ("one", "two", "three")}
    assert len(set(traces.values())) == 3
    assert all(spans["step of " + name]["trace"] == trace for name, trace in traces.items())
    assert spans["job of three"]["trace"] not in traces.values() and "parent" not in spans["job of three"]


def test_a_block_that_ends_in_another_context_changes_nothing_there(saga: Any) -> None:
    there = saga()
    with Odin(base_url=there.url, key=KEY) as odin:
        first = odin.trace("first")
        elsewhere = contextvars.copy_context()
        elsewhere.run(first.__enter__)
        with odin.trace("second"):
            first.__exit__(None, None, None)  # as the collector does with a generator that was left
            with odin.span("inner"):
                pass
        elsewhere.run(lambda: odin.span("later").__enter__().__exit__(None, None, None))
    spans = there.named()
    assert spans["inner"]["parent"] == spans["second"]["span"]
    assert spans["later"]["trace"] not in (spans["first"]["trace"], spans["second"]["trace"])


def test_users_and_installations_do_not_share_a_trace(form: Any, client: Any, saga: Any) -> None:
    here, there = saga(), saga()
    odin, other = client(here.url), client(there.url)
    clients = {"same": odin.for_user("usr_1"), "no user": odin, "another user": odin.for_user("usr_2"),
               "another place": other, "another key": client(here.url, key=KEY + "x")}

    def work(_: Any) -> None:
        for name, one in clients.items():
            form.inside(one.span(name), nothing)

    form.inside(odin.for_user("usr_1").trace("root"), work)
    for one in clients.values():
        flushed(form, one)
    spans = {**here.named(), **there.named()}
    joined = {name for name in clients if spans[name]["trace"] == spans["root"]["trace"]}
    assert joined == {"same", "no user"}
    users = {span["name"]: headers.get("odin-user") for kind, headers, body in here.asked for span in body["spans"]}
    assert users == {"root": "usr_1", "same": "usr_1", "no user": "usr_1", "another user": "usr_2", "another key": None}


# Content


def test_CaptureFacts_SendsNoContent(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin: Odin = client(there.url)

    @odin.traced(input=True, output=True)
    def tool(question: str) -> str:
        return question

    def work(t: Any) -> None:
        def inner(s: Any) -> None:
            s.output = SECRET
            s.attach(b"\x89PNG" + SECRET.encode(), "image/png")

        form.inside(t.span("inner", input=SECRET), inner)
        tool(SECRET)
        t.input = t.output = SECRET
        t.score("helpful", 1, comment=SECRET)

    form.inside(odin.trace("root", capture="facts"), work)
    flushed(form, odin)
    assert {"root", "inner"} < there.named().keys() and len(there.taken["scores"]) == 1
    assert all(SECRET.encode() not in seen.body for seen in there.seen)
    assert not any({"input", "output", "media", "comment"} & one.keys() for one in there.taken["spans"] + there.taken["scores"])
    assert not any(kind == "media" for kind, _, _ in there.asked)


def step(work: Any) -> Any:
    """The end of a coroutine that waits for nothing."""
    try:
        work.send(None)
    except StopIteration as stop:
        return stop.value
    raise AssertionError("it waited for something")


def test_facts_hold_for_everything_that_begins_inside(form: Any, client: Any, saga: Any) -> None:
    """Joined to the trace or not, and also when it goes on after the block has ended."""
    here, there = saga(), saga()
    odin: Odin = client(here.url)
    user, other = odin.for_user("usr_1"), client(there.url)
    record = {"input": True, "output": True}

    @odin.traced("a function", **record)  # type: ignore[call-overload,untyped-decorator]
    def function(text: str) -> str:
        return text

    @odin.traced("a generator", **record)  # type: ignore[call-overload,untyped-decorator]
    def generator(text: str) -> Iterator[str]:
        yield text

    @odin.traced("a coroutine", **record)  # type: ignore[call-overload,untyped-decorator]
    async def coroutine(text: str) -> str:
        return text

    @odin.traced("an async generator", **record)  # type: ignore[call-overload,untyped-decorator]
    async def async_generator(text: str) -> AsyncIterator[str]:
        yield text

    async def collect(items: Any) -> list[Any]:
        return [item async for item in items]

    def fill(s: Any) -> None:
        s.input = s.output = SECRET
        s.attach(PICTURE + SECRET.encode(), "image/png")
        s.score("helpful", 1, comment=SECRET)

    outer = odin.trace("the trace around")
    before = user.span("made before", input=SECRET)
    before.output = SECRET
    before.attach(PICTURE + SECRET.encode(), "image/png")
    before.score("helpful", 1, comment=SECRET)
    later: list[Callable[[], Any]] = []
    blocks = 0

    def work(t: Any) -> None:
        nonlocal blocks
        for block in (odin.span("a child"), user.span("of a user"), user.trace("a trace of a user"), odin.trace("a new trace"),
                      odin.trace("asks for more", capture="content"), other.span("at another place"),
                      outer.span("a child of the content around")):
            form.inside(block, fill)
            blocks += 1
        form.inside(before, nothing)
        thread = threading.Thread(target=contextvars.copy_context().run, args=(function, SECRET))
        thread.start()
        thread.join(30)
        outer.score("helpful", 1, comment=SECRET)
        form.run(odin.score, t.trace_id, "helpful", 1, comment=SECRET)
        made = user.span("made inside")
        context, one, two = contextvars.copy_context(), generator(SECRET), async_generator(SECRET)
        next(one)
        step(two.__anext__())
        assert step(coroutine(SECRET)) == SECRET
        blocks += 1
        later.append(lambda: form.inside(t.span("a late child"), fill))
        later.extend([lambda: form.inside(made, fill), lambda: context.run(function, SECRET), lambda: list(one),
                      lambda: step(collect(two)), lambda: context.run(form.inside, user.trace("in a copied context"), fill)])

    with outer:
        form.inside(odin.trace("t", capture="facts"), work)
    for run in later:
        run()
    function("open again")  # outside, all is as before
    list(generator("open again"))
    assert step(coroutine("open again")) == "open again"
    for one in (odin, other):
        flushed(form, one)
    spans = here.taken["spans"] + there.taken["spans"]
    assert len(spans) == 2 + blocks + 2 + len(later) + 3
    assert all(SECRET.encode() not in seen.body for seen in here.seen + there.seen)
    assert not any(kind == "media" for kind, _, _ in here.asked + there.asked)
    assert [span["output"] for span in spans if "output" in span] == ["open again"] * 3


def test_facts_hold_for_a_task_that_outlives_the_block(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin: Odin = client(there.url)

    @odin.traced(input=True, output=True)
    def tool(text: str) -> str:
        return text

    async def main() -> None:
        ended = asyncio.Event()

        async def work() -> None:
            await ended.wait()
            tool(SECRET)
            await asyncio.to_thread(tool, SECRET)
            async with odin.for_user("usr_1").trace("t") as t:
                t.input = SECRET

        with odin.trace("t", capture="facts"):
            task = asyncio.create_task(work())
        ended.set()
        await task

    asyncio.run(main())
    flushed(form, odin)
    assert len(there.taken["spans"]) == 4 and all(SECRET.encode() not in seen.body for seen in there.seen)


def test_nothing_is_recorded_that_was_not_asked_for(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin: Odin = client(there.url)

    @odin.traced
    def tool(question: str) -> str:
        return question

    assert tool(SECRET) == SECRET
    flushed(form, odin)
    assert SECRET.encode() not in there.seen[0].body
    assert not {"input", "output"} & there.taken["spans"][0].keys()


def test_secrets_are_left_out_of_recorded_arguments(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin: Odin = client(there.url)

    class Tool:
        @odin.traced(input=True, output=True)
        def run(self, city: str, api_key: str, *rest: Any, userToken: str = "", **more: Any) -> dict[str, Any]:
            return {"city": city, "Authorization": SECRET, "max_tokens": 5}

    Tool().run("Oslo", SECRET, 1, userToken=SECRET, password=SECRET, headers={"X-Api-Key": SECRET, "accept": "json"},
               text=f"with {KEY} inside", secrets=[SECRET])
    flushed(form, odin)
    body = there.seen[0].body.decode()
    assert SECRET not in body and KEY not in body
    span = there.taken["spans"][0]
    assert json.loads(span["input"]) == {
        "city": "Oslo", "api_key": "[hidden]", "rest": [1], "userToken": "[hidden]", "password": "[hidden]",
        "headers": {"X-Api-Key": "[hidden]", "accept": "json"}, "text": "with [credential] inside", "secrets": "[hidden]",
    }
    assert json.loads(span["output"]) == {"city": "Oslo", "Authorization": "[hidden]", "max_tokens": 5}


@pytest.mark.parametrize("name, looks", [
    ("password", True), ("PASSWORD", True), ("dbPassword", True), ("api_key", True), ("apikey", True), ("X-Api-Key", True),
    ("key", True), ("access_token", True), ("accesstoken", True), ("token", True), ("clientSecret", True), ("Authorization", True),
    ("auth", True), ("cookie", True), ("pin", True), ("credentials", True), ("privateKey", True), ("passphrase", True),
    ("monkey", False), ("keyboard", False), ("author", False), ("question", False), ("spin", False), ("compass", False),
])
def test_the_rule_of_secret_names(name: str, looks: bool) -> None:
    assert _record.secret(name) is looks


def test_objects_with_named_fields_are_read_by_their_names() -> None:
    """Without a call of the program's code: a property or a `__getattribute__` could raise, or ask a database."""

    class Row(NamedTuple):
        city: str
        password: str

    class Guard:
        def __getattribute__(self, name: str) -> Any:
            raise RuntimeError("the program's code ran")

    @dataclasses.dataclass
    class Plain(Guard):
        city: str
        api_key: str
        shy: str = dataclasses.field(default=SECRET, repr=False)

        @property
        def slow(self) -> str:
            raise RuntimeError("the program's code ran")

    class Slots:
        __slots__ = ("city", "missing", "token")

    class Named:  # as attrs and pydantic describe a field
        def __init__(self, name: str, shown: Any = True) -> None:
            self.name, self.repr = name, shown

    class Attrs(Guard):
        __attrs_attrs__ = (Named("city"), Named("_password"), Named("shy", False))

    class Masking(Guard):  # attrs takes a function that prints the field
        __attrs_attrs__ = (Named("city"), Named("shy", lambda value: "***"))

    class Pydantic(Guard):
        __pydantic_fields__ = {"city": Named("city"), "secret_word": Named("secret_word"), "shy": Named("shy", False)}

    class SecretStr:  # as that of pydantic: its value stands in an attribute
        def __init__(self, value: str) -> None:
            self._secret_value = value

    masking = Masking()
    object.__setattr__(masking, "city", "Oslo")
    object.__setattr__(masking, "shy", SECRET)

    slots = Slots()
    slots.city, slots.token = "Oslo", SECRET  # type: ignore[attr-defined]
    Slots.__dataclass_fields__ = {name: Named(name) for name in Slots.__slots__}  # type: ignore[attr-defined]
    attrs, pydantic = Attrs(), Pydantic()
    for one, names in ((attrs, ("city", "_password", "shy")), (pydantic, ("city", "secret_word", "shy"))):
        for name in names:
            object.__setattr__(one, name, "Oslo" if name == "city" else SECRET)
    for value, seen in [
        (Row("Oslo", SECRET), {"city": "Oslo", "password": "[hidden]"}),
        (Plain("Oslo", SECRET), {"city": "Oslo", "api_key": "[hidden]", "shy": "[hidden]"}),
        (slots, {"city": "Oslo", "token": "[hidden]"}),
        (attrs, {"city": "Oslo", "_password": "[hidden]", "shy": "[hidden]"}),
        (pydantic, {"city": "Oslo", "secret_word": "[hidden]", "shy": "[hidden]"}),
        (masking, {"city": "Oslo", "shy": "[hidden]"}),
        ({"city": SecretStr(SECRET)}, {"city": "[SecretStr]"}),
        (object(), "[object]"), (Row, "[type]"), ((1, 2), [1, 2]),
    ]:
        assert json.loads(_record.content([value])) == [seen]

    class Strange(tuple[Any, ...]):
        _fields = ("one",)

    assert json.loads(_record.content([Strange((SECRET, SECRET))])) == ["[Strange]"]  # its names cannot be known


@pytest.mark.parametrize("value, seen", [
    # One header, variable or field as a pair with names for its two halves, in any order.
    ({"name": "authorization", "value": SECRET}, {"name": "authorization", "value": "[hidden]"}),
    ({"value": SECRET, "name": "DB_PASSWORD"}, {"value": "[hidden]", "name": "DB_PASSWORD"}),
    ({"Key": "x-api-key", "Value": SECRET}, {"Key": "[hidden]", "Value": "[hidden]"}),
    ({"key": "session-token", "value": SECRET}, {"key": "[hidden]", "value": "[hidden]"}),
    ({"header": "Cookie", "values": [SECRET]}, {"header": "Cookie", "values": "[hidden]"}),
    ({"name": "k" * 300, "value": SECRET}, {"name": "k" * 300, "value": "[hidden]"}),
    (MappingProxyType({"name": "token", "value": SECRET}), {"name": "token", "value": "[hidden]"}),
    ({"name": "city", "value": "Oslo"}, {"name": "city", "value": "Oslo"}),
    ({"name": "max_tokens", "value": 5}, {"name": "max_tokens", "value": 5}),
    ({"name": 5, "value": "Oslo"}, {"name": 5, "value": "Oslo"}),
    # A pair as a tuple or a list, and a list where names and values take turns.
    (("Authorization", SECRET), ["Authorization", "[hidden]"]),
    ([("Accept", "json"), ("X-Api-Key", SECRET)], [["Accept", "json"], ["X-Api-Key", "[hidden]"]]),
    ([["cookie", [SECRET, SECRET]], ["a", "b"]], [["cookie", "[hidden]"], ["a", "b"]]),
    (["Host", "h", "Authorization", SECRET, "Accept", "b"], ["Host", "h", "Authorization", "[hidden]", "Accept", "b"]),
    # What was hidden is not the name of the next one, and a sentence is no name.
    (["token", "password", "b"], ["token", "[hidden]", "b"]),
    (["give me the key", "Oslo"], ["give me the key", "Oslo"]),
    # Names in other letters, as bytes, or with the colon of a header.
    ({"Header": "Authorization", "Value": SECRET}, {"Header": "Authorization", "Value": "[hidden]"}),
    ({"NAME": "Cookie", "VALUES": [SECRET]}, {"NAME": "Cookie", "VALUES": "[hidden]"}),
    ({b"password": SECRET}, {"[bytes]": "[hidden]"}),
    ({b"name": b"authorization", b"value": SECRET}, {"[bytes]": "[hidden]"}),
    ({"name": b"authorization", "value": SECRET}, {"name": "[bytes]", "value": "[hidden]"}),
    ([b"Authorization", SECRET], ["[bytes]", "[hidden]"]),
    (["Authorization:", SECRET], ["Authorization:", "[hidden]"]), (["Cookie : ", SECRET], ["Cookie : ", "[hidden]"]),
    (["--api-key=", SECRET], ["--api-key=", "[hidden]"]),
    (["x-installation-of-the-customer-access-token", SECRET], ["x-installation-of-the-customer-access-token", "[hidden]"]),
    (["key-" + "x" * 60, SECRET], ["key-" + "x" * 60, "[hidden]"]),
    ({"env": [{"name": "HOME", "value": "/"}, {"name": "API_KEY", "value": SECRET}]},
     {"env": [{"name": "HOME", "value": "/"}, {"name": "API_KEY", "value": "[hidden]"}]}),
])
def test_a_secret_beside_its_name_is_hidden(value: Any, seen: Any) -> None:
    assert json.loads(_record.content(value)) == seen


def test_a_secret_beside_its_name_in_a_mapping_of_the_program() -> None:
    class Headers(dict[str, str]):
        def get(self, name: Any, default: Any = None) -> Any:
            return None

        def __getitem__(self, name: Any) -> Any:
            raise KeyError(name)

    assert json.loads(_record.content(Headers(name="authorization", value=SECRET))) == {"name": "authorization", "value": "[hidden]"}
    # The name stands behind more than is read.
    many = {"value": SECRET, **{f"a{i}": 1 for i in range(_record.MOST_VALUES + 5)}, "name": "authorization"}
    assert SECRET not in _record.content(many)


def test_a_secret_in_an_object_that_is_a_pair() -> None:
    class Header(NamedTuple):
        value: str
        name: str

    @dataclasses.dataclass
    class Variable:
        name: str
        value: str

    assert json.loads(_record.content([Header(SECRET, "authorization"), Variable("db_password", SECRET), Variable("a", "b")])) == [
        {"value": "[hidden]", "name": "authorization"}, {"name": "db_password", "value": "[hidden]"}, {"name": "a", "value": "b"}]


def test_a_secret_in_the_arguments_of_a_pair_and_in_tags(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin: Odin = client(there.url)
    odin.traced(input=True)(lambda name, value: None)("authorization", SECRET)
    tags: Any = {"api_key": SECRET, "password": SECRET, "max_tokens": 5, "city": "Oslo"}
    form.inside(odin.trace("t", tags=tags, meta=tags, input={"headers": [("Authorization", SECRET)]}), lambda t: None)
    flushed(form, odin)
    assert SECRET not in there.seen[0].body.decode()
    span = there.named()["t"]
    assert span["tags"] == span["meta"] == {"api_key": "[hidden]", "password": "[hidden]", "max_tokens": "5", "city": "Oslo"}


def test_what_is_hidden_counts_as_work() -> None:
    text = _record.content(["token", SECRET] * 100_000)
    assert SECRET not in text and text.count("hidden") <= _record.MOST_VALUES // 2


def test_the_work_on_content_has_a_bound() -> None:
    """No more is read than what can be sent, however large the value is."""
    visited = 0

    class Counted(list[Any]):
        def __iter__(self) -> Iterator[Any]:
            nonlocal visited
            for item in super().__iter__():
                visited += 1
                yield item

    for value, most in [
        (Counted(["x" * 100_000] * 3000), 12), (Counted([{"k" * 200: "x" * 100_000}] * 3000), 12),
        (Counted([Counted(["x" * 100_000] * 30)] * 3000), 16), (Counted([1] * 1_000_000), 20_001),
    ]:
        visited = 0
        text = _record.content(value)
        assert visited <= most and len(text) <= _record.MOST_SIDE
        if most < 100:
            assert len(text) == _record.MOST_SIDE  # as much as before, so that the server sees that it was cut

    names = Counted(range(1_000_000))

    class Many(Mapping[str, str]):
        def __getitem__(self, name: str) -> str:
            return "v"

        def __iter__(self) -> Iterator[str]:
            return (f"n{number}" for number in names)

        def __len__(self) -> int:
            return len(names)

    visited = 0
    assert len(_record.pairs(Many())) == 16 and visited <= 17
    assert json.loads(_record.content({"n" * 2000 + "password": SECRET, "n": 10 ** 100_000})) == {"n" * 200: "[hidden]", "n": "[int]"}


def test_the_depth_of_content_has_a_bound() -> None:
    deep: Any = "the end"
    for _ in range(100_000):
        deep = [deep]
    text = _record.content(deep)
    assert "[more]" in text and text.count("[") < 60
    while type(deep) is list:  # or the interpreter takes it apart by recursion
        deep = deep[0]


def test_content_has_a_bound(form: Any, client: Any, saga: Any) -> None:
    """A side is cut above the largest record of the server, so that the server cuts it again and says so."""
    there = saga()
    odin = client(there.url)

    def work(t: Any) -> None:
        def big(text: str) -> Callable[[Any], None]:
            def inner(s: Any) -> None:
                s.input = s.output = text
            return inner

        form.inside(t.span("plain"), big("a" * 5_000_000))
        form.inside(t.span("two bytes"), big("\u00e9" * 3_000_000))
        form.inside(t.span("six for one"), big("\x01" * 3_000_000))
        for index in range(5):
            form.inside(t.span(f"more {index}"), big("b" * 900_000))
        form.inside(t.span("list"), big([list(range(100))] * 100_000))  # type: ignore[arg-type]

    form.inside(odin.trace("root"), work)
    flushed(form, odin)
    spans = there.named()
    assert len(spans) == 10 and odin.stats().spans_dropped == 0
    assert all(len(seen.body) <= 4 << 20 for seen in there.seen) and len(there.seen) > 3
    for name in ("plain", "two bytes", "six for one"):
        for side in ("input", "output"):
            raw = spans[name][side]
            assert len(raw.encode()) <= 1 << 20 and len(json.dumps(raw, ensure_ascii=False).encode()) > (1 << 20) - (16 << 10)
    assert len(spans["list"]["output"]) < 1 << 20


def test_waiting_content_has_a_bound(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    there = saga()
    monkeypatch.setattr(_send, "MOST_BYTES", 10_000)
    odin = client(there.url)

    def work(t: Any) -> None:
        for index in range(5):
            form.inside(t.span(f"s{index}", input="x" * 4000), nothing)

    form.inside(odin.trace("root"), work)
    assert odin.stats().contents_dropped == 3
    flushed(form, odin)
    assert [name for name, span in there.named().items() if "input" in span] == ["s0", "s1"] and len(there.named()) == 6
    form.inside(odin.trace("again", input="x" * 4000), nothing)
    flushed(form, odin)
    assert "input" in there.named()["again"]


# Sending


def test_Batch_Every2sOr50(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    assert (_send.EVERY, _send.BATCH, _send.MOST_WAITING) == (2.0, 50, 2000)
    there = saga()
    monkeypatch.setattr(_send, "EVERY", 1000.0)
    odin = client(there.url)
    for index in range(50):
        assert not there.seen, "sent before the batch was full"
        form.inside(odin.trace(f"t{index}"), nothing)
    there.until(lambda: len(there.taken["spans"]) == 50)
    assert len(there.seen) == 1

    monkeypatch.setattr(_send, "EVERY", 0.05)
    other = client(there.url)
    form.inside(other.trace("alone"), nothing)
    there.until(lambda: "alone" in there.named())


def test_Queue_Bounded_DropsAndCounts(form: Any, client: Any, saga: Any, monkeypatch: Any, caplog: Any) -> None:
    go = threading.Event()
    there = saga(spans=[Reply(202, '{"accepted": 50}', after=go)])
    monkeypatch.setattr(_send, "MOST_WAITING", 100)
    odin = client(there.url)
    for index in range(50):
        form.inside(odin.trace("first"), nothing)
    there.until(lambda: len(there.asked) == 1)
    try:
        for index in range(130):
            form.inside(odin.trace("later"), nothing)
        stats = odin.stats()
        assert (stats.spans_waiting, stats.spans_dropped, stats.reasons) == (100, 80, {"queue_full": 80})
        assert (stats.spans_accepted, len(there.asked)) == (0, 1)
    finally:
        go.set()
    flushed(form, odin)
    stats = odin.stats()
    assert (stats.spans_waiting, stats.spans_accepted, stats.spans_dropped) == (0, 100, 80)
    told = [record.getMessage() for record in caplog.records if record.name == "iraven_odin.trace"]
    assert len(told) == 1 and "80" in told[0] and "queue_full" in told[0]


def test_SagaStopped_ProgramNotSlower(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    """Shown without a stopwatch: Saga holds the first request for as long as the program runs, and every block
    still ends. The program does nothing for a trace that could wait: it opens no connection and never sleeps."""
    there = saga(spans=[HOLD])
    odin = client(there.url)
    mine = threading.get_ident()
    waited: list[str] = []
    monkeypatch.setattr("iraven_odin._net._look_up", lambda *a: ["127.0.0.1"] if threading.get_ident() != mine else waited.append("look up"))
    done = 0
    for index in range(50):
        form.inside(odin.trace("first"), nothing)
    there.until(lambda: len(there.asked) == 1)
    for index in range(3000):
        form.inside(odin.trace("loop", input="x"), nothing)
        done += 1
    stats = odin.stats()
    assert done == 3000 and waited == [] and len(there.asked) == 1 and stats.spans_accepted == 0
    assert stats.spans_waiting == 2000 and stats.spans_dropped == 1050


def test_no_saga_at_all(form: Any, client: Any, saga: Any, pauses: Any, caplog: Any) -> None:
    there = saga()
    there.close()
    odin = client(there.url)
    assert form.inside(odin.trace("t"), lambda _: "the result") == "the result"
    flushed(form, odin)
    stats = odin.stats()
    assert (stats.spans_dropped, stats.reasons) == (1, {"unreachable": 1})
    assert pauses == [0.5, 1.0]
    assert KEY not in caplog.text


def test_Flush_Waits(form: Any, client: Any, saga: Any) -> None:
    go = threading.Event()
    there = saga(spans=[Reply(202, '{"accepted": 1}', after=go)])
    odin = client(there.url)
    assert form.run(odin.flush, 30) is True  # nothing waits
    form.inside(odin.trace("t"), nothing)
    assert form.run(odin.flush, 0.01) is False

    def let_go() -> None:
        there.until(lambda: len(there.asked) == 1)
        go.set()

    threading.Thread(target=let_go).start()
    assert form.run(odin.flush, 30) is True
    assert odin.stats().spans_accepted == 1


def test_an_async_flush_does_not_stop_the_loop(saga: Any) -> None:
    go = threading.Event()
    there = saga(spans=[Reply(202, '{"accepted": 1}', after=go)])

    async def main() -> None:
        async with AsyncOdin(base_url=there.url, key=KEY) as odin:
            with odin.trace("t"):
                pass
            waiting = asyncio.create_task(odin.flush(30))
            await asyncio.sleep(0)
            assert not waiting.done()
            go.set()  # reached only when the loop turns while the flush waits
            assert await waiting

    asyncio.run(main())


@pytest.mark.parametrize("replies, between, accepted, reason", [
    ([no(429, "rate_limited", Retry_After="7")], [7.0], 1, None),
    ([no(503, "queue_unavailable", Retry_After="4")], [4.0], 1, None),
    ([no(503, "queue_unavailable")], [0.5], 1, None),
    ([Reply(502, "")], [0.5], 1, None),
    ([DROP, DROP], [0.5, 1.0], 1, None),
    ([DROP, DROP, DROP], [0.5, 1.0], 0, "unreachable"),
    ([no(503, "queue_unavailable")] * 3, [0.5, 1.0], 0, "unavailable"),
    ([no(429, "rate_limited", Retry_After="47")], [], 0, "rate_limited"),
    ([no(429, "rate_limited")], [], 0, "rate_limited"),
    ([no(403, "forbidden")], [], 0, "forbidden"),
    ([no(401, "unauthenticated")], [], 0, "forbidden"),
    ([no(400, "invalid_request")], [], 0, "refused"),
    ([Reply(307, "", {"location": "/elsewhere"})], [], 0, "refused"),
], ids=lambda value: None)
def test_which_batch_is_sent_again(form: Any, client: Any, saga: Any, pauses: Any, replies: Any, between: Any, accepted: int,
                                   reason: Any) -> None:
    there = saga(spans=[*replies, Reply(202, '{"accepted": 1}')])
    odin = client(there.url)
    form.inside(odin.trace("t"), nothing)
    flushed(form, odin)
    stats = odin.stats()
    assert pauses == between and stats.spans_accepted == accepted
    assert stats.reasons == ({reason: 1} if reason else {}) and stats.spans_dropped == 1 - accepted
    tried = [body["spans"] for _, _, body in there.asked]
    assert len(tried) == len(between) + 1 and all(one == tried[0] for one in tried)  # with the same ids and times


def test_nothing_is_sent_before_the_time_the_server_named(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    clock = [1000.0]
    monkeypatch.setattr(_send, "_now", lambda: clock[0])
    good = Reply(202, '{"accepted": 1}')
    there = saga(spans=[no(429, "rate_limited", Retry_After="47"), good, no(503, "queue_unavailable", Retry_After="86400"), good])
    odin = client(there.url)
    sender = odin._traces
    for asked, wait in ((1, 47.0), (3, 86400.0)):
        form.inside(odin.trace("refused"), nothing)
        flushed(form, odin)
        form.inside(odin.trace("held"), nothing)
        with sender._lock:
            assert sender._wait(clock[0]) == wait  # the thread sleeps as long, and does not ask again and again
        clock[0] += wait - 0.5
        assert form.run(odin.flush, 0.05) is False and len(there.asked) == asked  # a flush does not pass by it
        clock[0] += 0.5
        with sender._lock:
            sender._changed.notify_all()
        flushed(form, odin)
        assert len(there.asked) == asked + 1
    assert odin.stats().spans_accepted == 2


def test_a_retry_after_holds_for_every_status(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    clock = [1000.0]
    monkeypatch.setattr(_send, "_now", lambda: clock[0])
    there = saga()
    odin = client(there.url)
    sender = odin._traces
    wrong = []
    for status in range(200, 600):
        there.script["spans"] = [Reply(status, "", {"Retry-After": "30"}), Reply(202, '{"accepted": 1}')]
        form.inside(odin.trace("answered"), nothing)
        flushed(form, odin)
        asked = len(there.asked)
        with sender._lock:  # so that the sender does not take it
            form.inside(odin.trace("next"), nothing)
            sender._flush_to = sender._seq
            if sender._wait(clock[0]) != 30:
                wrong.append(status)
        clock[0] += 30
        with sender._lock:
            sender._changed.notify_all()
        flushed(form, odin)
        assert len(there.asked) == asked + 1
    assert wrong == []


def test_what_is_left_of_a_refused_batch_waits_too(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    clock = [1000.0]
    monkeypatch.setattr(_send, "_now", lambda: clock[0])
    error = {"code": "span_invalid", "message": "m", "details": {"index": 0, "field": "at", "rule": "future"}}
    there = saga(spans=[Reply(400, json.dumps({"error": error}), {"Retry-After": "30"}), Reply(202, '{"accepted": 1}')])
    odin = client(there.url)
    lost, lose = threading.Event(), _send.Sender._lose

    def noted(self: Any, *things: Any) -> None:
        lose(self, *things)
        lost.set()

    monkeypatch.setattr(_send.Sender, "_lose", noted)
    with odin._traces._lock:
        for name in ("refused", "good"):
            form.inside(odin.trace(name), nothing)
    assert form.run(odin.flush, 0.05) is False and lost.wait(30)
    assert form.run(odin.flush, 0.05) is False and len(there.asked) == 1
    clock[0] += 30
    with odin._traces._lock:
        odin._traces._changed.notify_all()
    flushed(form, odin)
    assert [span["name"] for span in there.taken["spans"]] == ["good"] and odin.stats().spans_dropped == 1


@pytest.mark.parametrize("error", [RuntimeError, SystemExit, KeyboardInterrupt])
def test_a_log_handler_that_raises_stops_nothing(form: Any, client: Any, saga: Any, monkeypatch: Any, error: Any) -> None:
    calls: list[str] = []

    class Handler(logging.Handler):
        def handle(self, record: logging.LogRecord) -> bool:
            calls.append(threading.current_thread().name)
            if error is KeyboardInterrupt and threading.current_thread() is threading.main_thread():
                return True  # there it is the user's own
            raise error("of the program")

    handler = Handler()
    monkeypatch.setattr(_send, "TELL_AGAIN", 0.0)
    there = saga(spans=[no(403, "forbidden"), Reply(202, '{"accepted": 1}')])
    odin = client(there.url)
    _send.log.addHandler(handler)
    try:
        form.inside(odin.trace("dropped"), nothing)
        assert form.run(odin.flush, 5)
        form.inside(odin.trace("later"), nothing)
        assert form.run(odin.flush, 5)
        odin._traces.lose("spans", "failed")
        form.run(odin.close if form.name == "blocking" else odin.aclose)
    finally:
        _send.log.removeHandler(handler)
    assert there.named().keys() == {"later"} and len(calls) == 2


@pytest.mark.parametrize("place", ["_send", "_deliver", "_batch", "_hold"])
def test_a_mistake_of_the_sender_does_not_end_it(form: Any, client: Any, saga: Any, monkeypatch: Any, place: str) -> None:
    """It costs the items it was made with, once each, and no others."""
    there = saga(spans=[Reply(202, '{"accepted": 1}')])
    odin = client(there.url)
    whole, broken = getattr(_send.Sender, place), [True]

    def once(self: Any, *things: Any) -> Any:
        if broken and self is odin._traces:
            broken.clear()
            raise SystemExit("a mistake") if place == "_send" else RuntimeError("a mistake")
        return whole(self, *things)

    monkeypatch.setattr(_send.Sender, place, once)
    with odin._traces._lock:  # both in one hand
        for number in (1, 2):
            one = odin.for_user(f"usr_{number}")
            form.inside(one.trace(f"t{number}"), lambda t: t.score("helpful", 1) if place == "_hold" else None)
    assert form.run(odin.flush, 5)
    form.inside(odin.trace("later"), nothing)
    assert form.run(odin.flush, 5)
    stats = odin.stats()
    assert not broken and "later" in there.named()
    assert stats.spans_dropped + len(there.taken["spans"]) == 3
    if place == "_deliver":
        assert there.named().keys() == {"t2", "later"}
    assert stats.reasons["failed"] == stats.spans_dropped + stats.scores_dropped > 0


def test_a_thread_that_ends_by_mistake_is_replaced(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    there = saga()
    odin = client(there.url)
    with monkeypatch.context() as patch:
        patch.setattr(_send.Sender, "_take", lambda self: 1 / 0)
        with odin._traces._lock:
            form.inside(odin.trace("first"), nothing)
            thread = odin._traces._thread
        thread.join(30)
    flushed(form, odin)
    assert there.named().keys() == {"first"}


def test_at_the_end_one_failure_is_enough(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    monkeypatch.setattr(_send, "EVERY", 1000.0)
    there = saga(spans=[no(500, "internal")])
    odin = client(there.url)
    for number in range(3):
        form.inside(odin.for_user(f"usr_{number}").trace("t"), nothing)
    form.run(odin.close if form.name == "blocking" else odin.aclose)
    assert len(there.asked) == 1 and odin.stats().reasons == {"unavailable": 1, "closed": 2}


def test_a_wait_between_two_tries_ends_with_the_client(client: Any) -> None:
    odin = Odin(base_url="http://127.0.0.1:1", key=KEY)
    found: list[bool] = []
    thread = threading.Thread(target=lambda: found.append(SLEEP(odin._traces, 3600.0)), daemon=True)
    thread.start()
    odin._traces.ending(5.0)
    thread.join(20)
    assert found == [False]
    odin.close()


def test_after_a_failure_the_next_batch_waits_longer_each_time(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    """Never a hot loop: a queue that is full is not poured out against a server that says no."""
    clock = [1000.0]
    monkeypatch.setattr(_send, "_now", lambda: clock[0])
    forbidden = no(403, "forbidden")
    there = saga(spans=[*[forbidden] * 7, Reply(202, '{"accepted": 1}'), forbidden])
    odin = client(there.url)
    sender = odin._traces
    waits = []
    for _ in range(9):
        form.inside(odin.trace("t"), nothing)
        flushed(form, odin)
        with sender._lock:  # so that the sender does not take it
            for _ in range(50):
                form.inside(odin.trace("next"), nothing)
            waits.append(sender._wait(clock[0]))
            lost = len(sender._queue)
            sender._queue.clear()
        assert lost == 50
    assert waits == [2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0, 0.0, 2.0]


def test_a_span_that_is_refused_does_not_take_the_others_with_it(form: Any, client: Any, saga: Any) -> None:
    def refuse(index: Any) -> Reply:
        details = {"index": index, "field": "at", "rule": "future"}
        return Reply(400, json.dumps({"error": {"code": "span_invalid", "message": "m", "details": details}}))

    there = saga(spans=[refuse(1), refuse(2), Reply(202, '{"accepted": 3}')])
    odin = client(there.url)
    for index in range(5):
        form.inside(odin.trace(f"t{index}"), nothing)
    flushed(form, odin)
    assert [span["name"] for span in there.taken["spans"]] == ["t0", "t2", "t4"]
    stats = odin.stats()
    assert (stats.spans_accepted, stats.spans_dropped, stats.reasons) == (3, 2, {"refused": 2})

    for wrong in (9, -1, "0", None, True):
        there = saga(spans=[refuse(wrong), Reply(202, '{"accepted": 1}')])
        odin = client(there.url)
        form.inside(odin.trace("t"), nothing)
        flushed(form, odin)
        assert len(there.asked) == 1 and odin.stats().spans_dropped == 1

    there = saga(spans=[refuse(0)])  # a server that refuses every one is not asked fifty times
    odin = client(there.url)
    for index in range(50):
        form.inside(odin.trace("t"), nothing)
    flushed(form, odin)
    assert len(there.asked) <= 6 and odin.stats().spans_dropped == 50


def test_an_answer_that_counts_fewer(form: Any, client: Any, saga: Any) -> None:
    there = saga(spans=[Reply(202, '{"accepted": 1}'), Reply(202, "[]")])
    odin = client(there.url)
    for index in range(3):
        form.inside(odin.trace("t"), nothing)
    flushed(form, odin)
    assert (odin.stats().spans_accepted, odin.stats().spans_dropped) == (1, 2)


# Scores


def test_a_score_says_whether_it_is_stored(form: Any, client: Any, saga: Any) -> None:
    there = saga(scores=[Reply(201, '{"ids": ["scr_1"]}'), Reply(202, '{"ids": ["scr_2"]}'), no(400, "invalid_request")])
    odin = client(there.url)
    first = form.run(odin.score, "trc_1", "helpful", 1)
    second = form.run(odin.for_user("usr_1").score, "trc_1", "helpful", True, span="spn_1", comment="good")
    assert (first.id, first.stored, second.id, second.stored) == ("scr_1", True, "scr_2", False)
    with pytest.raises(OdinError) as caught:
        form.run(odin.score, "trc_1", None, "good", config="cfg_1")
    assert caught.value.status == 400
    assert there.asked[1][1]["odin-user"] == "usr_1"
    assert [body["scores"] for _, _, body in there.asked] == [
        [{"trace": "trc_1", "name": "helpful", "value": 1}],
        [{"trace": "trc_1", "span": "spn_1", "name": "helpful", "value": True, "comment": "good"}],
        [{"trace": "trc_1", "config": "cfg_1", "value": "good"}],
    ]


def test_a_score_of_a_block_comes_after_its_trace(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    """The server drops a user's score on a trace that is not stored yet."""
    there = saga(scores=[Reply(202, '{"ids": ["scr_1"]}')])
    odin = client(there.url)
    begun: list[float] = []
    monkeypatch.setattr(_send, "SCORE_LATER", 0.05)
    held = _send.Sender._hold

    def hold(self: Any, items: Any) -> None:
        if items:
            begun.append(len(there.taken["spans"]))
        held(self, items)

    monkeypatch.setattr(_send.Sender, "_hold", hold)

    def work(t: Any) -> None:
        t.score("helpful", 1)
        form.inside(t.span("inner"), lambda s: s.score(None, "good", config="cfg_1"))

    form.inside(odin.for_user("usr_1").trace("root"), work)
    flushed(form, odin)
    assert [kind for kind, _, _ in there.asked] == ["spans", "scores"] and begun == [2]
    spans = there.named()
    assert there.taken["scores"] == [
        {"trace": spans["root"]["trace"], "name": "helpful", "value": 1},
        {"trace": spans["root"]["trace"], "span": spans["inner"]["span"], "config": "cfg_1", "value": "good"},
    ]
    stats = odin.stats()
    assert (stats.scores_accepted, stats.scores_stored, stats.scores_dropped) == (2, 0, 0)

    form.inside(odin.trace("wrong"), lambda t: (t.score("a", float("nan")), t.score("", 1), t.score("b", object())))
    flushed(form, odin)
    assert odin.stats().scores_dropped == 3 and len(there.taken["scores"]) == 2


# Files

PICTURE = b"\x89PNG\r\n\x1a\n" + b"p" * 1000


def test_a_file_goes_to_the_store_and_the_token_does_not(form: Any, client: Any, saga: Any, server: Any) -> None:
    store = server(Reply(200, ""))
    there = saga(store=store.url)
    odin = client(there.url).for_user("usr_1")

    def work(t: Any) -> None:
        data = bytearray(PICTURE)
        t.attach(data, "image/png")
        data[:] = b"changed after"

    form.inside(odin.trace("t"), work)
    flushed(form, odin)
    [put] = store.seen
    assert put.method == "PUT" and put.body == PICTURE and put.url.endswith("X-Amz-Signature=made-up-signature")
    checksum = hashlib.sha256(PICTURE)
    assert put.headers == {
        "host": store.url[7:], "content-length": str(len(PICTURE)), "content-type": "image/png",
        "x-amz-checksum-sha256": base64.b64encode(checksum.digest()).decode(),
    }
    assert there.asked[0][2] == {"sha256": checksum.hexdigest(), "type": "image/png", "bytes": len(PICTURE)}
    assert there.asked[0][1]["odin-user"] == "usr_1"
    assert there.taken["spans"][0]["media"] == [f"odin-media://{checksum.hexdigest()}/image/png"]


def test_a_file_that_is_there_is_not_sent_again(form: Any, client: Any, saga: Any, server: Any) -> None:
    reference = f"odin-media://{hashlib.sha256(PICTURE).hexdigest()}/image/png"
    store = server(Reply(200, ""))
    there = saga(store=store.url, media=[Reply(200, json.dumps({"reference": reference, "upload": None}))])
    odin = client(there.url)
    form.inside(odin.trace("t"), lambda t: t.attach(PICTURE, "image/png"))
    flushed(form, odin)
    assert store.seen == [] and there.taken["spans"][0]["media"] == [reference]


@pytest.mark.parametrize("change", [
    {"url": "ftp://127.0.0.1/x"}, {"url": "http://user:word@STORE/x"}, {"url": "/bucket/x"}, {"url": 5}, {"method": "POST"},
    {"headers": {"content-type": "image/png"}}, {"headers": {"content-type": "text/html", "x-amz-checksum-sha256": "same"}},
    {"headers": {"content-type": "image/png", "x-amz-checksum-sha256": "bm90IGl0"}},
    {"headers": {"content-type": "image/png", "x-amz-checksum-sha256": "same", "authorization": "x"}},
], ids=lambda change: str(change)[:50])
def test_an_upload_that_is_not_as_agreed_is_not_made(form: Any, client: Any, saga: Any, server: Any, monkeypatch: Any,
                                                     change: Any) -> None:
    store = server(Reply(200, ""))
    there = saga(store=store.url)
    good = there.upload

    def upload(value: Any) -> Any:
        answer = good(value)
        same = answer["upload"]["headers"]["x-amz-checksum-sha256"]
        answer["upload"].update(json.loads(json.dumps(change).replace('"same"', json.dumps(same)).replace("STORE", store.url[7:])))
        return answer

    there.upload = upload
    odin = client(there.url)
    form.inside(odin.trace("t"), lambda t: t.attach(PICTURE, "image/png"))
    flushed(form, odin)
    assert store.seen == [] and "media" not in there.taken["spans"][0]
    assert odin.stats().files_dropped == 1 and odin.stats().spans_accepted == 1


def test_an_upload_never_leaves_tls(form: Any, client: Any, saga: Any, server: Any, tls: Any) -> None:
    store = server(Reply(200, ""))
    there = saga(store=store.url, tls=tls[0])
    odin = client(there.url, verify=tls[1])
    form.inside(odin.trace("t"), lambda t: t.attach(PICTURE, "image/png"))
    flushed(form, odin)
    assert store.seen == [] and odin.stats().files_dropped == 1 and odin.stats().spans_accepted == 1


@pytest.mark.parametrize("replies, tries", [
    ([Reply(503, "")] * 3, 3), ([Reply(403, "")], 1), ([Reply(307, "", {"location": "/x"})], 1), ([DROP, Reply(200, "")], 2),
], ids=["503", "403", "a redirect", "again"])
def test_an_upload_that_fails(form: Any, client: Any, saga: Any, server: Any, replies: Any, tries: int) -> None:
    store = server(*replies)
    there = saga(store=store.url)
    odin = client(there.url)
    form.inside(odin.trace("t"), lambda t: t.attach(PICTURE, "image/png"))
    flushed(form, odin)
    good = replies[-1].status == 200
    assert len(store.seen) == tries and ("media" in there.taken["spans"][0]) is good
    assert odin.stats().files_dropped == (0 if good else 1)


@pytest.mark.parametrize("status", [200, 307, 400, 403, 409, 413, 429, 500, 502, 503])
@pytest.mark.parametrize("place", ["server", "store"])
def test_a_file_that_is_answered_with_a_time_holds_all_that_follows(form: Any, client: Any, saga: Any, server: Any,
                                                                    monkeypatch: Any, place: str, status: int) -> None:
    clock = [1000.0]
    monkeypatch.setattr(_send, "_now", lambda: clock[0])
    store = server(no(status, "any", Retry_After="47"))
    there = saga(store=store.url)
    good: Callable[[str, Any], Reply] = there.good

    def answer(kind: str, value: Any) -> Reply:
        if place == "store" or kind != "media":
            return good(kind, value)
        return Reply(200, good(kind, value).body, {"Retry-After": "47"}) if status == 200 else no(status, "any", Retry_After="47")

    there.good = answer
    odin = client(there.url)
    lost, lose = threading.Semaphore(0), _send.Sender.lose_files

    def lose_files(self: Any, number: int, reason: str) -> None:
        lose(self, number, reason)
        lost.release()

    monkeypatch.setattr(_send.Sender, "lose_files", lose_files)

    def work(t: Any) -> None:
        t.attach(PICTURE, "image/png")
        t.attach(PICTURE + b"another", "image/png")

    form.inside(odin.trace("t"), work)
    assert form.run(odin.flush, 0.05) is False
    dropped = 1 if (place, status) == ("store", 200) else 2  # the first one is there
    for _ in range(dropped):
        assert lost.acquire(timeout=30)
    assert [kind for kind, _, _ in there.asked] == ["media"] and len(store.seen) == (place == "store")
    clock[0] += 47
    with odin._traces._lock:
        odin._traces._changed.notify_all()
    flushed(form, odin)
    assert [kind for kind, _, _ in there.asked] == ["media", "spans"] and odin.stats().files_dropped == dropped


def test_one_request_names_at_most_100_files(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    there.upload = lambda value: {"reference": f"odin-media://{value['sha256']}/{value['type']}", "upload": None}
    odin = client(there.url)

    def work(t: Any) -> None:
        for number in range(7):
            def attach(s: Any, number: int = number) -> None:
                for index in range(16):
                    s.attach(b"%d of %d" % (index, number), "image/png")

            form.inside(t.span("s"), attach)

    form.inside(odin.trace("t"), work)
    flushed(form, odin)
    numbers = [sum(len(span.get("media", ())) for span in body["spans"]) for kind, _, body in there.asked if kind == "spans"]
    assert sum(numbers) == 7 * 16 and max(numbers) <= 100 and odin.stats().spans_accepted == 8


def test_files_that_are_not_taken(form: Any, client: Any, saga: Any, server: Any, monkeypatch: Any) -> None:
    store = server(Reply(200, ""))
    there = saga(store=store.url)
    monkeypatch.setattr(_send, "MOST_BYTES", 5000)
    odin = client(there.url)

    def work(t: Any) -> None:
        t.attach(PICTURE, "text/html")
        t.attach("text", "image/png")
        t.attach(b"", "image/png")
        t.attach(b"x" * 6000, "image/png")
        for index in range(20):
            t.attach(b"%d" % index, "image/png")

    form.inside(odin.trace("t"), work)
    flushed(form, odin)
    assert len(there.taken["spans"][0]["media"]) == 16 and odin.stats().files_dropped == 8


# Logs


def test_NoContentInLogs(form: Any, client: Any, saga: Any, server: Any, caplog: Any, capfd: Any) -> None:
    caplog.set_level(logging.DEBUG)
    store = server(Reply(403, SECRET))
    refusal = {"error": {"code": SECRET + " odd", "message": SECRET, "details": {"index": SECRET}}}
    there = saga(store=store.url, spans=[Reply(400, json.dumps(refusal))])
    odin = client(there.url)

    def work(t: Any) -> None:
        t.output = SECRET
        t.attach(PICTURE + SECRET.encode(), "image/png")
        t.score(SECRET, float("nan"), comment=SECRET)

    form.inside(odin.trace(SECRET, input=SECRET, session=SECRET, tags={"a": SECRET}), work)
    flushed(form, odin)
    out = capfd.readouterr()
    text = caplog.text + out.out + out.err + repr(odin.stats())
    assert "refused" in text  # it is told
    for word in (SECRET, KEY, "made-up-signature"):
        assert word not in text


# The decorator


def test_Traced_Decorator(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin: Odin = client(there.url)
    problem = LookupError("no")

    if form.name == "blocking":
        @odin.traced
        def outer(a: int, *, b: int = 2) -> int:
            """Words."""
            return int(inner(a) + b)

        @odin.traced("a better name", kind="tool", input=True, output=True)
        def inner(a: int) -> int:
            if a < 0:
                raise problem
            return a * 2
    else:
        @odin.traced
        async def outer(a: int, *, b: int = 2) -> int:  # type: ignore[misc]
            """Words."""
            await asyncio.sleep(0)
            return int(await inner(a) + b)  # type: ignore[misc]

        @odin.traced("a better name", kind="tool", input=True, output=True)
        async def inner(a: int) -> int:  # type: ignore[misc]
            await asyncio.sleep(0)
            if a < 0:
                raise problem
            return a * 2

    assert outer.__name__ == "outer" and outer.__doc__ == "Words." and str(inspect.signature(outer)).startswith("(a: int, *, b: int = 2)")
    assert inspect.iscoroutinefunction(outer) is (form.name == "async")
    assert form.run(outer, 4, b=1) == 9
    with pytest.raises(LookupError) as caught:
        form.run(outer, -1)
    assert caught.value is problem and problem.__context__ is None
    names = [frame.name for frame in traceback.extract_tb(problem.__traceback__)]
    assert names[-1] == "inner" and "outer" in names
    with pytest.raises(TypeError, match="outer"):
        form.run(outer)
    flushed(form, odin)
    good, called, bad, failed, wrong = there.taken["spans"]
    assert good["name"] == "a better name" and good["kind"] == "tool" and good["parent"] == called["span"]
    assert json.loads(good["input"]) == {"a": 4} and good["output"] == "8"
    assert called["name"].endswith("outer") and called["status"] == "ok" and "input" not in called
    assert (bad["status"], failed["status"], wrong["status"]) == ("error", "error", "error") and bad["meta"] == {"error": "LookupError"}
    assert "output" not in bad


def test_a_traceback_that_prints_variables_shows_no_arguments_of_ours(form: Any, client: Any, saga: Any) -> None:
    odin = client(saga().url)

    def fail(*things: Any) -> Any:
        del things
        raise ValueError("made up")

    async def fail_async(*things: Any) -> Any:
        del things
        raise ValueError("made up")

    def steps(*things: Any) -> Any:
        del things
        yield 1
        raise ValueError("made up")

    async def steps_async(*things: Any) -> Any:
        del things
        yield 1
        raise ValueError("made up")

    for function in (fail, steps) if form.name == "blocking" else (fail_async, steps_async):
        traced = odin.traced(input=True, output=True)(function)
        for args, kwargs in (([SECRET], {}), ([], {"wrong": SECRET})):
            try:
                if function in (steps, steps_async):
                    form.list(traced(*args, **kwargs))
                else:
                    form.run(traced, *args, **kwargs)
            except (ValueError, TypeError) as error:
                assert isinstance(error, TypeError) is bool(kwargs)
                shown = "".join(traceback.TracebackException.from_exception(error, capture_locals=True).format())
            ours = [part for part in shown.split('  File "')[1:] if "/iraven_odin/trace/" in part.split('"')[0]]
            assert ours and SECRET not in "".join(ours)


def steps(seen: list[Any]) -> Iterator[Any]:
    try:
        while True:
            try:
                got = yield len(seen)
                seen.append(got)
                if got == "stop":
                    return "returned"  # type: ignore[return-value]
            except KeyError as error:
                seen.append(error)
    finally:
        seen.append("cleaned up")


def test_a_traced_generator_is_the_same_generator(saga: Any) -> None:
    there = saga()
    with Odin(base_url=there.url, key=KEY) as odin:
        traced: Any = odin.traced(output=True)(steps)
        assert inspect.isgeneratorfunction(traced)
        for function in (steps, traced):
            seen: list[Any] = []
            one: Any = function(seen)
            assert next(one) == 0 and one.send("a") == 1
            error = KeyError("k")
            assert one.throw(error) == 2 and seen == ["a", error]
            with pytest.raises(StopIteration) as stop:
                one.send("stop")
            assert stop.value.value == "returned" and seen[-1] == "cleaned up"

            seen = []
            one = function(seen)
            next(one)
            one.close()
            assert seen == ["cleaned up"]

            seen = []
            one = function(seen)
            next(one)
            problem = OSError("x")
            with pytest.raises(OSError) as caught:
                one.throw(problem)
            assert caught.value is problem and problem.__context__ is None and seen == ["cleaned up"]

            seen = []
            one = function(seen)
            next(one)
            del one
            gc.collect()
            assert seen == ["cleaned up"]
            function(seen)  # never begun
        with odin.span("caller"):
            pass
    spans = there.taken["spans"]
    assert [span["status"] for span in spans] == ["ok", "ok", "error", "ok", "ok"]
    assert spans[0]["output"] == "[0,1,2]"


def test_a_traced_async_generator_is_the_same_generator(saga: Any) -> None:
    there = saga()

    async def pieces(seen: list[Any]) -> AsyncIterator[str]:
        try:
            for piece in ("a", "b", "c"):
                await asyncio.sleep(0)
                got = yield piece
                seen.append(got)
        finally:
            await asyncio.sleep(0)
            seen.append("cleaned up")

    async def main() -> None:
        async with AsyncOdin(base_url=there.url, key=KEY) as odin:
            traced = odin.traced(output=True)(pieces)
            assert inspect.isasyncgenfunction(traced)
            for function in (pieces, traced):
                seen: list[Any] = []
                assert [piece async for piece in function(seen)] == ["a", "b", "c"]
                assert seen == [None, None, None, "cleaned up"]
                seen = []
                one: Any = function(seen)
                assert await one.__anext__() == "a" and await one.asend("x") == "b"
                await one.aclose()
                assert seen == ["x", "cleaned up"]
                problem = OSError("x")
                one = function([])
                await one.__anext__()
                with pytest.raises(OSError) as caught:
                    await one.athrow(problem)
                assert caught.value is problem

    asyncio.run(main())
    spans = there.taken["spans"]
    assert [span["status"] for span in spans] == ["ok", "ok", "error"] and spans[0]["output"] == "abc"


def test_what_is_kept_of_a_generator_has_a_bound(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    odin: Odin = client(saga().url)
    monkeypatch.setattr(_record, "MOST_SIDE", 1000)
    kept, content = [], _record.content

    def counted(value: Any) -> str:
        kept.append(value)
        return content(value)

    monkeypatch.setattr(_record, "content", counted)

    @odin.traced(output=True)
    def numbers() -> Iterator[str]:
        for _ in range(500):
            yield "x" * 99

    @odin.traced(output=True)
    async def later() -> AsyncIterator[str]:
        for _ in range(500):
            yield "x" * 99

    async def collect() -> list[str]:
        return [item async for item in later()]

    items = list(numbers()) if form.name == "blocking" else step(collect())
    assert len(items) == 500 and len(kept) == 10 + 1  # and all of them in one


def test_a_traced_function_is_still_a_function_to_others(client: Any) -> None:
    odin: Odin = client("http://127.0.0.1:1")

    class Tool:
        @odin.traced
        def items(self) -> Iterator[int]:
            """Words."""
            yield 1

    assert inspect.isfunction(Tool.items) and inspect.ismethod(Tool().items) and inspect.isgeneratorfunction(Tool().items)
    assert Tool.items.__doc__ == "Words." and list(inspect.signature(Tool().items).parameters) == []
    assert copy.deepcopy(Tool.items) is Tool.items and pickle.loads(pickle.dumps(module_level)) is module_level


def test_a_generator_is_the_parent_only_while_it_runs(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin: Odin = client(there.url)

    if form.name == "blocking":
        @odin.traced
        def stream() -> Any:
            with odin.span("open over a yield"):
                yield 1
                with odin.span("inside"):
                    pass
            yield 2
    else:
        @odin.traced
        async def stream() -> Any:
            with odin.span("open over a yield"):
                yield 1
                with odin.span("inside"):
                    pass
            yield 2

    def between(name: str) -> None:
        with odin.span(name):
            pass

    async def all_async() -> None:
        with odin.span("caller"):
            async for number in stream():
                between(f"between {number}")

    if form.name == "blocking":
        with odin.span("caller"):
            for number in stream():
                between(f"between {number}")
    else:
        form.run(all_async)
    flushed(form, odin)
    spans = there.named()
    [name] = [name for name in spans if name.endswith("stream")]
    caller = spans["caller"]["span"]
    assert [spans[n]["parent"] for n in ("between 1", "between 2", name)] == [caller] * 3
    assert spans["open over a yield"]["parent"] == spans[name]["span"]
    assert spans["inside"]["parent"] == spans["open over a yield"]["span"]


def test_methods_and_other_callables(saga: Any) -> None:
    there = saga()
    with Odin(base_url=there.url, key=KEY) as odin:

        class Tool:
            @odin.traced
            def one(self) -> str:
                return type(self).__name__

            @odin.traced
            @staticmethod
            def two(value: int) -> int:
                return value

            @odin.traced
            @classmethod
            def three(cls) -> str:
                return cls.__name__

        assert (Tool().one(), Tool.two(2), Tool().two(3), Tool.three(), Tool().three()) == ("Tool", 2, 3, "Tool", "Tool")
        assert odin.traced(functools.partial(max, 3))(5) == 5
        with pytest.raises(TypeError, match="function"):
            odin.traced(Tool)
        with pytest.raises(TypeError, match="function"):
            odin.traced(input=True)(5)  # type: ignore[type-var]


def test_a_tracer_that_breaks_changes_nothing(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    """Whatever fails inside the library: the program sees its own result and its own exception."""
    odin: Odin = client(saga().url)
    problem = ValueError("the user's")

    def broken(*things: Any, **more: Any) -> Any:
        raise RuntimeError("the library's")

    def work(t: Any) -> str:
        t.input = "x"
        t.output = "x"
        t.score("a", 1)
        t.attach(PICTURE, "image/png")
        return "the result"

    def fail(_: Any) -> None:
        raise problem

    @odin.traced(input=True, output=True)
    def function(a: int) -> int:
        return a

    @odin.traced(output=True)
    def numbers() -> Iterator[int]:
        yield from (1, 2)

    for place, name in [(_send.Sender, "put"), (_span, "_tick"), (_record, "content"), (_record, "pairs"), (_record, "label"),
                        (_span, "_new_id"), (_span.Span, "_begin"), (_span.Span, "_finish")]:
        with monkeypatch.context() as patch:
            patch.setattr(place, name, broken)
            assert form.inside(odin.trace("t", input="a", tags={"a": "b"}), work) == "the result", name
            assert function(3) == 3 and list(numbers()) == [1, 2], name
            with pytest.raises(ValueError) as caught:
                form.inside(odin.trace("t"), fail)
            assert caught.value is problem and problem.__context__ is None, name
    assert odin.stats().reasons["failed"] > 0
    # Nothing of the broken blocks is left behind.
    assert _context.present() is None


def test_no_thread_can_be_started(form: Any, client: Any, saga: Any, monkeypatch: Any) -> None:
    there = saga()
    odin = client(there.url)

    def refuse(self: Any) -> None:
        raise RuntimeError("can't start new thread")

    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, "start", refuse)
        form.inside(odin.trace("first"), nothing)
        assert odin.stats().spans_waiting == 1
    form.inside(odin.trace("second"), nothing)
    flushed(form, odin)
    assert there.named().keys() == {"first", "second"}


# The end of the program


def program(text: str, url: str, **more: str) -> "subprocess.CompletedProcess[str]":
    environment = {**os.environ, "ODIN_BASE_URL": url, "ODIN_KEY": KEY, **more}
    return subprocess.run([sys.executable, "-c", text], env=environment, capture_output=True, text=True, timeout=60)


@pytest.mark.parametrize("client_of", ["Odin", "AsyncOdin"])
@pytest.mark.parametrize("end", ["", "raise SystemExit(3)", "raise ValueError('the program')"])
def test_spans_are_sent_at_the_end_of_the_program(saga: Any, client_of: str, end: str) -> None:
    there = saga()
    done = program(f"from iraven_odin import {client_of}\nodin = {client_of}()\nwith odin.trace('last'):\n    {end or 'pass'}\n", there.url)
    assert there.named().keys() == {"last"}, done.stderr
    assert done.returncode == (3 if "Exit" in end else 1 if end else 0)
    assert ("ValueError: the program" in done.stderr) is ("Value" in end) and "iraven_odin/trace" not in done.stderr


@pytest.mark.parametrize("answer", ["silent", "gone"])
def test_a_program_ends_although_saga_does_not_answer(saga: Any, answer: str) -> None:
    """The time limit is made short in the program, so that the test needs no stopwatch: without a limit, it hangs."""
    there = saga(spans=[HOLD])
    if answer == "gone":
        there.close()
    done = program("from iraven_odin import Odin\nfrom iraven_odin.trace import _send\n_send.AT_EXIT = 0.2\nodin = Odin()\n"
                   "for _ in range(200):\n    with odin.trace('t'):\n        pass\n", there.url)
    assert done.returncode == 0 and "Traceback" not in done.stderr
    assert "200" in done.stderr or "traces" in done.stderr


def test_closing_a_client_sends_what_waits(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin = client(there.url)
    form.inside(odin.trace("t"), nothing)
    thread = odin._traces._thread
    form.run(odin.close if form.name == "blocking" else odin.aclose)
    assert there.named().keys() == {"t"}
    thread.join(30)
    form.inside(odin.trace("too late"), nothing)
    assert odin.stats().reasons == {"closed": 1} and odin._traces._thread is None


def test_a_client_that_is_left_leaves_no_thread(saga: Any, monkeypatch: Any) -> None:
    monkeypatch.setattr(_send, "EVERY", 0.01)
    there = saga()
    odin = Odin(base_url=there.url, key=KEY)
    with odin.trace("t"):
        pass
    thread = odin._traces._thread
    assert thread is not None and thread.daemon
    del odin
    thread.join(30)
    assert not thread.is_alive() and there.named().keys() == {"t"}


# For the type checker: the function keeps its signature.


def typed(odin: Odin) -> None:
    @odin.traced
    def plain(a: int, *, b: str = "") -> list[str]:
        return [b] * a

    @odin.traced("name", kind="tool", input=True)
    async def later(a: int) -> bytes:
        return bytes(a)

    @odin.traced(output=True)
    def pieces() -> Iterator[int]:
        yield 1

    if TYPE_CHECKING:
        assert_type(plain(1, b="x"), list[str])
        plain("1")  # type: ignore[arg-type]
        assert_type(pieces(), Iterator[int])

        async def check() -> None:
            assert_type(await later(1), bytes)
            await later("1")  # type: ignore[arg-type]
