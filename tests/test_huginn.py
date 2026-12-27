"""The options for the libraries of OpenAI and Anthropic, and the trace headers of a model call."""

import contextvars
import inspect
import json
import logging
import sys
import traceback
import types
from pathlib import Path
from typing import Any

import httpx
import pytest

from fake import KEY, Blocking, Reply, Saga
from iraven_odin import _context
from iraven_odin.raw import huginn, saga as saga_raw

ROOT = Path(__file__).resolve().parent.parent
CHAT: Any = {"model": "chat", "messages": [{"role": "user", "content": "Hello"}]}
TRACE = ("odin-trace-id", "odin-parent-id", "odin-session-id", "odin-trace")


@pytest.fixture(autouse=True)
def vendors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stand-ins: the real libraries are not among the packages of these tests."""
    for name in ("openai", "anthropic"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))


def test_a_vendor_that_is_not_installed(form: Any, client: Any, monkeypatch: Any) -> None:
    odin = client("http://localhost")
    for name in ("openai", "anthropic"):
        monkeypatch.setitem(sys.modules, name, None)  # as if it were not there
        with pytest.raises(ImportError, match=f"pip install {name}") as caught:
            getattr(odin.huginn, name)()
        assert caught.value.__context__ is None


def traces(headers: dict[str, str]) -> dict[str, str]:
    return {name: headers[name] for name in TRACE if name in headers}


def headers_of(there: Saga, kind: str) -> list[dict[str, str]]:
    return [headers for one, headers, _ in there.asked if one == kind]


def vendor(form: Blocking, options: Any, **more: Any) -> httpx.Response:
    """What the library of OpenAI does with the options for one call."""
    client = options["http_client"]
    headers = {"Authorization": "Bearer " + options["api_key"], "x-api-key": "of the vendor", **more.pop("headers", {})}
    answer = form.run(client.post, options["base_url"] + more.pop("path", "/chat/completions"), headers=headers, json=CHAT, **more)
    assert isinstance(answer, httpx.Response)
    return answer


def test_ModelCall_CarriesTraceHeaders(form: Any, client: Any, saga: Any) -> None:
    there = saga(completions=[Reply(body='{"id": "cal_1"}')])
    odin = client(there.url)
    options = odin.huginn.openai()  # made once, outside every trace

    def call() -> None:
        form.run(form.raw(huginn, "createChatCompletion"), odin.http, body=CHAT)
        assert vendor(form, options).json() == {"id": "cal_1"}

    call()
    if form.name == "blocking":
        with odin.trace("answer", session="ses_1") as t:
            call()
            with odin.span("step") as s:
                call()
    else:
        async def work() -> None:
            nonlocal t, s
            async with odin.trace("answer", session="ses_1") as t:
                for _ in range(2):
                    await huginn.createChatCompletion_async(odin.http, body=CHAT)
                async with odin.span("step") as s:
                    for _ in range(2):
                        await options["http_client"].post(options["base_url"] + "/chat/completions", json=CHAT)

        t = s = None
        form.run(work)
    call()
    seen = [traces(headers) for headers in headers_of(there, "completions")]
    under = {"odin-trace-id": t.trace_id, "odin-session-id": "ses_1"}
    assert seen[2:6] == [{**under, "odin-parent-id": t.span_id}] * 2 + [{**under, "odin-parent-id": s.span_id}] * 2
    assert seen[:2] == seen[6:] == [{}, {}]


def test_the_trace_headers_go_nowhere_else(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin = client(there.url)

    async def later() -> None:
        with odin.trace("t"):
            await saga_raw.listTraces_async(odin.http)
            await huginn.listUsableModels_async(odin.http)
            await odin.score("trc_1", "a", 1)
            await odin.http.request("POST", "/heimdall/huginn/v1/messages", answer="json")

    if form.name == "blocking":
        with odin.trace("t"):
            saga_raw.listTraces(odin.http)
            huginn.listUsableModels(odin.http)
            odin.score("trc_1", "a", 1)
            odin.http.request("POST", "/heimdall/huginn/v1/messages", answer="json")
    else:
        form.run(later)
    form.run(odin.flush)
    assert len(there.asked) == 5 and not any(traces(headers) for _, headers, _ in there.asked)


def test_the_model_calls_are_those_of_the_description() -> None:
    document = json.loads((ROOT / "api" / "huginn.yaml").read_text(encoding="utf-8"))
    for path, item in document["paths"].items():
        for method, operation in item.items():
            if method != "parameters":
                declared = any(one.get("name") == "Odin-Trace-Id" for one in operation.get("parameters", []))
                example = path.replace("{driver}", "openai").replace("{path}", "v1/files").replace("{", "").replace("}", "")
                assert bool(_context.MODEL_CALL.fullmatch(example)) is declared, path


def test_a_model_call_of_another_user_or_place_is_not_joined(form: Any, client: Any, saga: Any) -> None:
    here, there = saga(), saga()
    odin = client(here.url)
    call = form.raw(huginn, "createChatCompletion")

    async def later() -> None:
        with odin.for_user("usr_1").trace("t"):
            for one in (odin, odin.for_user("usr_1"), odin.for_user("usr_2"), client(there.url)):
                await call(one.http, body=CHAT)

    if form.name == "blocking":
        with odin.for_user("usr_1").trace("t"):
            for one in (odin, odin.for_user("usr_1"), odin.for_user("usr_2"), client(there.url)):
                call(one.http, body=CHAT)
    else:
        form.run(later)
    form.run(odin.flush)
    assert [bool(traces(headers)) for headers in headers_of(here, "completions")] == [True, True, False]
    assert not traces(headers_of(there, "completions")[0])


@pytest.mark.parametrize("given, sent", [
    ({}, {"odin-trace": "facts"}),
    ({"odin_trace": "off"}, {"odin-trace": "off"}),
    ({"odin_trace_id": "mine"}, {"odin-trace": "facts", "odin-trace-id": "mine"}),
])
def test_a_trace_of_facts_lowers_its_model_calls_too(form: Any, client: Any, saga: Any, given: Any, sent: Any) -> None:
    there = saga()
    odin = client(there.url)

    async def later() -> None:
        with odin.trace("t", capture="facts"), odin.span("inner"):
            await huginn.createChatCompletion_async(odin.http, body=CHAT, **given)

    if form.name == "blocking":
        with odin.trace("t", capture="facts"), odin.span("inner"):
            huginn.createChatCompletion(odin.http, body=CHAT, **given)
    else:
        form.run(later)
    [headers] = headers_of(there, "completions")
    found = traces(headers)
    assert found["odin-trace"] == sent["odin-trace"]
    assert ("odin-parent-id" in found) is ("odin-trace-id" not in sent)
    assert found["odin-trace-id"] == sent.get("odin-trace-id", found["odin-trace-id"])


def test_facts_hold_for_the_model_calls_that_are_not_joined(form: Any, client: Any, saga: Any) -> None:
    """Of another user, at another place, in another trace, and in what was begun inside and goes on after the block."""
    here, there = saga(), saga()
    odin = client(here.url)
    call = form.raw(huginn, "createChatCompletion")

    class Request:
        path = "/v1/messages"
        headers: dict[str, str] = {}

        def copy(self, *, headers: dict[str, str]) -> dict[str, str]:
            return headers

    def calls() -> list[Any]:
        got = []
        for one in (odin, odin.for_user("usr_1"), client(there.url)):
            form.run(call, one.http, body=CHAT)
            vendor(form, one.huginn.openai())
            [middleware] = one.huginn.anthropic()["middleware"]

            async def answer(request: Any) -> Any:
                return request

            got.append(middleware(Request(), lambda request: request) if form.name == "blocking"
                       else form.run(middleware, Request(), answer))
        return got

    with odin.trace("t", capture="facts"):
        got = calls()
        with odin.for_user("usr_2").trace("another", capture="content"):
            got += calls()
        after = contextvars.copy_context()
    got += after.run(calls)
    sent = headers_of(here, "completions") + headers_of(there, "completions")
    assert len(sent) == 18 and all(headers["odin-trace"] == "facts" for headers in sent)
    assert len(got) == 9 and all(headers["odin-trace"] == "facts" for headers in got)
    calls()
    sent = headers_of(here, "completions")[12:] + headers_of(there, "completions")[6:]
    assert len(sent) == 6 and not any(traces(headers) for headers in sent)


def test_the_client_for_a_vendor_reads_nothing_from_the_environment(client: Any) -> None:
    assert client("http://127.0.0.1:1").huginn.openai()["http_client"].trust_env is False


def test_the_options_for_openai(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin = client(there.url).for_user("usr_1")
    options = odin.huginn.openai()
    assert options.keys() == {"base_url", "api_key", "http_client"} and options["base_url"] == there.url + "/huginn/v1"
    assert KEY not in str(dict(options)) + repr(options) + repr(vars(options["http_client"]))
    vendor(form, options, headers={"cookie": "a=b"})
    [headers] = headers_of(there, "completions")
    assert headers["authorization"] == f"Bearer {KEY}" and headers["odin-user"] == "usr_1"
    assert not {"x-api-key", "cookie"} & headers.keys()
    # The connections are those of the client: a vendor's client that is closed leaves them alone.
    form.run(options["http_client"].close if form.name == "blocking" else options["http_client"].aclose)
    form.run(form.raw(huginn, "createChatCompletion"), odin.http, body=CHAT)
    with pytest.raises(ValueError, match="key"):
        form.client(base_url=there.url).huginn.openai()


def test_the_key_goes_to_the_installation_alone(form: Any, client: Any, saga: Any) -> None:
    here, there = saga(completions=[Reply(307, "", {"location": "/huginn/v1/other"})]), saga()
    options = client(here.url).huginn.openai()
    for path in (there.url + "/huginn/v1/chat/completions", here.url + "/elsewhere", here.url + "x/huginn/v1/messages",
                 here.url.replace("http://", "http://a:b@") + "/huginn/v1/messages"):
        with pytest.raises((httpx.UnsupportedProtocol, httpx.InvalidURL)) as caught:
            form.run(options["http_client"].post, path, json=CHAT)
        assert KEY not in str(caught.value)
    assert not here.asked and not there.asked
    assert vendor(form, options).status_code == 307 and len(here.asked) == 1


def test_no_error_of_a_vendor_call_holds_the_key(form: Any, client: Any, saga: Any, server: Any, caplog: Any) -> None:
    caplog.set_level(logging.DEBUG)
    broken = server(Reply(pieces=[b"one"], end="cut"))
    gone = saga()
    gone.close()
    for url in (broken.url, gone.url):
        options = client(url).huginn.openai()
        with pytest.raises(httpx.RequestError) as caught:
            vendor(form, options)
        shown = "".join(traceback.TracebackException.from_exception(caught.value, capture_locals=True).format())
        ours = [part for part in shown.split('  File "')[1:] if "/iraven_odin/" in part.split('"')[0]]
        assert ours and KEY not in "".join(ours) and KEY not in repr(caught.value.request.headers)
        assert KEY not in shown.replace(f"KEY = {KEY!r}", "")
        # The print of a request hides the key; here it is not in the request either.
        below: Any = caught.value
        while below is not None:
            for frame, _ in traceback.walk_tb(below.__traceback__):
                for value in frame.f_locals.values():
                    assert not isinstance(value, httpx.Request) or KEY.encode() not in b"".join(sum(value.headers.raw, ()))
            below = below.__cause__ or below.__context__
    assert KEY not in caplog.text


def test_a_vendor_call_streams(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(pieces=[b"data: 1\n\n", b"data: 2\n\n"]))
    options = client(there.url).huginn.openai()

    async def later() -> list[bytes]:
        async with options["http_client"].stream("POST", options["base_url"] + "/chat/completions", json=CHAT) as answer:
            return [piece async for piece in answer.aiter_raw()]

    if form.name == "blocking":
        with options["http_client"].stream("POST", options["base_url"] + "/chat/completions", json=CHAT) as answer:
            got = list(answer.iter_raw())
    else:
        got = form.run(later)
    assert b"".join(got) == b"data: 1\n\ndata: 2\n\n"


def test_the_options_for_anthropic(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin = client(there.url).for_user("usr_1")
    options = odin.huginn.anthropic()
    assert options.keys() == {"base_url", "api_key", "default_headers", "middleware"}
    assert options["base_url"] == there.url + "/huginn" and options["default_headers"] == {"odin-user": "usr_1"}
    assert options["api_key"] == KEY and KEY not in repr(options)
    [middleware] = options["middleware"]
    assert inspect.iscoroutinefunction(middleware) is (form.name == "async")

    class Request:
        """The part of anthropic.APIRequest that the middleware uses."""

        def __init__(self, path: str, headers: dict[str, str]) -> None:
            self.path, self.headers = path, headers

        def copy(self, *, headers: dict[str, str]) -> "Request":
            return Request(self.path, headers)

    seen: list[dict[str, str]] = []

    def answer(request: Request) -> str:
        seen.append(dict(request.headers))
        return "the answer"

    async def answer_async(request: Request) -> str:
        return answer(request)

    async def later() -> None:
        with odin.trace("t") as t:
            for path in ("/v1/messages", "/v1/models"):
                assert await middleware(Request(path, {"a": "b"}), answer_async) == "the answer"
            ids.append((t.trace_id, t.span_id))
        await middleware(Request("/v1/messages", {}), answer_async)
        with odin.trace("t", capture="facts"):
            await middleware(Request("/v1/messages", {"Odin-Trace": "content"}), answer_async)

    ids: list[tuple[str, str]] = []
    if form.name == "blocking":
        with odin.trace("t") as t:
            for path in ("/v1/messages", "/v1/models"):
                assert middleware(Request(path, {"a": "b"}), answer) == "the answer"
            ids.append((t.trace_id, t.span_id))
        middleware(Request("/v1/messages", {}), answer)
        with odin.trace("t", capture="facts"):
            middleware(Request("/v1/messages", {"Odin-Trace": "content"}), answer)
    else:
        form.run(later)
    [(trace, span)] = ids
    lowered = seen.pop()  # what the program wrote in other letters is not sent beside it
    assert lowered["odin-trace"] == "facts" and "Odin-Trace" not in lowered
    assert seen == [{"a": "b", "odin-trace-id": trace, "odin-parent-id": span}, {"a": "b"}, {}]


def test_the_headers_of_one_call(form: Any, client: Any) -> None:
    odin = client("http://localhost")
    assert odin.huginn.headers() == {}
    assert odin.huginn.headers(tags={"feature": "summarize"}, no_cache=True, trace="facts") == {
        "odin-tag-feature": "summarize", "odin-cache": "no-store", "odin-trace": "facts"}
    for tags in ({"Feature": "x"}, {"a": "x" * 65}, {"a": "x\ny"}, {f"t{index}": "x" for index in range(9)}, {"a": 1}):
        with pytest.raises(ValueError, match="tag"):
            odin.huginn.headers(tags=tags)
