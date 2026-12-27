import asyncio
import copy
import json
import logging
import os
import pickle
import re
import socket
import subprocess
import sys
import threading
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpcore
import httpx
import pytest

from fake import DROP, HOLD, KEY, Blocking, Reply, no, pages
from iraven_odin import AsyncOdin, Odin, OdinError, paginate, paginate_async
from iraven_odin._net import SUPPORTED, Heads
from iraven_odin.raw import heimdall, huginn, muninn, odin as odin_raw, saga

ROOT = Path(__file__).resolve().parent.parent
GET: Any = {"method": "GET", "path": "/odin/v1/things", "answer": "json"}
POST: Any = {**GET, "method": "POST", "json": {"a": 1}}
DECLARED: Any = {**POST, "idempotent": True}
PUT: Any = {**POST, "method": "PUT"}


def call(form: Blocking, odin: Any, options: Any, **more: Any) -> Any:
    options = {**options, **more}
    return form.run(odin.http.request, options.pop("method"), options.pop("path"), **options)


def fails(form: Blocking, odin: Any, options: Any, **more: Any) -> OdinError:
    with pytest.raises(OdinError) as caught:
        call(form, odin, options, **more)
    return caught.value


def shown(error: BaseException) -> str:
    """What a program could print of an error: with its causes, and with the variables of every frame."""
    parts = [repr(error), str(error), repr(vars(error))]
    seen: BaseException | None = error
    while seen is not None:
        parts.append("".join(traceback.TracebackException.from_exception(seen, capture_locals=True).format()))
        parts.append(repr(vars(seen)))
        seen = seen.__cause__ or seen.__context__
    return "\n".join(parts)


# Retries


@pytest.mark.parametrize("sent", [DECLARED, PUT, {**PUT, "method": "DELETE"}], ids=["declared", "PUT", "DELETE"])
def test_Retry_NetworkAnd5xx_ThreeTimes_SameIdempotencyKey(form: Any, client: Any, server: Any, waits: Any, sent: Any) -> None:
    there = server(DROP, Reply(502), Reply(503), no(504, "upstream_timeout"))
    odin = client(there.url)
    error = fails(form, odin, sent)
    assert (error.status, error.code) == (504, "upstream_timeout")
    assert waits == [0.5, 1, 2]
    keys = [s.headers["idempotency-key"] for s in there.seen]
    assert len(keys) == 4 and len(set(keys)) == 1 and re.fullmatch("[0-9a-f]{32}", keys[0])
    assert {s.body for s in there.seen} == {b'{"a":1}'}
    fails(form, odin, sent)
    assert there.seen[4].headers["idempotency-key"] != keys[0]


@pytest.mark.parametrize("method", ["POST", "PATCH"])
@pytest.mark.parametrize("reply, status", [(DROP, 0), (Reply(502), 502), (no(503, "a", retry_after="1"), 503), (Reply(504), 504)])
def test_a_write_that_the_server_may_do_twice_is_sent_once(
    form: Any, client: Any, server: Any, waits: Any, method: str, reply: Reply, status: int
) -> None:
    there = server(reply, Reply())
    assert fails(form, client(there.url), POST, method=method).status == status
    assert len(there.seen) == 1 and waits == []
    assert there.seen[0].headers["idempotency-key"]


def test_the_generated_layer_says_what_may_be_sent_again(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(503), Reply(503), Reply(body='{"id": "x"}'))
    odin = client(there.url)
    with pytest.raises(OdinError):
        form.run(form.raw(huginn, "createChatCompletion"), odin.http, body={"model": "m"})
    assert len(there.seen) == 1
    form.run(form.raw(saga, "createView"), odin.http, body={"name": "n", "page": "calls", "filter": {}})
    assert len(there.seen) == 3
    assert there.seen[1].headers["idempotency-key"] == there.seen[2].headers["idempotency-key"]


@pytest.mark.parametrize("sent", [GET, POST], ids=["GET", "POST"])
def test_when_no_connection_was_made_everything_is_sent_again(form: Any, client: Any, waits: Any, sent: Any) -> None:
    with socket.create_server(("127.0.0.1", 0)) as closed:
        port = closed.getsockname()[1]
    error = fails(form, client(f"http://127.0.0.1:{port}"), sent)
    assert (error.status, error.code, error.details) == (0, "", {"reason": "not_connected"})
    assert waits == [0.5, 1, 2]


def test_a_name_that_is_not_found_is_no_connection(form: Any, client: Any, waits: Any, monkeypatch: Any) -> None:
    def nobody(*_: Any, **__: Any) -> Any:
        raise socket.gaierror(8, "nodename nor servname provided")

    odin = client("http://odin.example.com")
    monkeypatch.setattr(socket, "getaddrinfo", nobody)
    assert fails(form, odin, POST).details == {"reason": "not_connected"}
    assert waits == [0.5, 1, 2]


def test_tls_that_was_not_finished_is_no_connection(form: Any, client: Any, server: Any, waits: Any) -> None:
    there = server()
    error = fails(form, client(there.url.replace("http:", "https:")), POST)
    assert error.details == {"reason": "not_connected"} and waits == [0.5, 1, 2]
    assert there.seen == [], "nothing of the request was sent"


def test_the_waits_get_up_to_a_quarter_of_chance(form: Any, client: Any, server: Any, waits: Any, monkeypatch: Any) -> None:
    monkeypatch.setattr("iraven_odin._http._random", lambda: 0.999999)
    fails(form, client(server(Reply(503)).url), GET)
    assert [round(w, 3) for w in waits] == [0.625, 1.25, 2.5]


def test_a_read_is_retried_without_an_idempotency_key(form: Any, client: Any, server: Any) -> None:
    there = server(DROP, Reply(pieces=[b'{"ok":'], end="cut"), Reply(body='{"ok":true}'))
    assert call(form, client(there.url), GET) == {"ok": True}
    assert ["idempotency-key" in s.headers for s in there.seen] == [False] * 3


def test_the_caller_may_give_the_idempotency_key(form: Any, client: Any, server: Any) -> None:
    there = server()
    odin = client(there.url)
    call(form, odin, POST, headers={"Idempotency-Key": "mine"})
    call(form, odin, POST, headers={"Idempotency-Key": ""})
    assert there.seen[0].headers["idempotency-key"] == "mine" and len(there.seen[1].headers["idempotency-key"]) == 32


@pytest.mark.parametrize("status", [400, 401, 403, 404, 408, 409, 500, 501])
def test_NoRetry_On4xx(form: Any, client: Any, server: Any, waits: Any, status: int) -> None:
    there = server(no(status, "invalid_request", retry_after="1"))
    for sent in (GET, DECLARED):
        assert fails(form, client(there.url), sent).status == status
    assert len(there.seen) == 2 and waits == []


@pytest.mark.parametrize("after, seconds", [
    ("0", 0), ("10", 10), ("Thu, 01 Jan 2026 00:00:07 GMT", 7), ("Wed, 31 Dec 2025 23:59:00 GMT", 0),
])
@pytest.mark.parametrize("sent", [GET, POST], ids=["GET", "POST"])
def test_429_WaitsShortRetryAfter(
    form: Any, client: Any, server: Any, waits: Any, monkeypatch: Any, after: str, seconds: float, sent: Any
) -> None:
    monkeypatch.setattr("iraven_odin._http._clock", datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp)
    there = server(no(429, "rate_limited", retry_after=after), Reply())
    call(form, client(there.url), sent)
    assert waits == [seconds] and len(there.seen) == 2
    assert there.seen[0].headers.get("idempotency-key") == there.seen[1].headers.get("idempotency-key")


@pytest.mark.parametrize("after", [
    "11", "9" * 5000, "-9999999999", "Mon, 01 Jan 99999999999 00:00:00 GMT", "Fri, 31 Dec 9999 23:59:59 -2359",
    "Mon, 01 Jan 2026 00:00:00 +99999999999999", "Jan", ",,,a", "a" * 5000,
    "Thu, 01 Jan 2030 00:00:00 GMT", "Thu, 01 Jan 2026 00:00:11 GMT", "soon", "-1", "1.5", "", "\u00b2", "Thu, 99 Jan 2026 00:00:00 GMT", None,
])
def test_429_GivesLongRetryAfter(form: Any, client: Any, server: Any, waits: Any, monkeypatch: Any, after: str | None) -> None:
    monkeypatch.setattr("iraven_odin._http._clock", datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp)
    there = server(no(429, "rate_limited", **({} if after is None else {"retry_after": after})))
    error = fails(form, client(there.url), GET)
    assert (error.status, error.code) == (429, "rate_limited")
    assert waits == [] and len(there.seen) == 1


EVENT = Reply(headers={"content-type": "text/event-stream"}, pieces=[b"data: a\n\n"])


@pytest.mark.parametrize("status", [502, 503, 504])
@pytest.mark.parametrize("after, seconds", [
    ("7", 7), ("10", 10), ("Thu, 01 Jan 2026 00:00:07 GMT", 7), ("0" * 24 + "7", 7), ("0" * 24 + "10", 10),
    # Longer than a day: no server means that.
    ("86401", 0.5), ("9" * 5000, 0.5), ("Fri, 02 Jan 2026 00:00:01 GMT", 0.5),
    # Shorter than the library's own wait, which then holds.
    ("0", 0.5), ("Wed, 31 Dec 2025 23:59:00 GMT", 0.5),
    # One that cannot be read counts as none.
    ("soon", 0.5), ("-1", 0.5), ("1.5", 0.5), ("7, 7", 0.5), ("", 0.5), ("Thu, 99 Jan 2026 00:00:00 GMT", 0.5),
])
def test_a_busy_server_is_not_asked_before_the_time_it_named(
    form: Any, client: Any, server: Any, waits: Any, monkeypatch: Any, status: int, after: str, seconds: float
) -> None:
    monkeypatch.setattr("iraven_odin._http._clock", datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp)
    for sent, good in ((GET, Reply()), (DECLARED, Reply()), ({**GET, "answer": "stream"}, Reply()), ({**GET, "answer": "events"}, EVENT)):
        there = server(no(status, "store_unavailable", retry_after=after), good)
        waits.clear()
        answer = call(form, client(there.url), sent)
        assert waits == [seconds] and len(there.seen) == 2, sent
        if sent["answer"] != "json":
            assert len(form.list(answer)) == 1


@pytest.mark.parametrize("status", [429, 502, 503, 504])
@pytest.mark.parametrize("after, seconds", [
    ("11", 11), ("3600", 3600), ("Thu, 01 Jan 2026 00:00:11 GMT", 11), ("0" * 24 + "60", 60), ("86400", 86400),
])
def test_a_longer_time_goes_to_the_caller(
    form: Any, client: Any, server: Any, waits: Any, monkeypatch: Any, status: int, after: str, seconds: float
) -> None:
    monkeypatch.setattr("iraven_odin._http._clock", datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp)
    for answer in ("json", "stream", "events"):
        there = server(no(status, "store_unavailable", retry_after=after), Reply())
        error = fails(form, client(there.url), GET, answer=answer)
        assert (error.status, error.code, waits, len(there.seen)) == (status, "store_unavailable", [], 1)
        assert error.details == {"field": "a", "retry_after": seconds}


def test_the_time_a_server_named_is_in_every_error(form: Any, client: Any, server: Any) -> None:
    # Also in one that is not in our form.
    assert fails(form, client(server(Reply(503, "x", {"retry-after": "60"})).url), GET).details == {"retry_after": 60}
    assert fails(form, client(server(no(401, "invalid_token", retry_after="5")).url), GET).details["retry_after"] == 5
    assert fails(form, client(server(no(503, "a", retry_after="soon")).url), GET).details == {"field": "a"}


def busy(named: Any, header: str | None = None, status: int = 503) -> Reply:
    return Reply(status, json.dumps({"error": {"code": "a", "details": {"retry_after": named}}}),
                 {} if header is None else {"retry-after": header})


@pytest.mark.parametrize("named, header, seconds", [
    (60, None, 60), (60, "20", 60), (20, "60", 60), (12.5, None, 12.5), (86400, None, 86400), ("own", "60", 60), (None, "60", 60),
    (1e12, "60", 60), (-1, "60", 60), (True, "60", 60), ([1], "60", 60), (60, "soon", 60),
])
def test_the_time_in_the_answer_counts_as_the_one_in_the_header(
    form: Any, client: Any, server: Any, waits: Any, named: Any, header: str | None, seconds: float
) -> None:
    there = server(busy(named, header))
    assert fails(form, client(there.url), GET).details == {"retry_after": seconds}
    assert waits == [] and len(there.seen) == 1, "nothing is sent before that time"


@pytest.mark.parametrize("named", ["own", None, 1e12, -1, True, [1], float("nan"), float("inf"), 10**400])
def test_a_time_that_is_none_is_left_out(form: Any, client: Any, server: Any, waits: Any, named: Any) -> None:
    assert fails(form, client(server(busy(named)).url), GET).details == {}
    assert waits == [0.5, 1, 2]
    waits.clear()
    fails(form, client(server(busy(named, status=429)).url), GET)
    assert waits == []


def test_a_short_time_in_the_answer_is_waited(form: Any, client: Any, server: Any, waits: Any) -> None:
    call(form, client(server(busy(3), busy(4, status=429), Reply()).url), GET)
    assert waits == [3, 4]


def test_the_time_named_counts_against_the_limit_of_the_call(form: Any, client: Any, server: Any, waits: Any, monkeypatch: Any) -> None:
    now = [100.0]
    monkeypatch.setattr("iraven_odin._http._now", lambda: now[0])
    for status in (429, 503):
        there = server(no(status, "a", retry_after="5"), Reply())
        # A wait that would pass the limit is not begun.
        assert fails(form, client(there.url, timeout=5), GET).details["retry_after"] == 5
        assert waits == [] and len(there.seen) == 1


def test_a_write_that_may_not_be_repeated_does_not_wait(form: Any, client: Any, server: Any, waits: Any) -> None:
    there = server(no(503, "a", retry_after="1"), Reply())
    assert fails(form, client(there.url), POST).details["retry_after"] == 1
    assert waits == [] and len(there.seen) == 1


def test_429_counts_among_the_tries(form: Any, client: Any, server: Any) -> None:
    there = server(no(429, "rate_limited", retry_after="1"))
    fails(form, client(there.url), GET)
    assert len(there.seen) == 4


# The total time limit


def test_the_limit_holds_over_all_tries(form: Any, client: Any, server: Any, waits: Any, monkeypatch: Any) -> None:
    now = [100.0]
    monkeypatch.setattr("iraven_odin._http._now", lambda: now[0])

    def sleep(seconds: float) -> None:
        waits.append(seconds)
        now[0] += seconds

    async def later(seconds: float) -> None:
        sleep(seconds)

    monkeypatch.setattr("iraven_odin._http._sleep", sleep)
    monkeypatch.setattr("iraven_odin._http._sleep_async", later)
    there = server(no(503, "store_unavailable"))
    # 0.5 and 1 fit into 3 seconds; the wait of 2 does not, and the last answer is given at once.
    assert fails(form, client(there.url, timeout=3), GET).code == "store_unavailable"
    assert waits == [0.5, 1] and len(there.seen) == 3


def test_an_answer_that_does_not_come(form: Any, client: Any, server: Any) -> None:
    there = server(HOLD)
    error = fails(form, client(there.url, timeout=0.2), GET)
    assert error.status == 0 and error.details == {"reason": "timeout"} and "0.2 seconds" in str(error)
    assert len(there.seen) == 1
    assert form.left(there), "the connection stays open"


def test_an_answer_that_never_ends(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(pieces=[b"x" * 1000], end="endless"))
    assert fails(form, client(there.url, timeout=0.3), GET, answer="bytes").details == {"reason": "timeout"}
    assert form.left(there), "the connection stays open"


UPLOAD: Any = {**{k: v for k, v in PUT.items() if k != "json"}, "content": b"x" * 40_000_000}


@pytest.mark.parametrize("over_tls", [False, True], ids=["plain", "TLS"])
@pytest.mark.parametrize("sent, reply", [
    (GET, Reply(slow=True)), (UPLOAD, Reply(slow_reader=True)), (GET, Reply(pieces=[b" "] * 3, end="hold")),
], ids=["headers", "upload", "body"])
def test_the_limit_holds_in_every_part_of_a_call(
    form: Any, client: Any, server: Any, tls: Any, over_tls: bool, sent: Any, reply: Reply
) -> None:
    there = server(reply, tls=tls[0] if over_tls else None)
    error = fails(form, client(there.url, timeout=0.5, verify=tls[1] if over_tls else None), sent)
    assert error.details == {"reason": "timeout"} and "0.5 seconds" in str(error)
    assert not there.finished.is_set(), "the call went on after its limit"


def test_a_call_over_tls(form: Any, client: Any, server: Any, tls: Any) -> None:
    there = server(Reply(body='{"ok":true}'), tls=tls[0])
    odin = client(there.url, verify=tls[1])
    big = b"x" * 3_000_000
    assert [call(form, odin, {**UPLOAD, "content": big}) for _ in range(2)] == [{"ok": True}] * 2
    assert [len(s.body) for s in there.seen] == [len(big)] * 2 and len(there.open) == 1
    assert fails(form, client(there.url), GET).details == {"reason": "not_connected"}, "an unknown certificate"


def test_the_limit_holds_while_a_name_is_looked_up(form: Any, client: Any, monkeypatch: Any) -> None:
    done, over = threading.Event(), threading.Event()

    def slow(*_: Any, **__: Any) -> Any:
        if not done.wait(20):
            over.set()
        raise socket.gaierror(8, "nodename nor servname provided")

    odin = client("http://odin.example.com", timeout=0.3)
    monkeypatch.setattr(socket, "getaddrinfo", slow)
    error = fails(form, odin, GET)
    in_time = not over.is_set()
    done.set()
    assert in_time and error.details["reason"] in ("not_connected", "timeout")


@pytest.mark.parametrize("timeout", [None, 60])
def test_interim_answers_are_few(form: Any, client: Any, server: Any, timeout: Any) -> None:
    assert call(form, client(server(Reply(interim=20)).url, timeout=timeout), GET) == {}
    there = server(Reply(interim=21))
    assert fails(form, client(there.url, timeout=timeout), POST).details == {"reason": "incomplete"}
    # Counted for each call, also over one connection.
    there = server(Reply(interim=15))
    odin = client(there.url, timeout=timeout)
    assert [call(form, odin, GET) for _ in range(3)] == [{}] * 3 and len(there.open) == 1


def test_interim_answers_with_short_line_ends_count_too() -> None:
    heads = Heads()
    with pytest.raises(httpcore.RemoteProtocolError):
        for byte in b"HTTP/1.1 103 x\n\n" * 21:
            heads.got(bytes([byte]))
    heads.asked(b"GET ")
    heads.got(b"HTTP/1.1 200 x\r\n\r\n" + b"\r\nHTTP/1.1 103 x\r\n\r\n" * 30)  # this is the body


EXTRA = b"HTTP/1.1 200 x\r\ncontent-length: 16\r\n\r\n{\"of\":\"another\"}"


@pytest.mark.parametrize("first", [
    Reply(body='{"n":1}', extra=EXTRA), Reply(body="", extra=EXTRA), Reply(204, extra=EXTRA),
    Reply(pieces=[b'{"n"', b":1}"], extra=EXTRA), Reply(pieces=[b'{"n":1}'], extra=b"x"),
    Reply(body='{"n":1}', extra=b"\r\n"), Reply(interim=2, body='{"n":1}', extra=EXTRA),
], ids=["length", "empty", "204", "chunks", "one byte", "a line end", "interim"])
def test_a_second_answer_is_never_read_as_the_next_one(form: Any, client: Any, server: Any, first: Reply) -> None:
    there = server(first, Reply(body='{"n":2}'))
    odin = client(there.url)
    assert call(form, odin, GET) in ({"n": 1}, None)
    assert [call(form, odin, GET) for _ in range(3)] == [{"n": 2}] * 3
    assert len(there.open) == 2, "the connection with the rest was closed, and the next one is kept"


def test_a_second_answer_after_a_head_request(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(body='{"n":1}', extra=EXTRA), Reply(body='{"n":2}'))
    odin = client(there.url)
    assert call(form, odin, GET, method="HEAD") is None
    assert call(form, odin, GET) == {"n": 2} and len(there.open) == 2


@pytest.mark.parametrize("reply", [
    Reply(), Reply(204), Reply(body=""), Reply(pieces=[b"{", b"}"]), Reply(pieces=[b" " * 70_000, b"{}"]), Reply(interim=3),
    Reply(404), Reply(headers={"Content-Type": "application/json", "x": "transfer-encoding: chunked"}),
])
def test_a_connection_without_a_rest_is_kept(form: Any, client: Any, server: Any, reply: Reply) -> None:
    there = server(reply)
    odin = client(there.url)
    for method in ("GET", "HEAD", "PUT", "GET"):
        try:
            call(form, odin, GET, method=method)
        except OdinError as error:
            assert error.status == 404
    assert len(there.seen) == 4 and len(there.open) == 1


def test_the_end_of_an_answer_however_its_bytes_are_cut() -> None:
    head = b"HTTP/1.1 200 x\r\nTransfer-Encoding: Chunked\r\n\r\n"
    whole = head + b"5;a=b\r\n0\r\n\r\n\r\n1A\r\n" + b"y" * 26 + b"\r\n0\r\nTrailer: 1\r\n\r\n"
    for size in (1, 2, 3, 5, 7, 1000):
        for rest in (b"", EXTRA):
            heads = Heads()
            heads.asked(b"GET / HTTP/1.1\r\n")
            heads.sent(b"GET / HTTP/1.1\r\n")
            data = whole + rest
            passed = b"".join(heads.got(data[i:i + size]) for i in range(0, len(data), size))
            assert passed == whole and heads.clean == (not rest)
    for head in (b"content-length: 1\r\ncontent-length: 2", b"transfer-encoding: gzip, chunked", b"x: y",
                 b"transfer-encoding: chunked\r\n\r\nzz"):
        heads = Heads()
        heads.asked(b"GET / HTTP/1.1\r\n")
        heads.sent(b"GET / HTTP/1.1\r\n")
        heads.got(b"HTTP/1.1 200 x\r\n" + head + b"\r\n\r\n")
        assert not heads.clean, "what is not understood is not used again"


@pytest.mark.parametrize("name", ["Odin", "AsyncOdin"])
@pytest.mark.parametrize("found", ["missing", "another type", "another place for the backend"])
@pytest.mark.parametrize("flags", [[], ["-O"]], ids=["plain", "optimised"])
def test_another_httpx_is_refused(name: str, found: str, flags: list[str]) -> None:
    code = f"""
import httpcore, httpx
def other(self, *a, **k):
    if {found!r} == "another type":
        self._pool = object()
    elif {found!r} != "missing":
        self._pool = (httpcore.ConnectionPool if {name!r} == "Odin" else httpcore.AsyncConnectionPool)()
        del self._pool._network_backend
httpx.HTTPTransport.__init__ = httpx.AsyncHTTPTransport.__init__ = other
import iraven_odin as odin
try:
    odin.{name}(base_url="http://h", key="k")
except RuntimeError as error:
    print(error)
"""
    result = subprocess.run([sys.executable, *flags, "-c", code], capture_output=True, text=True, timeout=60)
    assert "_pool" in result.stdout and "httpx>=" in result.stdout, result.stdout + result.stderr


def test_the_bounds_of_httpx_and_httpcore() -> None:
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    declared = re.findall(r'"(http(?:x|core)>=([0-9.]+),<[0-9.]+)"', text)
    assert SUPPORTED == " and ".join(line for line, _ in declared) and len(declared) == 2
    # The tests ran against the lowest version, and the bound lets in no other.
    assert [low for _, low in declared] == [httpx.__version__, httpcore.__version__]


def test_the_next_address_of_a_name_is_tried(form: Any, client: Any, server: Any, monkeypatch: Any) -> None:
    there = server()
    port = int(there.url.rsplit(":", 1)[1])
    real = socket.getaddrinfo

    def two(host: Any, *more: Any, **options: Any) -> Any:
        if host not in ("odin.example.com", b"odin.example.com"):
            return real(host, *more, **options)
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (a, port)) for a in ("127.0.0.2", "127.0.0.1")]

    monkeypatch.setattr(socket, "getaddrinfo", two)
    # Nothing answers at the first address, which some systems refuse and others leave without an answer.
    assert call(form, client(f"http://odin.example.com:{port}", timeout=30), GET) == {}


def test_an_answer_has_a_largest_size(form: Any, client: Any, server: Any) -> None:
    exact = Reply(body=b"x" * 1000)
    assert len(call(form, client(server(exact).url, max_answer_bytes=1000), GET, answer="bytes")) == 1000
    for reply in (Reply(body=b"x" * 1001), Reply(pieces=[b"x" * 500], end="endless")):
        there = server(reply)
        error = fails(form, client(there.url, max_answer_bytes=1000).for_user("u"), GET, answer="bytes")
        assert error.status == 0 and error.details == {"reason": "answer_too_large", "max_answer_bytes": 1000}
        assert "max_answer_bytes" in str(error) and "1000" in str(error) and len(there.seen) == 1
    error = fails(form, client(server(Reply(400, b"x" * 2000)).url, max_answer_bytes=1000), GET)
    assert error.status == 400, "the status of a refusal is not lost"
    # A stream has no largest size.
    stream = call(form, client(server(Reply(body=b"x" * 5000)).url, max_answer_bytes=1000), GET, answer="stream")
    assert len(b"".join(form.list(stream))) == 5000
    for bad in (0, -1, 1.5, True, "1", None):
        for name in ("max_answer_bytes", "max_event_bytes"):
            with pytest.raises(ValueError, match=name):
                client("https://h", **{name: bad})


def test_the_limit_of_one_call(form: Any, client: Any, server: Any) -> None:
    odin = client(server(HOLD).url, timeout=None)
    assert fails(form, odin.with_timeout(0.1), GET).details == {"reason": "timeout"}
    for bad in (0, -1, float("nan"), float("inf"), True, "1"):
        with pytest.raises(ValueError, match="timeout"):
            odin.with_timeout(bad)


# Errors


def test_Error_Shape(form: Any, client: Any, server: Any) -> None:
    error = fails(form, client(server(no(400, "invalid_request")).url), GET)
    assert vars(error) == {"code": "invalid_request", "status": 400, "message": "plain words",
                           "request_id": "rqs_1", "details": {"field": "a"}}
    assert str(error) == "plain words"
    again = pickle.loads(pickle.dumps(error))
    assert vars(again) == vars(error) and str(again) == "plain words"


@pytest.mark.parametrize("body", ["<html>bad gateway</html>", "", '"text"', "null", '{"error":"text"}', "[" * 100_000, b"\xff"])
def test_an_answer_that_is_not_an_odin_error(form: Any, client: Any, server: Any, body: Any) -> None:
    error = fails(form, client(server(Reply(418, body, {"odin-request-id": "rqs_2"})).url), GET)
    assert (error.code, error.status, error.request_id, error.details) == ("", 418, "rqs_2", {})
    assert str(error) == "HTTP 418 without an Odin error"


def test_a_good_status_without_json_quotes_nothing(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(body="<html>private</html>"))
    error = fails(form, client(there.url), GET)
    assert str(error) == "HTTP 200 with an answer that is not JSON" and error.status == 200
    assert "private" not in repr(error) + str(error) and error.__context__ is None and error.__cause__ is None
    assert len(there.seen) == 1


@pytest.mark.parametrize("body", [b"", b" ", b"12", b'{"a":'])
def test_a_json_answer_without_an_end_is_incomplete(form: Any, client: Any, server: Any, body: bytes) -> None:
    there = server(Reply(body=body, framed=False), Reply(body='{"ok":true}'))
    if body != b'{"a":':
        assert fails(form, client(there.url), POST).details == {"reason": "incomplete"}
    there = server(Reply(body=body, framed=False), Reply(body='{"ok":true}'))
    assert call(form, client(there.url), GET) == {"ok": True}, "a read is sent again"
    assert call(form, client(server(Reply(body='{"ok":true}', framed=False)).url), GET) == {"ok": True}


def test_what_an_answer_gives(form: Any, client: Any, server: Any) -> None:
    odin = client(server(Reply(204), Reply(body=""), Reply(body=b"\x00\xff"), Reply(body=b"ignored")).url)
    assert call(form, odin, GET) is None
    assert call(form, odin, GET) is None
    assert call(form, odin, GET, answer="bytes") == b"\x00\xff"
    assert call(form, odin, GET, answer="none") is None


# The credential


def test_no_credential_in_an_error_a_print_or_a_traceback(form: Any, client: Any, server: Any) -> None:
    echo = {"code": KEY, "message": f"bad Bearer {KEY}", "details": {"sent": [KEY], KEY: 1}}
    there = server(Reply(400, json.dumps({"error": echo}), {"odin-request-id": KEY}), Reply(400, KEY, {"odin-request-id": KEY}))
    odin = client(there.url)
    error = fails(form, odin, GET)
    assert str(error) == "bad Bearer [credential]" and error.details == {"sent": ["[credential]"], "[credential]": 1}
    errors = [error, fails(form, odin, GET)]
    errors.append(fails(form, client(server(DROP).url), GET))
    errors.append(fails(form, client(server(HOLD).url, timeout=0.1), GET))
    errors.append(fails(form, client(server(Reply(body="x")).url), GET))
    errors.append(fails(form, client(server(Reply(302, headers={"location": f"/{KEY}"})).url), GET))
    errors.append(fails(form, client("http://127.0.0.1:1"), GET))
    for one in errors:
        assert KEY not in shown(one).replace(f"/{KEY}", ""), one
        assert one.__context__ is None and one.__cause__ is None, "an error of httpx holds the request"
    for one in (odin, odin.for_user("usr_1"), odin.http):
        assert KEY not in repr(one) + str(one) + repr(vars(one))
        for copied in (pickle.dumps, copy.deepcopy):
            with pytest.raises(TypeError):
                copied(one)


SECRET = "sk-secret-0123456789"


@pytest.mark.parametrize("reply, timeout", [
    (no(401, "invalid_token"), 60), (DROP, 60), (HOLD, 0.2), (Reply(body="x"), 60), (Reply(302), 60),
    (Reply(body=b"x" * 2000), 60),
], ids=["refusal", "drop", "timeout", "not JSON", "redirect", "too large"])
def test_no_secret_in_the_variables_of_a_traceback(
    form: Any, client: Any, server: Any, reply: Reply, timeout: float
) -> None:
    odin = client(server(reply).url, timeout=timeout, max_answer_bytes=1000)
    calls: Any = [
        (huginn, "createChatCompletion", {"body": {"model": "m", "messages": [SECRET]}, "x_api_key": SECRET}),
        (heimdall, "postToken", {"body": {"grant_type": "refresh_token", "refresh_token": SECRET}}),
        (saga, "getMedia", {"sha256": "a", "t": SECRET}),
        (muninn, "putSpaceFile", {"space": "me", "file": "f", "odin_base": 0, "body": SECRET.encode()}),
        (muninn, "createSpaceCommit", {"space": "me", "body": {"changes": []}, "parts": [("p", SECRET.encode())]}),
    ]
    for module, name, arguments in calls:
        if reply.body == "x" and name == "getMedia":
            continue  # any bytes are a good answer there
        with pytest.raises(OdinError) as caught:
            form.run(form.raw(module, name), odin.http, **arguments)
        library = shown_frames(caught.value)
        assert "http.request" in library or "_http.py" in library
        assert SECRET not in library and KEY not in library, name
    for options in ({**GET, "headers": {"X-Api-Key": SECRET, "Authorization": SECRET}},
                    {**GET, "query": {"t": SECRET}}, {**POST, "json": {"a": SECRET}}):
        error = fails(form, odin, options)
        assert SECRET not in shown_frames(error) and KEY not in shown_frames(error)


def shown_frames(error: BaseException) -> str:
    """The frames of the library, with their variables. The caller's own frames have what the caller has."""
    summary = traceback.TracebackException.from_exception(error, capture_locals=True).stack
    return "\n".join(f"{f.filename} {f.name} {f.line} {f.locals}" for f in summary
                     if "/tests/" not in f.filename and "asyncio" not in f.filename)


@pytest.mark.parametrize("options", [
    {**GET, "headers": {"X-Api-Key": SECRET + "\n"}}, {**GET, "headers": {"X-Api-Key": SECRET, "b": "\n"}},
    {**POST, "json": {"a": SECRET, "b": object()}}, {**POST, "json": {"a": SECRET + "\ud800"}},
    {**POST, "json": {"a": SECRET, "b": float("nan")}}, {**POST, "json": SECRET, "path": "x"},
])
def test_no_secret_when_a_call_cannot_be_made(form: Any, client: Any, server: Any, options: Any) -> None:
    there = server()
    with pytest.raises((ValueError, TypeError)) as caught:
        call(form, client(there.url), options)
    assert SECRET not in shown(caught.value).split("_http.py", 1)[-1] and SECRET not in repr(caught.value)
    assert there.seen == [] and caught.value.__context__ is None


def test_no_secret_in_a_cancelled_call(server: Any) -> None:
    there = server(HOLD)

    async def main() -> None:
        async with AsyncOdin(base_url=there.url, key=KEY) as odin:
            task = asyncio.create_task(odin.http.request("GET", "/x", answer="json", headers={"x-api-key": SECRET}))
            while not there.seen:
                await asyncio.sleep(0)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError as error:
                text = "".join(traceback.TracebackException.from_exception(error, capture_locals=True).format())
                text = text.replace(f'"x-api-key": {SECRET}', "")
                assert KEY not in text and SECRET not in text
                return
        pytest.fail("not cancelled")

    asyncio.run(main())


def test_an_interrupted_blocking_call_shows_no_key(server: Any, monkeypatch: Any) -> None:
    """KeyboardInterrupt in the middle of sending: the frames of the libraries below hold the headers."""
    import h11

    def stop(self: Any, event: Any) -> Any:
        raise KeyboardInterrupt

    monkeypatch.setattr(h11.Connection, "send", stop)
    odin = Odin(base_url=server().url, key=KEY)
    with pytest.raises(KeyboardInterrupt) as caught:
        odin.http.request("GET", "/x", answer="json")
    assert KEY not in shown_frames(caught.value)


def test_the_providers_key_of_a_call_is_not_repeated(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(400, json.dumps({"error": {"message": "bad sk-secret-1"}})))
    assert str(fails(form, client(there.url), GET, headers={"X-Api-Key": "sk-secret-1"})) == "bad [credential]"


@pytest.mark.parametrize("key", [KEY + "\n", KEY + " x", KEY + "\u00e9", "", 5])
def test_a_key_that_a_header_cannot_hold(form: Any, key: Any) -> None:
    with pytest.raises((ValueError, TypeError)) as caught:
        form.client(base_url="https://h", key=key)
    assert "the key is empty or holds" in str(caught.value) and KEY not in str(caught.value)
    # The first frame is this test, which has the key itself.
    assert caught.tb.tb_next is not None
    frames = "".join(traceback.StackSummary.extract(traceback.walk_tb(caught.tb.tb_next.tb_next), capture_locals=True).format())
    assert KEY not in frames


@pytest.mark.parametrize("headers", [{"a": "se\ncret"}, {"a": "secret\u00e9"}, {"a\n": "secret"}, {"": "secret"}, {"a": " secret"}])
def test_a_header_that_cannot_be_sent(form: Any, client: Any, server: Any, headers: Any) -> None:
    there = server()
    with pytest.raises(ValueError) as caught:
        call(form, client(there.url), GET, headers=headers)
    assert "cret" not in str(caught.value) and there.seen == []


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_a_redirect_is_not_followed(form: Any, client: Any, server: Any, status: int) -> None:
    other = server()
    for location in (f"{other.url}/steal", "/elsewhere"):
        there = server(Reply(status, headers={"location": location}), Reply())
        error = fails(form, client(there.url), GET)
        assert (error.status, error.code) == (status, "") and len(there.seen) == 1
    assert other.seen == []


@pytest.mark.parametrize("path", ["@{host}/x", "x", ".evil.example/x", "", "\\{host}"])
def test_a_path_cannot_leave_the_origin(form: Any, client: Any, server: Any, path: str) -> None:
    other, there = server(), server()
    with pytest.raises(ValueError, match="not a path of the installation"):
        call(form, client(there.url), GET, path=path.replace("{host}", other.url[7:]))
    call(form, client(there.url), GET, path=f"//{other.url[7:]}/x")
    assert other.seen == [] and len(there.seen) == 1


def test_no_cookie_is_kept(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(headers={"set-cookie": "a=b"}))
    odin = client(there.url)
    call(form, odin, GET)
    call(form, odin, GET)
    assert "cookie" not in there.seen[1].headers


def test_nothing_in_the_logs(form: Any, client: Any, server: Any, caplog: Any) -> None:
    caplog.set_level(logging.DEBUG)
    logging.getLogger("httpcore").setLevel(logging.DEBUG)
    there = server(Reply(headers={"odin-request-id": KEY, "content-disposition": "private.txt"}), DROP)
    odin = client(there.url)
    call(form, odin, PUT, path="/muninn/v1/private", query={"q": "private"})
    fails(form, odin, POST)
    stream = call(form, client(server(Reply(headers={"x": "private"}, pieces=[b"private"])).url), GET, answer="stream")
    form.list(stream)
    ours = [r for r in caplog.records if not r.name.startswith("asyncio")]
    assert ours == []
    # Another user of the same library keeps its log.
    logging.getLogger("httpcore.http11").debug("theirs")
    assert [r.message for r in caplog.records if not r.name.startswith("asyncio")] == ["theirs"]


# The client


def test_ForUser_SendsOdinUser(form: Any, client: Any, server: Any) -> None:
    there = server()
    odin = client(there.url)
    call(form, odin.for_user("usr_1").with_timeout(5), GET, headers={"odin-user": "usr_other"})
    call(form, odin, GET)
    assert [(s.headers.get("odin-user"), s.headers["authorization"]) for s in there.seen] == [
        ("usr_1", f"Bearer {KEY}"), (None, f"Bearer {KEY}")]
    for bad in ("usr_1\r\nx: y", "", "a b", 5):
        with pytest.raises(ValueError, match="not a user id"):
            odin.for_user(bad)


def test_a_caller_cannot_replace_the_credential(form: Any, client: Any, server: Any) -> None:
    there = server()
    call(form, client(there.url), GET, headers={"Authorization": "Bearer other"})
    assert there.seen[0].headers["authorization"] == f"Bearer {KEY}"


def test_without_a_key_nothing_is_claimed(form: Any, server: Any, monkeypatch: Any) -> None:
    monkeypatch.delenv("ODIN_KEY", raising=False)
    there = server()
    call(form, form.client(base_url=there.url), GET)
    assert "authorization" not in there.seen[0].headers


def test_List_FollowsCursor(form: Any, client: Any, server: Any) -> None:
    there = server(*pages({"things": [1, 2], "next_cursor": "a b&c"}, {"things": [], "next_cursor": "d"},
                          {"things": [3], "next_cursor": None}))
    odin = client(there.url)

    def page(cursor: str | None) -> Any:
        query = {"limit": 2} if cursor is None else {"limit": 2, "cursor": cursor}
        return odin.http.request("GET", "/odin/v1/things", answer="json", query=query)

    walk: Any = paginate if form.name == "blocking" else paginate_async
    assert form.list(walk(page, lambda p: p["things"])) == [1, 2, 3]
    assert [s.url for s in there.seen] == [
        "/odin/v1/things?limit=2", "/odin/v1/things?limit=2&cursor=a+b%26c", "/odin/v1/things?limit=2&cursor=d"]


def test_a_list_asks_only_for_the_pages_that_are_read(form: Any, client: Any, server: Any) -> None:
    there = server(*pages({"things": [1, 2], "next_cursor": "a"}))
    odin = client(there.url)
    walk: Any = paginate if form.name == "blocking" else paginate_async
    items = walk(lambda c: odin.http.request("GET", "/x", answer="json"), lambda p: p["things"])
    assert [form.next(items), form.next(items)] == [1, 2] and len(there.seen) == 1


def test_a_cursor_that_comes_again_is_an_error(form: Any, client: Any, server: Any) -> None:
    walk: Any = paginate if form.name == "blocking" else paginate_async
    for cursors in (["a", "a"], ["a", "b", "a"]):
        there = server(*pages(*({"things": [n], "next_cursor": c} for n, c in enumerate(cursors))))
        odin = client(there.url)
        items = walk(lambda c, o=odin: o.http.request("GET", "/x", answer="json"), lambda p: p["things"])
        got = []
        with pytest.raises(OdinError) as caught:
            for _ in range(10):
                got.append(form.next(items))
        assert got == list(range(len(cursors))) and len(there.seen) == len(cursors)
        assert caught.value.details == {"reason": "repeated_cursor"}


def test_what_the_raw_layer_sends(form: Any, client: Any, server: Any) -> None:
    there = server(Reply())
    odin = client(there.url)
    form.run(form.raw(huginn, "getUsage"), odin.http, tag={"feature": "a b"}, user="usr_1")
    form.run(form.raw(heimdall, "postToken"), odin.http, body={"grant_type": "refresh_token", "refresh_token": "a&b"})
    form.run(form.raw(muninn, "putSpaceFile"), odin.http, space="me", file="path:a/b.md", odin_base=0, body=b"text",
             content_type="text/markdown")
    form.run(form.raw(muninn, "createSpaceCommit"), odin.http, space="me", body={"changes": []}, parts=[("p1", b"\r\n1")])
    form.run(form.raw(odin_raw, "putSetting"), odin.http, name="a.b", body={"value": True, "base": 1})
    usage, token, file, commit, setting = there.seen
    assert usage.url == "/huginn/v1/usage?user=usr_1&tag.feature=a+b"
    assert token.body == b"grant_type=refresh_token&refresh_token=a%26b"
    assert token.headers["content-type"] == "application/x-www-form-urlencoded"
    assert file.url == "/muninn/v1/spaces/me/files/path%3Aa%2Fb.md" and file.body == b"text"
    assert file.headers["odin-base"] == "0" and file.headers["content-type"] == "text/markdown"
    edge = commit.headers["content-type"].removeprefix("multipart/form-data; boundary=").encode()
    assert commit.body == (
        b"--%b\r\nContent-Disposition: form-data; name=\"changes\"\r\nContent-Type: application/json\r\n\r\n[]\r\n"
        b"--%b\r\nContent-Disposition: form-data; name=\"p1\"\r\nContent-Type: application/octet-stream\r\n\r\n\r\n1\r\n"
        b"--%b--\r\n" % (edge, edge, edge))
    assert setting.headers["content-type"] == "application/json"
    with pytest.raises(ValueError, match="not the name of a part"):
        form.run(form.raw(muninn, "createSpaceCommit"), odin.http, space="me", body={"changes": []}, parts=[('a"\r\n', b"")])


def test_a_base_address_may_have_a_path(form: Any, client: Any, server: Any) -> None:
    there = server()
    for end in ("", "/", "/a/b", "/a/b//"):
        call(form, client(there.url + end), GET)
    assert [s.url for s in there.seen] == ["/odin/v1/things"] * 2 + ["/a/b/odin/v1/things"] * 2


@pytest.mark.parametrize("address", [
    "https://u:hunter2@h", "https://hunter2@h", "https://h/?hunter2", "https://h/#hunter2", "ftp://hunter2", "hunter2",
    "https://", "https://h:hunter2", "https://h\n.hunter2", "https://good\\@hunter2", "",
])
def test_a_bad_base_address_is_not_repeated(form: Any, address: str, monkeypatch: Any) -> None:
    monkeypatch.delenv("ODIN_BASE_URL", raising=False)
    with pytest.raises(ValueError) as caught:
        form.client(base_url=address, key=KEY)
    assert "hunter2" not in str(caught.value) and caught.value.__context__ is None


def test_NoEnvBeyondDocumented(form: Any, server: Any, monkeypatch: Any, tmp_path: Path) -> None:
    for file in (ROOT / "src" / "iraven_odin").rglob("*.py"):
        reads = re.findall(r"\benviron\b|\bgetenv\b", file.read_text(encoding="utf-8"))
        assert len(reads) == (1 if file.name == "client.py" else 0), file.name
    there, proxy = server(), server()
    netrc = tmp_path / "netrc"
    netrc.write_text("default login a password b\n")
    netrc.chmod(0o600)
    for name in ("HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.setenv(name, proxy.url)
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.setenv("NETRC", str(netrc))
    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "missing"))
    monkeypatch.setenv("ODIN_BASE_URL", there.url + "/")
    monkeypatch.setenv("ODIN_KEY", KEY)
    odin = form.client()
    call(form, odin, GET)
    assert odin.base_url == there.url and proxy.seen == []
    assert there.seen[0].headers["authorization"] == f"Bearer {KEY}"


def test_closing_and_the_with_block(form: Any, server: Any) -> None:
    there = server()

    def blocking() -> None:
        with Odin(base_url=there.url, key=KEY) as odin:
            odin.http.request("GET", "/x", answer="json")

    async def later() -> None:
        async with AsyncOdin(base_url=there.url, key=KEY) as odin:
            await odin.http.request("GET", "/x", answer="json")

    blocking() if form.name == "blocking" else form.run(later)
    assert len(there.seen) == 1


# Types


def test_the_library_is_strictly_typed(tmp_path: Path) -> None:
    good = tmp_path / "good.py"
    good.write_text(
        "from collections.abc import Mapping\n"
        "from iraven_odin import AsyncOdin, Event, Odin, User, paginate, paginate_async\n"
        "from iraven_odin.raw import huginn, saga\n\n"
        "def names(odin: Odin) -> list[str]:\n"
        "    traces = paginate(lambda c: saga.listTraces(odin.http, cursor=c), lambda p: p['traces'])\n"
        "    return [t['name'] for t in traces]\n\n"
        "async def later(odin: AsyncOdin) -> list[str]:\n"
        "    traces = paginate_async(lambda c: saga.listTraces_async(odin.http, cursor=c), lambda p: p['traces'])\n"
        "    return [t['name'] async for t in traces]\n\n"
        "def live(odin: Odin) -> Event:\n"
        "    with huginn.createChatCompletion_stream(odin.for_user('u').http, body={'model': 'm'}) as events:\n"
        "        return next(events)\n\n"
        "def who(odin: Odin) -> tuple[str, Mapping[str, str]]:\n"
        "    user: User = odin.with_timeout(5).auth.verify('t', audience=['a', 'b'])\n"
        "    return user.id, user.attributes\n\n"
        "async def who_later(odin: AsyncOdin) -> tuple[str, ...]:\n"
        "    return (await odin.for_user('u').auth.verify('t', audience='a')).scopes\n\n"
        "async def data(odin: AsyncOdin) -> tuple[str, int, list[str], str | None]:\n"
        "    space = odin.space()\n"
        "    file = await space.files.read('a')\n"
        "    async for commit in space.changes(after=0):\n"
        "        break\n"
        "    rows = await space.table('a.db').query('select ?, ?', [1, b'x'])\n"
        "    found = await space.collection('c').query([0.5], filter={'a': 1})\n"
        "    users = [user['id'] async for user in odin.admin.users.list()]\n"
        "    return file.text, file.version, rows['columns'] + users, found[0]['text']\n"
    )
    examples = []
    for number, code in enumerate(re.findall(r"```python\n(.*?)```", (ROOT / "README.md").read_text(encoding="utf-8"), re.S)):
        examples.append(tmp_path / f"example{number}.py")
        examples[-1].write_text(code)
    assert len(examples) == 6
    bad = tmp_path / "bad.py"
    bad.write_text(
        "from iraven_odin import AsyncOdin, Odin\nfrom iraven_odin.raw import saga\n\n"
        "saga.listTraces(AsyncOdin().http)\n"
        "saga.listTraces(Odin().http, curser='x')\n"
        "Odin(url='x')\n"
        "Odin().with_timeout('1')\n"
        "x: int = saga.getTrace(Odin().http, id='a')\n"
        "Odin().auth.verify('t')\n"
        "Odin().auth.verify(b't', audience='a')\n"
        "Odin().space().files.write('a', 'x')\n"
        "Odin().space().files.write('a', 5, base=0)\n"
        "Odin().space().table('a').query('select ?', [object()])\n"
        "Odin().admin.users.list(stat='x')\n"
        "y: int = Odin().space().files.read('a').text\n"
    )
    for version in ("3.10", "3.15"):
        command = [sys.executable, "-m", "mypy", "--strict", "--python-version", version, "--cache-dir", str(tmp_path / "cache")]
        whole = subprocess.run([*command, "src", str(good), *map(str, examples)], capture_output=True, text=True, timeout=600, cwd=ROOT)
        assert whole.returncode == 0, whole.stdout + whole.stderr
        wrong = subprocess.run([*command, str(bad)], capture_output=True, text=True, timeout=600, cwd=ROOT)
        assert "Found 12 errors" in wrong.stdout, wrong.stdout
