"""How a call is sent: the credential, the idempotency key, the tries, the time limit and the errors.

The generated functions of `raw` need only `Http` and `AsyncHttp`. The clients give them `Transport` and
`AsyncTransport`, which send with httpx's transport and not with its client: so nothing follows a redirect,
keeps a cookie, reads a proxy or a password from the environment, or writes an address into a log.
"""

from __future__ import annotations

import asyncio
import email.utils
import json as _json
import random
import re
import secrets
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import timezone
from typing import Any, Literal, Protocol
from urllib.parse import urlencode

import httpx

from ._context import trace_headers
from ._errors import OdinError, unanswered
from ._net import limited, why
from ._quiet import quiet
from ._secret import Hidden as Hidden
from ._secret import Masked as Masked
from ._secret import bare, hide, mask
from ._secret import reveal as reveal
from ._stream import AsyncByteStream as AsyncByteStream
from ._stream import AsyncEventStream as AsyncEventStream
from ._stream import ByteStream as ByteStream
from ._stream import Event as Event
from ._stream import Events, Pieces, framed, shut
from ._stream import EventStream as EventStream

# How the answer is read: decoded JSON, the raw bytes, the bytes piece by piece, server-sent events,
# or nothing (the result is None). A JSON operation that answers without a body also gives None.
Answer = Literal["json", "bytes", "stream", "events", "none"]
Parts = tuple[Mapping[str, Any], Sequence[tuple[str, bytes]]]

WAITS = (0.5, 1.0, 2.0)
LONGEST_RETRY_AFTER = 10.0  # that a call waits; a longer time is told the caller
MOST_RETRY_AFTER = 86_400  # that is taken for a time at all
LONGEST_CONNECT = 10.0
READS = ("GET", "HEAD", "OPTIONS")
# Doing one of these twice leaves what doing it once leaves.
REPEATABLE = (*READS, "PUT", "DELETE")
HEADER_NAME = re.compile(r"[A-Za-z0-9!#$%&'*+.^_`|~-]+")
HEADER_VALUE = re.compile(r"(?:[\x21-\x7e](?:[\x20-\x7e\t]*[\x21-\x7e])?)?")
PART_NAME = re.compile(r"[\x20\x21\x23-\x5b\x5d-\x7e]+")
VISIBLE = re.compile(r"[\x21-\x7e]+")

# What waits, chance and time come from. The tests replace them.
_sleep = time.sleep
_sleep_async = asyncio.sleep
_random = random.random
_now = time.monotonic
_clock = time.time


class Http(Protocol):
    """A blocking transport.

    `path` is already percent-encoded. At most one of `json`, `content`, `form` and `parts` is given;
    `parts` is the fields, each sent as JSON, and then the files with their names. `idempotent` says that
    the server honours the header Idempotency-Key here, so that the call may be sent again.
    `raw` gives the values in `Masked` and `Hidden`, which keep them out of a printed traceback.
    """

    @property
    def form(self) -> Literal["blocking"]:
        """Tells the two forms apart, so that a type checker refuses the wrong one."""
        ...

    def request(
        self,
        method: str,
        path: str,
        *,
        answer: Answer,
        query: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        content: bytes | Hidden | None = None,
        form: Mapping[str, Any] | Hidden | None = None,
        parts: Parts | Hidden | None = None,
        idempotent: bool = False,
    ) -> Any: ...


class AsyncHttp(Protocol):
    """The async form of `Http`."""

    @property
    def form(self) -> Literal["async"]:
        """Tells the two forms apart, so that a type checker refuses the wrong one."""
        ...

    async def request(
        self,
        method: str,
        path: str,
        *,
        answer: Answer,
        query: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        content: bytes | Hidden | None = None,
        form: Mapping[str, Any] | Hidden | None = None,
        parts: Parts | Hidden | None = None,
        idempotent: bool = False,
    ) -> Any: ...


class Credential:
    """A key that no print, traceback or copy shows."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        self._value = value

    def __repr__(self) -> str:
        return "[credential]"

    def __reduce__(self) -> str | tuple[Any, ...]:
        raise TypeError("a client that holds a key cannot be copied or pickled")

    def clean(self, value: Any) -> Any:
        """The value without the key: a server or a proxy may repeat the request in its answer."""
        if isinstance(value, str):
            return value.replace(self._value, "[credential]")
        if isinstance(value, list):
            return [self.clean(item) for item in value]
        if isinstance(value, dict):
            return {self.clean(name): self.clean(item) for name, item in value.items()}
        return value

    def same(self, other: Credential | None) -> bool:
        return other is not None and secrets.compare_digest(self._value.encode(), other._value.encode())

    def authorize(self, headers: httpx.Headers) -> None:
        headers["authorization"] = f"Bearer {self._value}"


@dataclass
class Heard:
    """What the last try of a call was answered with, for a caller that must know more than the result."""

    status: int = 0
    retry_after: float | None = None  # in seconds, up to a day
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)


class Upload(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A body that is read while it is sent, from its beginning at each try. It gives exactly `size` bytes."""

    size: int


@dataclass(frozen=True)
class Settings:
    base: str  # without a slash at the end
    key: Credential | None
    user: str | None
    timeout: float | None
    max_answer_bytes: int
    max_event_bytes: int
    again: int = len(WAITS)  # how often a call may be sent again
    heard: Heard | None = None
    facts: bool = False  # the client sends no content in its traces, and asks the gateway to keep none


@dataclass
class Outcome:
    """What one try gave. Without a `reason`, `response` is there."""

    reason: str = ""
    response: httpx.Response | None = None
    # Not in a print of the variables: a server may repeat the request here.
    body: bytes = field(default=b"", repr=False)


class Call:
    """One call and its tries. It sends nothing itself; the blocking and the async form share it."""

    def __init__(
        self,
        settings: Settings,
        method: str,
        path: str,
        *,
        answer: Answer,
        query: Masked[Any],
        headers: Masked[Any],
        json: Hidden | None,
        content: Hidden | None,
        form: Hidden | None,
        parts: Hidden | None,
        idempotent: bool,
    ) -> None:
        self.settings = settings
        self.method = method.upper()
        self.answer = answer
        self.repeatable = idempotent or self.method in REPEATABLE
        self.tried = 0
        self.begun: httpx.Response | None = None  # the answer of this try, in the async form, when its head came
        self.end = None if settings.timeout is None else _now() + settings.timeout
        self.timeouts: dict[str, float | None] = {}
        self.credentials = [] if settings.key is None else [settings.key]

        # Without the slash, a path such as "@host" would name another server.
        if not path.startswith("/"):
            raise ValueError("not a path of the installation")
        self.url = settings.base + path + _question(query)

        self.headers = httpx.Headers({"accept": "text/event-stream" if answer == "events" else "*/*",
                                      "user-agent": "odin-python"})
        self.body = reveal(content)
        if json is not None:
            self.body = _dump(json)
            self.headers["content-type"] = "application/json"
        elif form is not None:
            self.body = _encode(form.value).encode()
            self.headers["content-type"] = "application/x-www-form-urlencoded"
        elif parts is not None:
            edge = secrets.token_hex(16)
            self.body = _multipart(parts, edge)
            self.headers["content-type"] = f"multipart/form-data; boundary={edge}"
        wrong = self.add(headers)
        if wrong is not None:
            raise ValueError(f"not a header that can be sent: {wrong!r}")
        self.headers.update(trace_headers(settings, path, self.headers, None if json is None else lambda: json.value))
        if settings.key is not None:
            settings.key.authorize(self.headers)
        if settings.user is not None:
            self.headers["odin-user"] = settings.user
        # One key for every try of this write.
        if self.method not in READS and not self.headers.get("idempotency-key"):
            self.headers["idempotency-key"] = secrets.token_hex(16)

    def add(self, headers: Mapping[str, Any]) -> str | None:
        """Takes the headers of the caller; the name of the first that cannot be sent, if there is one.
        It does not raise, because its variables hold the values."""
        for name, value in headers.items():
            if not isinstance(value, str) or not HEADER_NAME.fullmatch(name) or not HEADER_VALUE.fullmatch(value):
                return name
            self.headers[name] = value
            if name.lower() in ("x-api-key", "authorization") and value:
                self.credentials.append(Credential(value))
        return None

    def left(self) -> float | None:
        """The seconds that are left, or None without a limit."""
        return None if self.end is None else max(0.0, self.end - _now())

    def request(self) -> httpx.Request:
        left = self.left()
        connect = LONGEST_CONNECT if left is None else min(left, LONGEST_CONNECT)
        self.timeouts = {"connect": connect, "read": left, "write": left, "pool": left}
        extensions = {"timeout": self.timeouts}
        if isinstance(self.body, Upload):
            # httpx adds no header beside a stream.
            headers = httpx.Headers({"host": httpx.URL(self.url).netloc.decode("ascii"), **self.headers, "content-length": str(self.body.size)})
            return httpx.Request(self.method, self.url, headers=headers, stream=self.body, extensions=extensions)
        return httpx.Request(self.method, self.url, headers=self.headers, content=self.body, extensions=extensions)

    def opens(self, response: httpx.Response) -> bool:
        """Whether this answer is a stream for the caller. Sets how long its reading may be silent."""
        stream = self.answer in ("stream", "events") and response.is_success and self.is_events(response)
        self.timeouts["read"] = self.settings.timeout if stream else self.left()
        if stream:
            self.hear(Outcome(response=response))
        return stream

    def hear(self, outcome: Outcome) -> float | None:
        """Tells the one who asked for it about the last answer; the seconds this answer asks to wait."""
        heard, named, response = self.settings.heard, _named_wait(outcome), outcome.response
        if heard is not None:
            heard.status = 0 if response is None else response.status_code
            heard.retry_after = named
            heard.headers = {} if response is None else response.headers
        return named

    def is_events(self, response: httpx.Response) -> bool:
        kind = response.headers.get("content-type", "").split(";")[0].strip().lower()
        return self.answer != "events" or kind == "text/event-stream"

    def failed(self, error: httpx.RequestError, response: httpx.Response | None) -> Outcome:
        if response is not None and not response.is_success:
            return Outcome(response=response)  # the status says enough
        if known := why(error):
            return Outcome(known)
        if isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)):
            return Outcome("not_connected")
        return Outcome("timeout" if isinstance(error, httpx.TimeoutException) else "incomplete")

    def finished(self, response: httpx.Response, body: bytes | None) -> Outcome:
        """The outcome of an answer that was read to its end, or whose body was too large to take."""
        if not response.is_success:
            return Outcome(response=response, body=body or b"")
        if body is None:
            return Outcome("answer_too_large")
        if not framed(response) and (
            self.answer == "bytes" or (self.answer == "json" and not body.rstrip().endswith((b"}", b"]")))
        ):
            # Its end cannot be told from a broken connection, and it does not look whole.
            return Outcome("incomplete")
        return Outcome(response=response, body=body)

    def wait(self, outcome: Outcome) -> float | None:
        """The seconds to wait before the next try, or None when this outcome is the last."""
        if self.tried == self.settings.again:
            return None
        delay: float | None = None
        status = 0 if outcome.response is None else outcome.response.status_code
        # Nothing is sent before the time the server named. A longer one than a call should wait is told the caller.
        named = _named_wait(outcome)
        if named is not None and named > LONGEST_RETRY_AFTER:
            return None
        # A call that never reached the server, or that it turned away, is safe to send again.
        safe = self.repeatable or outcome.reason == "not_connected"
        broken = outcome.reason in ("not_connected", "timeout", "incomplete")
        if (broken or status in (502, 503, 504)) and safe:
            delay = max(named or 0.0, WAITS[self.tried] * (1 + 0.25 * _random()))
        elif status == 429:
            delay = named
        left = self.left()
        if delay is None or (left is not None and delay >= left):
            return None
        self.tried += 1
        return delay

    def result(self, outcome: Outcome) -> Any:
        """The result of the last try, or its error. Never called while another error is handled,
        so that no error of httpx, which holds the request with its key, hangs on ours."""
        response = outcome.response
        named = self.hear(outcome)
        if response is None:
            raise unanswered(outcome.reason, self.settings.timeout, self.settings.max_answer_bytes)
        request_id = self.clean(response.headers.get("odin-request-id", ""))
        status = response.status_code
        if not response.is_success:
            error = self.refusal(status, outcome.body, request_id)
            error.details.pop("retry_after", None)  # only one that was read by the rules stands there
            if named is not None:
                error.details["retry_after"] = named
            raise error
        if not self.is_events(response):
            raise OdinError(f"HTTP {status} with an answer that is not a stream of events", status=status, request_id=request_id)
        if self.answer == "bytes":
            return outcome.body
        if self.answer == "none" or not outcome.body:
            return None
        known, value = _parse(outcome.body)
        if not known:
            raise OdinError(f"HTTP {status} with an answer that is not JSON", status=status, request_id=request_id)
        return value

    def refusal(self, status: int, body: bytes, request_id: str) -> OdinError:
        _, value = _parse(body)
        error = value.get("error") if isinstance(value, dict) else None
        if not isinstance(error, dict):
            # Not our form: nothing of it goes into the error.
            return OdinError(f"HTTP {status} without an Odin error", status=status, request_id=request_id)
        error = self.clean(error)

        def text(name: str) -> str | None:
            return error[name] if isinstance(error.get(name), str) else None

        details = error.get("details")
        return OdinError(
            text("message") or f"HTTP {status} without an Odin error",
            code=text("code") or "",
            status=status,
            request_id=text("request_id") or request_id,
            details=details if isinstance(details, dict) else {},
        )

    def clean(self, value: Any) -> Any:
        for credential in self.credentials:
            value = credential.clean(value)
        return value


def _text(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _encode(values: Mapping[str, Any]) -> str:
    return urlencode([
        (name, _text(item))
        for name, value in values.items()
        for item in (value if isinstance(value, (list, tuple)) else [value])
        if item is not None
    ])


def _question(query: Mapping[str, Any]) -> str:
    text = _encode(query)
    return "?" + text if text else ""


def _dump(value: Hidden) -> bytes:
    try:
        return _json.dumps(reveal(value), ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
    except TypeError as error:
        problem = str(error)  # it names types and no values
    except (ValueError, RecursionError):
        problem = "it holds a value that JSON does not have"
    # Out here, so that the error does not hold the frames of the encoder, which hold the body.
    raise ValueError(f"the body cannot be sent as JSON: {problem}")


def _parse(body: bytes) -> tuple[bool, Any]:
    try:
        return True, _json.loads(body)
    except (ValueError, RecursionError):
        return False, None


def _bad_part(parts: Parts) -> str | None:
    fields, files = parts
    for name, data in [*((name, b"") for name in fields), *files]:
        if not PART_NAME.fullmatch(name):
            return f"not the name of a part: {name!r}"
        if not isinstance(data, (bytes, bytearray, memoryview)):
            return f"the part {name!r} is not bytes"
    return None


def _multipart(parts: Hidden, edge: str) -> bytes:
    bad = _bad_part(parts.value)
    if bad is not None:
        raise ValueError(bad)
    fields, files = parts.value
    pieces = [(name, "application/json", _dump(Hidden(value))) for name, value in fields.items()]
    pieces += [(name, "application/octet-stream", data) for name, data in files]
    out = bytearray()
    for name, kind, data in pieces:
        out += f'--{edge}\r\nContent-Disposition: form-data; name="{name}"\r\nContent-Type: {kind}\r\n\r\n'.encode()
        out += data + b"\r\n"
    return bytes(out + f"--{edge}--\r\n".encode())


def _named_wait(outcome: Outcome) -> float | None:
    """The seconds an answer asks to wait: the longer of its header and its `details.retry_after`. The one place where
    the library reads them, so each is held to the same bounds."""
    if outcome.response is None:
        return None
    asked = [_asked_wait(outcome.response.headers.get("retry-after"))]
    value = _parse(outcome.body)[1] if b"retry_after" in outcome.body else None
    for name in ("error", "details", "retry_after"):
        value = value.get(name) if isinstance(value, dict) else None
    asked.append(_seconds(value))
    return max((one for one in asked if one is not None), default=None)


def _seconds(value: Any) -> float | None:
    """A wait that a server may ask for. Anything else counts as if it were not there."""
    good = isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= MOST_RETRY_AFTER
    return value if good else None


def _asked_wait(value: str | None) -> float | None:
    """The seconds a `Retry-After` asks for: a number, or a date. None for a strange one."""
    if value is None:
        return None
    if number := re.fullmatch(r"0*([0-9]{1,9})", value):
        return _seconds(float(number[1]))
    if re.search(r"[A-Za-z]", value):
        try:
            date = email.utils.parsedate_to_datetime(value)
            return _seconds(max(0.0, (date if date.tzinfo else date.replace(tzinfo=timezone.utc)).timestamp() - _clock()))
        except Exception:  # what the parser raises for a strange date differs from Python to Python
            pass
    return None


def _drain(response: httpx.Response, largest: int) -> bytes | None:
    """The whole body, or None when it is larger."""
    body = bytearray()
    for piece in response.iter_bytes():
        body += piece
        if len(body) > largest:
            return None
    return bytes(body)


async def _drain_async(response: httpx.Response, largest: int) -> bytes | None:
    body = bytearray()
    async for piece in response.aiter_bytes():
        body += piece
        if len(body) > largest:
            return None
    return bytes(body)


class Transport:
    """The blocking `Http` of a client."""

    def __init__(self, settings: Settings, transport: httpx.BaseTransport) -> None:
        self._settings = settings
        self._transport = transport

    @property
    def form(self) -> Literal["blocking"]:
        return "blocking"

    def _with(self, **changes: Any) -> Transport:
        """The same connections with other settings."""
        return Transport(replace(self._settings, **changes), self._transport)

    def request(
        self,
        method: str,
        path: str,
        *,
        answer: Answer,
        query: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        content: bytes | Hidden | None = None,
        form: Mapping[str, Any] | Hidden | None = None,
        parts: Parts | Hidden | None = None,
        idempotent: bool = False,
    ) -> Any:
        query, headers = mask(query), mask(headers)
        json, content, form, parts = hide(json), hide(content), hide(form), hide(parts)
        call = Call(self._settings, method, path, answer=answer, query=query, headers=headers, json=json,
                    content=content, form=form, parts=parts, idempotent=idempotent)
        while True:
            outcome = self._try(call)
            if isinstance(outcome, httpx.Response):
                if answer == "events":
                    largest = self._settings.max_event_bytes
                    return EventStream(outcome, Events(largest), self._settings.timeout, largest)
                return ByteStream(outcome, Pieces(), self._settings.timeout)
            delay = call.wait(outcome)
            if delay is None:
                return call.result(outcome)
            _sleep(delay)

    def _try(self, call: Call) -> Outcome | httpx.Response:
        """One try: its outcome, or the open answer when it is a stream."""
        response = None
        try:
            with quiet(), limited(call.left):
                response = self._transport.handle_request(call.request())
                if call.opens(response):
                    return response
                try:
                    body = _drain(response, self._settings.max_answer_bytes)
                finally:
                    response.close()
        except httpx.RequestError as error:
            return call.failed(error, response)
        except BaseException as error:
            raise bare(error)
        return call.finished(response, body)


class AsyncTransport:
    """The async `Http` of a client. It runs on asyncio."""

    def __init__(self, settings: Settings, transport: httpx.AsyncBaseTransport) -> None:
        self._settings = settings
        self._transport = transport

    @property
    def form(self) -> Literal["async"]:
        return "async"

    def _with(self, **changes: Any) -> AsyncTransport:
        return AsyncTransport(replace(self._settings, **changes), self._transport)

    async def request(
        self,
        method: str,
        path: str,
        *,
        answer: Answer,
        query: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        content: bytes | Hidden | None = None,
        form: Mapping[str, Any] | Hidden | None = None,
        parts: Parts | Hidden | None = None,
        idempotent: bool = False,
    ) -> Any:
        query, headers = mask(query), mask(headers)
        json, content, form, parts = hide(json), hide(content), hide(form), hide(parts)
        call = Call(self._settings, method, path, answer=answer, query=query, headers=headers, json=json,
                    content=content, form=form, parts=parts, idempotent=idempotent)
        while True:
            call.begun = None
            try:
                outcome = await asyncio.wait_for(self._try(call), call.left())
            except asyncio.TimeoutError:
                outcome = Outcome("timeout")
                if call.begun is not None and not call.begun.is_success:
                    outcome = Outcome(response=call.begun)  # the status says enough, as in the blocking form
            if isinstance(outcome, httpx.Response):
                if answer == "events":
                    largest = self._settings.max_event_bytes
                    return AsyncEventStream(outcome, Events(largest), self._settings.timeout, largest)
                return AsyncByteStream(outcome, Pieces(), self._settings.timeout)
            delay = call.wait(outcome)
            if delay is None:
                return call.result(outcome)
            await _sleep_async(delay)

    async def _try(self, call: Call) -> Outcome | httpx.Response:
        response = None
        try:
            with quiet():
                response = call.begun = await self._transport.handle_async_request(call.request())
                if call.opens(response):
                    return response
                try:
                    body = await _drain_async(response, self._settings.max_answer_bytes)
                finally:
                    await shut(response)
        except httpx.RequestError as error:
            return call.failed(error, response)
        except BaseException as error:
            raise bare(error)
        return call.finished(response, body)
