"""The clients: `Odin` blocks, `AsyncOdin` is for asyncio."""

from __future__ import annotations

import dataclasses
import math
import os
import ssl
from collections.abc import Callable
from types import TracebackType
from typing import Any, Literal, TypeVar, cast, overload

import httpx

from ._context import lowered
from ._http import VISIBLE, AsyncTransport, Credential, Heard, Settings, Transport
from ._net import AsyncConnections, Connections
from ._secret import Hidden, Masked, hide
from .admin import Admin, AsyncAdmin
from .auth import AsyncAuth, Auth
from .huginn import AsyncHuginn, Huginn
from .prompts import AsyncPrompts, Prompts
from .raw import saga
from .saga import Saga
from .space._space import AsyncSpace, Space, space_id
from .trace._decorate import F, trace_calls
from .trace._send import Sender, Stats
from .trace._span import Capture, Kind, Span, Values, open_span, score_body

C = TypeVar("C", bound="_Client")
MAX_ANSWER_BYTES = 100_000_000
MAX_EVENT_BYTES = 10_000_000


def _variable(name: Literal["ODIN_BASE_URL", "ODIN_KEY"]) -> str | None:
    return os.environ.get(name) or None


def _address(value: str | None) -> str:
    """The address without a slash at the end. No message here holds it: it may carry a password."""
    if not value:
        raise ValueError("Odin needs base_url, or the variable ODIN_BASE_URL")
    try:
        url = httpx.URL(value) if VISIBLE.fullmatch(value) else None
    except (httpx.InvalidURL, ValueError):
        url = None
    if url is None or url.scheme not in ("http", "https") or not url.host or url.userinfo or "?" in value or "#" in value:
        raise ValueError("base_url must be an http or https address without credentials, query or fragment")
    return str(url).rstrip("/")


def _seconds(value: float | None) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError("timeout must be a number of seconds above 0, or None")
    return float(value)


def _size(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a whole number above 0")
    return value


@dataclasses.dataclass(frozen=True)
class Scored:
    """The answer to a score. `stored` is False when the server only took it (202): it keeps the score of a user on
    a stored trace of that user alone, and does not say when it drops one."""

    id: str
    stored: bool


def _scored(answer: Any, heard: Heard) -> Scored:
    ids = answer.get("ids") if isinstance(answer, dict) else None
    return Scored(str(ids[0]) if isinstance(ids, list) and ids else "", heard.status == 201)


class _Client:
    _settings: Settings
    _traces: Sender

    def _configure(self, base_url: str | None, key: Credential | None, timeout: float | None, answer: int, event: int,
                   capture: Capture) -> None:
        if capture not in ("content", "facts"):
            raise ValueError('capture must be "content" or "facts"')
        self._settings = Settings(
            _address(base_url or _variable("ODIN_BASE_URL")), key, None, _seconds(timeout),
            _size("max_answer_bytes", answer), _size("max_event_bytes", event), facts=capture == "facts",
        )

    @property
    def base_url(self) -> str:
        return self._settings.base

    def __repr__(self) -> str:
        settings = getattr(self, "_settings", None)
        if settings is None:
            return f"<{type(self).__name__}>"  # printed in a traceback of the constructor
        user = "" if settings.user is None else f", for user {settings.user}"
        return f"<{type(self).__name__} {settings.base}{user}>"

    def _with(self: C, **changes: Any) -> C:
        """A client with other settings over the same connections."""
        raise NotImplementedError

    def for_user(self: C, user_id: str) -> C:
        """The same client, acting for a user. The key needs the scope act_for_user."""
        if not isinstance(user_id, str) or not VISIBLE.fullmatch(user_id):
            raise ValueError("not a user id")
        return self._with(user=user_id)

    def with_timeout(self: C, seconds: float | None) -> C:
        """The same client with another time limit, for example for a slow call."""
        return self._with(timeout=_seconds(seconds))

    def trace(self, name: str, *, session: str | None = None, tags: Values | None = None, meta: Values | None = None,
              kind: Kind = "step", input: Any = None, capture: Capture = "content") -> Span:
        """Begin a trace: `with odin.trace("answer") as t:`. Its user is that of the client (`for_user`).

        Only what is given as `input` and `output` is sent of the content. With `capture="facts"` nothing of it is
        sent, and the gateway is asked to keep none of the model calls. That holds for what runs inside the block,
        also in another trace or for another user, and for the tasks begun there. Nothing inside can take it back.

        It does not hold for what runs elsewhere: a generator or coroutine that is only made inside and read or
        awaited after the block, such as an answer that streams, traced or not; and a new thread, also one of a
        `ThreadPoolExecutor` or of `loop.run_in_executor` (`asyncio.to_thread` does know of it). A client made with
        `capture="facts"` holds everywhere.
        """
        span = Span(self._traces, self._settings, None, name, kind, tags=tags, meta=meta, session=session, facts=capture != "content")
        if input is not None:
            span.input = input
        return span

    def span(self, name: str, *, kind: Kind = "step", input: Any = None, tags: Values | None = None,
             meta: Values | None = None) -> Span:
        """A block inside the one that runs now. Without one, or with one of another user, it begins a trace."""
        span = open_span(self._traces, self._settings, name, kind, tags=tags, meta=meta)
        if input is not None:
            span.input = input
        return span

    @overload
    def traced(self, function: F, /) -> F: ...

    @overload
    def traced(self, name: str | None = None, /, *, kind: Kind = "step", input: bool = False,
               output: bool = False) -> Callable[[F], F]: ...

    def traced(self, function: Any = None, /, *, kind: Kind = "step", input: bool = False, output: bool = False) -> Any:
        """Make each call of a function a block: `@odin.traced`, or `@odin.traced("name", kind="tool")`.

        `input` and `output` record the arguments and the result, which is off unless asked for. A value whose name
        looks like that of a secret is hidden.
        """
        def open(name: str) -> Span:
            return open_span(self._traces, self._settings, name, kind)

        if function is None or isinstance(function, str):
            return lambda inner: trace_calls(inner, open, function, input, output)
        return trace_calls(function, open, None, input, output)

    def stats(self) -> Stats:
        """What became of the spans, scores and files of this client and of those made from it."""
        return self._traces.stats()

    def _scoring(self, trace: str, span: str | None, name: str | None, value: Any, config: str | None,
                 comment: Hidden | None) -> tuple[saga.NewScores, Heard, Settings]:
        comment = None if self._settings.facts or lowered() else comment  # inside a block of facts
        body = cast(saga.NewScores, Masked(scores=[score_body(trace, span, name, value, config, comment)]))
        heard = Heard()
        return body, heard, dataclasses.replace(self._settings, heard=heard)


def _credential(key: str | None) -> Credential | None:
    """The key, out of sight of a traceback that prints variables."""
    value, key = key if key is not None else _variable("ODIN_KEY"), None
    if value is None:
        return None
    bad = not isinstance(value, str) or not VISIBLE.fullmatch(value)
    credential = Credential(value)
    del value
    if bad:
        raise ValueError("the key is empty or holds a space, a line break or another such character")
    return credential


class Odin(_Client):
    """A client whose calls block. It may be used from several threads.

    `base_url` and `key` come from ODIN_BASE_URL and ODIN_KEY when they are not given. `timeout` is the
    longest a call may take with all its tries, in seconds; None is no limit. `max_answer_bytes` is the
    largest answer that is taken whole, `max_event_bytes` the largest event of a stream. `verify` replaces the
    certificates that are trusted, for an installation with its own authority.

    With `capture="facts"` the traces and scores of this client, and of those made from it, hold no content, and each
    of its model calls asks the gateway to keep none. That holds in every thread, task, coroutine and generator, and
    no `capture` of a trace can take it back. The functions of `odin.raw.saga` still send what you give them.
    """

    def __init__(
        self,
        *,
        base_url: str | None = None,
        key: str | None = None,
        timeout: float | None = 60,
        max_answer_bytes: int = MAX_ANSWER_BYTES,
        max_event_bytes: int = MAX_EVENT_BYTES,
        verify: ssl.SSLContext | None = None,
        capture: Capture = "content",
    ) -> None:
        taken = [key]
        del key
        self._configure(base_url, _credential(taken.pop()), timeout, max_answer_bytes, max_event_bytes, capture)
        #: What the functions of `raw` call.
        self.http = Transport(self._settings, Connections(verify))
        #: The check of a user's token.
        self.auth = Auth(self._settings, self.http._transport)
        self._traces = Sender(self.http._transport)
        #: The options for the libraries of OpenAI and Anthropic.
        self.huginn = Huginn(self._settings, self.http._transport)
        #: The options for an OpenTelemetry exporter.
        self.saga = Saga(self._settings)
        #: Users, groups and usage.
        self.admin = Admin(self.http)
        #: Prompts from Saga.
        self.prompts = Prompts(self.http)

    def _with(self: C, **changes: Any) -> C:
        assert isinstance(self, Odin)
        other = object.__new__(type(self))
        other._settings = dataclasses.replace(self._settings, **changes)
        other.http = Transport(other._settings, self.http._transport)
        other.auth = self.auth._with(other._settings)
        other._traces = self._traces
        other.huginn = Huginn(other._settings, self.http._transport)
        other.saga = Saga(other._settings)
        other.admin = Admin(other.http)
        # One cache for clients that act for the same user: the last version stands in for all of them.
        same = other._settings.user == self._settings.user
        other.prompts = Prompts(other.http, self.prompts._kept if same else None)
        return other

    def space(self, id: str = "me") -> Space:
        """The files, tables and collections of the user of this client, or those of another space by its id. A key of
        the installation has no data of its own: `odin.for_user("usr_...").space()`. This asks nothing yet."""
        return Space(self.http, space_id(id))

    def score(self, trace: str, name: str | None, value: float | str | bool, *, span: str | None = None,
              config: str | None = None, comment: str | None = None) -> Scored:
        """Judge a trace, or one of its spans, by their ids: by a free name with a number, or by a score config with
        a value that fits it. Look at `stored` in the answer."""
        hidden = hide(comment)
        del comment
        body, heard, settings = self._scoring(trace, span, name, value, config, hidden)
        return _scored(saga.createScore(Transport(settings, self.http._transport), body=body), heard)

    def flush(self, timeout: float | None = 10) -> bool:
        """Wait until the spans, scores and files of now are sent, or dropped. False when the time was too short."""
        return self._traces.flush(timeout)

    def close(self) -> None:
        """Send what waits, for at most 5 seconds, and close the connections, also those of the clients made from
        this one."""
        try:
            self._traces.close()
        finally:
            self.http._transport.close()

    def __enter__(self) -> Odin:
        return self

    def __exit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        self.close()


class AsyncOdin(_Client):
    """A client whose calls are awaited, on asyncio. Use it in one event loop. The options are those of `Odin`."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        key: str | None = None,
        timeout: float | None = 60,
        max_answer_bytes: int = MAX_ANSWER_BYTES,
        max_event_bytes: int = MAX_EVENT_BYTES,
        verify: ssl.SSLContext | None = None,
        capture: Capture = "content",
    ) -> None:
        taken = [key]
        del key
        self._configure(base_url, _credential(taken.pop()), timeout, max_answer_bytes, max_event_bytes, capture)
        connections = AsyncConnections(verify)
        #: What the async functions of `raw` call.
        self.http = AsyncTransport(self._settings, connections)
        #: The check of a user's token.
        self.auth = AsyncAuth(self._settings, self.http._transport)
        # Traces go out in a thread with connections of its own, so that they need no turn of the event loop.
        self._sending = Connections(connections._context)
        self._traces = Sender(self._sending)
        #: The options for the libraries of OpenAI and Anthropic.
        self.huginn = AsyncHuginn(self._settings, self.http._transport)
        #: The options for an OpenTelemetry exporter.
        self.saga = Saga(self._settings)
        #: Users, groups and usage.
        self.admin = AsyncAdmin(self.http)
        #: Prompts from Saga.
        self.prompts = AsyncPrompts(self.http)

    def _with(self: C, **changes: Any) -> C:
        assert isinstance(self, AsyncOdin)
        other = object.__new__(type(self))
        other._settings = dataclasses.replace(self._settings, **changes)
        other.http = AsyncTransport(other._settings, self.http._transport)
        other.auth = self.auth._with(other._settings)
        other._sending, other._traces = self._sending, self._traces
        other.huginn = AsyncHuginn(other._settings, self.http._transport)
        other.saga = Saga(other._settings)
        other.admin = AsyncAdmin(other.http)
        # One cache for clients that act for the same user: the last version stands in for all of them.
        same = other._settings.user == self._settings.user
        other.prompts = AsyncPrompts(other.http, self.prompts._kept if same else None)
        return other

    def space(self, id: str = "me") -> AsyncSpace:
        """The files, tables and collections of the user of this client, or those of another space by its id. A key of
        the installation has no data of its own: `odin.for_user("usr_...").space()`. This asks nothing yet."""
        return AsyncSpace(self.http, space_id(id))

    async def score(self, trace: str, name: str | None, value: float | str | bool, *, span: str | None = None,
                    config: str | None = None, comment: str | None = None) -> Scored:
        """The async form of `Odin.score`."""
        hidden = hide(comment)
        del comment
        body, heard, settings = self._scoring(trace, span, name, value, config, hidden)
        return _scored(await saga.createScore_async(AsyncTransport(settings, self.http._transport), body=body), heard)

    async def flush(self, timeout: float | None = 10) -> bool:
        """The async form of `Odin.flush`."""
        return await self._traces.flush_async(timeout)

    async def aclose(self) -> None:
        """Send what waits, for at most 5 seconds, and close the connections, also those of the clients made from
        this one."""
        try:
            await self._traces.aclose()
        finally:
            self._sending.close()
            await self.http._transport.aclose()

    async def __aenter__(self) -> AsyncOdin:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        await self.aclose()
