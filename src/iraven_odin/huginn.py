"""`odin.huginn`: the options with which the libraries of OpenAI and Anthropic call the installation.

This library makes no model call for them. It gives the address and the credential, and at each request it adds the
headers of the block of a trace that runs at that moment.
"""

from __future__ import annotations

import json
import importlib
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from typing import Any, Literal, TypedDict, cast

import httpx

from . import _http
from ._context import trace_headers
from ._quiet import quiet
from ._secret import Masked, bare
from .raw import huginn
from .trace import _record

MOST_TAGS = 8
LONGEST_TAG = 64
# Set by the vendor's library, and replaced or left out here.
NOT_PASSED = ("authorization", "x-api-key", "cookie", "host")


class OpenAIOptions(TypedDict):
    base_url: str
    api_key: str
    http_client: Any


class AnthropicOptions(TypedDict):
    base_url: str
    api_key: str
    default_headers: dict[str, str]
    middleware: list[Any]


def _needs(package: str) -> None:
    try:
        importlib.import_module(package)
    except ImportError:
        missing = True
    else:
        missing = False
    if missing:
        raise ImportError(f"odin.huginn.{package}() needs the package {package}: pip install {package}")


def _sent(request: httpx.Request) -> Any:
    """The body of a call, when it is JSON that has been read; else nothing is known of it."""
    try:
        return json.loads(request.content)
    except (httpx.RequestNotRead, ValueError, RecursionError):
        return None


def _request(settings: _http.Settings, request: httpx.Request) -> httpx.Request:
    """The request as it goes out. It is a new one, so that the one the vendor's library keeps, also in its errors,
    never holds the key."""
    address = str(request.url)
    if not address.startswith(settings.base + "/huginn/"):
        raise httpx.UnsupportedProtocol("not an address of the installation's models")
    headers = httpx.Headers([(name, value) for name, value in request.headers.raw if name.decode("latin-1").lower() not in NOT_PASSED])
    headers["host"] = request.url.netloc.decode("ascii")
    path = address[len(settings.base):].split("?")[0]
    headers.update(trace_headers(settings, path, headers, lambda: _sent(request)))
    if settings.user is not None:
        headers["odin-user"] = settings.user
    if settings.key is not None:
        settings.key.authorize(headers)
    return httpx.Request(request.method, request.url, headers=headers, stream=request.stream, extensions=request.extensions)


class _Body(httpx.SyncByteStream):
    """The body of an answer. An error of its reading leaves without the frames that hold the request."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __iter__(self) -> Iterator[bytes]:
        try:
            yield from self._inner
        except httpx.RequestError as error:
            raise bare(error)

    def close(self) -> None:
        self._inner.close()


class _AsyncBody(httpx.AsyncByteStream):
    def __init__(self, inner: Any) -> None:
        self._inner = inner

    async def __aiter__(self) -> AsyncIterator[bytes]:
        try:
            async for piece in self._inner:
                yield piece
        except httpx.RequestError as error:
            raise bare(error)

    async def aclose(self) -> None:
        await self._inner.aclose()


class Models(httpx.BaseTransport):
    """Under the vendor's client: the connections of ours. Closing the vendor's client leaves them open."""

    def __init__(self, settings: _http.Settings, connections: httpx.BaseTransport) -> None:
        self._settings = settings
        self._connections = connections

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        try:
            with quiet():
                answer = self._connections.handle_request(_request(self._settings, request))
        except BaseException as error:
            raise bare(error)
        answer.stream = _Body(answer.stream)
        return answer


class AsyncModels(httpx.AsyncBaseTransport):
    """The async form of `Models`."""

    def __init__(self, settings: _http.Settings, connections: httpx.AsyncBaseTransport) -> None:
        self._settings = settings
        self._connections = connections

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        try:
            with quiet():
                answer = await self._connections.handle_async_request(_request(self._settings, request))
        except BaseException as error:
            raise bare(error)
        answer.stream = _AsyncBody(answer.stream)
        return answer


class _Models:
    def __init__(self, settings: _http.Settings) -> None:
        self._settings = settings

    def _client(self) -> Any:
        raise NotImplementedError

    def _middleware(self) -> Any:
        raise NotImplementedError

    def _key(self) -> _http.Credential:
        if self._settings.key is None:
            raise ValueError("a call to a model needs a key, and this client has none")
        return self._settings.key

    def openai(self) -> OpenAIOptions:
        """What `OpenAI(...)` takes, or `AsyncOpenAI(...)` from an `AsyncOdin`: `OpenAI(**odin.huginn.openai())`."""
        self._key()
        _needs("openai")
        return cast(OpenAIOptions, Masked({
            "base_url": self._settings.base + "/huginn/v1", "api_key": "added-by-odin", "http_client": self._client(),
        }))

    def anthropic(self) -> AnthropicOptions:
        """What `Anthropic(...)` takes, or `AsyncAnthropic(...)` from an `AsyncOdin`. Its library makes the
        connections and holds the key."""
        key = self._key()
        _needs("anthropic")
        user = {} if self._settings.user is None else {"odin-user": self._settings.user}
        return cast(AnthropicOptions, Masked({
            "base_url": self._settings.base + "/huginn", "api_key": key._value, "default_headers": user,
            "middleware": [self._middleware()],
        }))

    def headers(self, *, tags: Mapping[str, str] | None = None, no_cache: bool = False,
                trace: Literal["facts", "off"] | None = None) -> dict[str, str]:
        """Headers for one call, for the vendor's `extra_headers`. `trace` lowers what is kept of the call."""
        found: dict[str, str] = {}
        for name, value in (tags or {}).items():
            good = isinstance(value, str) and len(value) <= LONGEST_TAG and _http.HEADER_VALUE.fullmatch(value)
            if not _record.PAIR.fullmatch(name) or not good or len(found) == MOST_TAGS:
                raise ValueError("a tag has a name of 1 to 32 of a-z0-9_ and a value of at most 64 characters, and a call has 8")
            found["odin-tag-" + name] = value
        if no_cache:
            found["odin-cache"] = "no-store"
        if trace is not None:
            found["odin-trace"] = trace
        return found

    def _joined(self, request: Any) -> Any:
        """The request of Anthropic's library with the headers of the present block. It has a `path` behind
        `base_url`, `headers`, and `copy(headers=...)`."""
        given = {str(name).lower(): str(value) for name, value in request.headers.items()}
        more = trace_headers(self._settings, "/huginn" + str(request.path), given,
                             lambda: getattr(getattr(request, "options", None), "json_data", None))
        if not more:
            return request
        # Without the same name in other letters, which would be sent twice.
        kept = {name: value for name, value in request.headers.items() if str(name).lower() not in more}
        return request.copy(headers={**kept, **more})


class OwnUsage:
    def __init__(self, http: _http.Transport) -> None:
        self._http = http

    def me(self, *, from_: str | None = None, to: str | None = None, tz: str | None = None,
           group_by: str | None = None) -> huginn.GetMyUsageAnswer:
        """What the caller used today and this month, with the ceilings that hold for it: the user of the client
        (`for_user`), or that of the key. With `from_`, `to` or `group_by` also rows."""
        return huginn.getMyUsage(self._http, from_=from_, to=to, tz=tz, group_by=group_by)


class AsyncOwnUsage:
    def __init__(self, http: _http.AsyncTransport) -> None:
        self._http = http

    async def me(self, *, from_: str | None = None, to: str | None = None, tz: str | None = None,
                 group_by: str | None = None) -> huginn.GetMyUsageAnswer:
        """The async form of `usage.me`."""
        return await huginn.getMyUsage_async(self._http, from_=from_, to=to, tz=tz, group_by=group_by)


class Huginn(_Models):
    """`odin.huginn` of a blocking client."""

    def __init__(self, settings: _http.Settings, connections: httpx.BaseTransport) -> None:
        super().__init__(settings)
        self._connections = connections
        #: What the caller used.
        self.usage = OwnUsage(_http.Transport(settings, connections))

    def _client(self) -> Any:
        return httpx.Client(transport=Models(self._settings, self._connections), trust_env=False)

    def _middleware(self) -> Any:
        def odin(request: Any, call_next: Callable[[Any], Any]) -> Any:
            return call_next(self._joined(request))

        return odin


class AsyncHuginn(_Models):
    """`odin.huginn` of an async client."""

    def __init__(self, settings: _http.Settings, connections: httpx.AsyncBaseTransport) -> None:
        super().__init__(settings)
        self._connections = connections
        #: What the caller used.
        self.usage = AsyncOwnUsage(_http.AsyncTransport(settings, connections))

    def _client(self) -> Any:
        return httpx.AsyncClient(transport=AsyncModels(self._settings, self._connections), trust_env=False)

    def _middleware(self) -> Any:
        async def odin(request: Any, call_next: Callable[[Any], Awaitable[Any]]) -> Any:
            return await call_next(self._joined(request))

        return odin
