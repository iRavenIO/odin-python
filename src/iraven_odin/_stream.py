"""Answers that are read piece by piece. A broken one raises; it never looks like an end."""

from __future__ import annotations

import asyncio
import codecs
import re
from collections import deque
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any, Generic, Protocol, TypeVar

import httpx

from ._errors import unanswered
from ._fork import Known, dead, keep, known, usable
from ._net import why
from ._quiet import quiet
from ._secret import bare

T = TypeVar("T")
S = TypeVar("S", bound="_Reading[Any]")
LINE_END = re.compile(r"\r\n|\n|\r")


@dataclass(frozen=True)
class Event:
    """One server-sent event. A print of it does not show the data."""

    event: str
    data: str = field(repr=False)
    id: str = ""


class Decoder(Protocol[T]):
    def feed(self, data: bytes) -> list[T]: ...

    def too_large(self) -> bool: ...

    def whole(self) -> bool:
        """Whether the bytes so far may be the end."""
        ...


class Pieces:
    def too_large(self) -> bool:
        return False

    def feed(self, data: bytes) -> list[bytes]:
        return [data] if data else []

    def whole(self) -> bool:
        return True


class Events:
    """The event stream format of the HTML standard, but an event that is cut off is not dropped."""

    def __init__(self, largest: int) -> None:
        self._largest = largest
        self._size = 0  # of the lines of the event that has begun
        self._tail_size = 0  # of the line that has not ended
        self._over = False
        self._text = codecs.getincrementaldecoder("utf-8-sig")("replace")
        self._tail: list[str] = []  # a line that has not ended
        self._event = self._id = ""
        self._data: list[str] = []
        self._begun = False

    def feed(self, data: bytes) -> list[Event]:
        text = self._text.decode(data)
        if self._tail and self._tail[-1].endswith("\r"):
            # A line break may be cut in two, so the last "\r" waited for this piece.
            text = self._tail.pop() + text
            self._tail_size -= 1
        self._tail.append(text)
        self._tail_size += len(text.encode())
        if not LINE_END.search(text):
            return []
        *lines, rest = LINE_END.split("".join(self._tail))
        if text.endswith("\r"):
            rest = lines.pop() + "\r"
        self._tail = [rest] if rest else []
        self._tail_size = len(rest.encode())
        found: list[Event] = []
        for line in lines:
            self._line(line, found)
            if self.too_large():
                break
        return found

    def too_large(self) -> bool:
        self._over = self._over or self._size + self._tail_size > self._largest
        return self._over

    def _line(self, line: str, found: list[Event]) -> None:
        if not line:
            if self._data:
                found.append(Event(self._event or "message", "\n".join(self._data), self._id))
            self._event, self._data, self._begun, self._size = "", [], False, 0
            return
        if line.startswith(":"):
            return  # a comment
        self._size += len(line.encode()) + 1
        name, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if name == "event":
            self._event = value
        elif name == "data":
            self._data.append(value)
        elif name == "id" and "\0" not in value:
            self._id = value
        else:
            return  # `retry`, or a field the format does not know
        self._begun = True

    def whole(self) -> bool:
        if self._tail == ["\r"]:
            # The last line was empty and ended with "\r": the event before it is whole.
            return not self._data
        return not (self._begun or self._tail or self._text.getstate()[0])


def framed(response: httpx.Response) -> bool:
    """Whether the end of the answer can be told from a broken connection."""
    return (
        response.status_code == 204
        or "content-length" in response.headers
        or "transfer-encoding" in response.headers
    )


async def shut(response: httpx.Response) -> None:
    """Close an answer to the end, also when the task is cancelled meanwhile: a half closed one keeps its place."""
    closing = asyncio.ensure_future(response.aclose())
    try:
        await asyncio.shield(closing)
    except asyncio.CancelledError:
        await closing
        raise


class _Reading(Known, Generic[T]):
    _source: Any

    def __init__(
        self, response: httpx.Response, decoder: Decoder[T], timeout: float | None, largest: int = 0
    ) -> None:
        self._response = response
        self._decoder = decoder
        self._timeout = timeout
        self._largest = largest
        self._ready: deque[T] = deque()
        self._state = "open"  # then done, broken or closed
        self._reason = ""
        self._foreign = False
        known(self)

    def forked(self) -> None:
        """The answer belongs to the parent. Here it is broken, and closing it does nothing."""
        self._foreign = True
        if self._state != "closed":
            self._state, self._reason = "broken", "incomplete"
        self._ready = deque()
        keep(self._response, getattr(self, "_source", None))

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self._state}>"

    def _waiting(self) -> bool:
        """Whether more must be read before the next item is known. Raises when none can come."""
        usable(self)
        if self._ready:
            return False
        if self._state == "closed":
            raise ValueError("the stream is closed")
        if self._state == "broken":
            raise unanswered(self._reason, self._timeout, self._largest)
        return self._state == "open"

    def _take(self, piece: bytes) -> None:
        self._ready.extend(self._decoder.feed(piece))
        if self._decoder.too_large():
            self._state, self._reason = "broken", "event_too_large"

    def _ended(self) -> None:
        whole = framed(self._response) and self._decoder.whole()
        self._state, self._reason = ("done", "") if whole else ("broken", "incomplete")

    def _failed(self, error: httpx.RequestError) -> None:
        if self._state == "closed":
            return  # by another task or thread, while this one read
        self._state = "broken"
        self._reason = why(error) or ("timeout" if isinstance(error, httpx.TimeoutException) else "incomplete")


class _Blocking(_Reading[T]):
    def __init__(
        self, response: httpx.Response, decoder: Decoder[T], timeout: float | None, largest: int = 0
    ) -> None:
        super().__init__(response, decoder, timeout, largest)
        self._source = response.iter_bytes()

    def __iter__(self) -> Iterator[T]:
        return self

    def __next__(self) -> T:
        while self._waiting():
            self._read()
        if self._ready:
            return self._ready.popleft()
        raise StopIteration

    def _read(self) -> None:
        try:
            with quiet():
                piece = next(self._source, None)
        except httpx.RequestError as error:
            self._failed(error)
        except BaseException as error:
            self.close()
            raise bare(error)
        else:
            if piece is None:
                self._ended()
            else:
                self._take(piece)
        if self._state != "open":
            self._release()

    def _release(self) -> None:
        if self._foreign or dead(self):
            return
        with quiet():
            self._response.close()

    def close(self) -> None:
        """Give the connection back. What was not read is lost."""
        if self._state == "open" or self._ready:
            self._state = "closed"
            self._ready.clear()
        self._release()

    def __enter__(self: S) -> S:
        return self

    def __exit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        self.close()


class _Async(_Reading[T]):
    def __init__(
        self, response: httpx.Response, decoder: Decoder[T], timeout: float | None, largest: int = 0
    ) -> None:
        super().__init__(response, decoder, timeout, largest)
        self._source = response.aiter_bytes()

    def __aiter__(self) -> AsyncIterator[T]:
        return self

    async def __anext__(self) -> T:
        while self._waiting():
            await self._read()
        if self._ready:
            return self._ready.popleft()
        raise StopAsyncIteration

    async def _read(self) -> None:
        try:
            with quiet():
                piece = await self._source.__anext__()
        except StopAsyncIteration:
            self._ended()
        except httpx.RequestError as error:
            self._failed(error)
        except BaseException as error:
            await self.aclose()
            raise bare(error)
        else:
            self._take(piece)
        if self._state != "open":
            await self._release()

    async def _release(self) -> None:
        if self._foreign or dead(self):
            return
        with quiet():
            await shut(self._response)

    async def aclose(self) -> None:
        """Give the connection back. What was not read is lost."""
        if self._state == "open" or self._ready:
            self._state = "closed"
            self._ready.clear()
        await self._release()

    async def __aenter__(self: S) -> S:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        await self.aclose()


class EventStream(_Blocking[Event]):
    """Server-sent events. Use it in a `with` block, or close it."""


class ByteStream(_Blocking[bytes]):
    """The bytes of an answer, in pieces. Use it in a `with` block, or close it."""


class AsyncEventStream(_Async[Event]):
    """Server-sent events. Use it in an `async with` block, or close it with `aclose`."""


class AsyncByteStream(_Async[bytes]):
    """The bytes of an answer, in pieces. Use it in an `async with` block, or close it with `aclose`."""
