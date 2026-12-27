"""The memory of a space: what was asked to be remembered, found again by its meaning and its words."""

from __future__ import annotations

from typing import cast

from .._http import AsyncTransport, Transport
from .._secret import Hidden
from ..raw import muninn


def _new(text: str, kind: str | None, subject: str | None, tags: list[str] | None, source: str | None,
         expires: str | None) -> muninn.MemoryNew:
    body: muninn.MemoryNew = {"text": text}
    if kind is not None:
        body["kind"] = kind
    if subject is not None:
        body["subject"] = subject
    if tags is not None:
        body["tags"] = tags
    if source is not None:
        body["source"] = source
    if expires is not None:
        body["expires"] = expires
    return body


def _asked(q: str, k: int | None, kinds: list[str] | None, subject: str | None, tags: list[str] | None,
           since: str | None) -> muninn.MemoryRecall:
    body: muninn.MemoryRecall = {"q": q}
    if k is not None:
        body["k"] = k
    if kinds is not None:
        body["kinds"] = kinds
    if subject is not None:
        body["subject"] = subject
    if tags is not None:
        body["tags"] = tags
    if since is not None:
        body["since"] = since
    return body


class Memory:
    """The memory of one space."""

    def __init__(self, http: Transport, id: str) -> None:
        self._http = http
        self._id = id

    def remember(self, text: str, *, kind: str | None = None, subject: str | None = None,
                 tags: list[str] | None = None, source: str | None = None, expires: str | None = None) -> muninn.MemoryItem:
        """Keep one thing. A lost answer does not make a second item."""
        body = Hidden(_new(text, kind, subject, tags, source, expires))
        del text, subject, tags, source
        return muninn.rememberSpaceMemory(self._http, space=self._id, body=cast(muninn.MemoryNew, body))

    def recall(self, q: str, *, k: int | None = None, kinds: list[str] | None = None, subject: str | None = None,
               tags: list[str] | None = None, since: str | None = None) -> list[muninn.MemoryFoundItemsItem]:
        """The items that fit the question, the best first."""
        body = Hidden(_asked(q, k, kinds, subject, tags, since))
        del q, kinds, subject, tags
        return muninn.recallSpaceMemory(self._http, space=self._id, body=cast(muninn.MemoryRecall, body))["items"]

    def forget(self, id: str) -> None:
        """Remove one item, with every version of it. This cannot be undone."""
        muninn.deleteSpaceMemory(self._http, space=self._id, id=id)


class AsyncMemory:
    """The async form of `Memory`."""

    def __init__(self, http: AsyncTransport, id: str) -> None:
        self._http = http
        self._id = id

    async def remember(self, text: str, *, kind: str | None = None, subject: str | None = None,
                       tags: list[str] | None = None, source: str | None = None,
                       expires: str | None = None) -> muninn.MemoryItem:
        """The async form of `Memory.remember`."""
        body = Hidden(_new(text, kind, subject, tags, source, expires))
        del text, subject, tags, source
        return await muninn.rememberSpaceMemory_async(self._http, space=self._id, body=cast(muninn.MemoryNew, body))

    async def recall(self, q: str, *, k: int | None = None, kinds: list[str] | None = None, subject: str | None = None,
                     tags: list[str] | None = None, since: str | None = None) -> list[muninn.MemoryFoundItemsItem]:
        """The async form of `Memory.recall`."""
        body = Hidden(_asked(q, k, kinds, subject, tags, since))
        del q, kinds, subject, tags
        return (await muninn.recallSpaceMemory_async(self._http, space=self._id, body=cast(muninn.MemoryRecall, body)))["items"]

    async def forget(self, id: str) -> None:
        """The async form of `Memory.forget`."""
        await muninn.deleteSpaceMemory_async(self._http, space=self._id, id=id)
