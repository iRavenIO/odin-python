"""`odin.space()`: the data of one user, or a space that several share."""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator, Iterator
from typing import Any

from .. import _http
from .._errors import OdinError
from .._http import AsyncTransport, Heard, Transport
from ..raw import muninn
from ._collection import AsyncCollection, Collection
from ._files import AsyncFiles, Files
from ._local import LocalPath, Target, whole
from ._memory import AsyncMemory, Memory
from ._table import AsyncTable, Table

WAIT = 30  # seconds, how long the server holds a question for changes
LIMIT = 60  # seconds for such a call
LONGEST_PAUSE = 30
# What passes by itself: the server restarts, or has much to do.
PASSING = (429, 502, 503, 504)
BROKEN = ("not_connected", "timeout", "incomplete")

Collections = list[muninn.Collection | muninn.DamagedCollection]


class _Following:
    """Where a reader of the changes stands, and how long it waits before it asks again."""

    def __init__(self, after: int) -> None:
        self.after = after
        self.pause = 1.0
        self.asked = 0.0
        self.answered = False

    def settings(self) -> dict[str, Any]:
        """Until the first answer the ordinary tries hold. After it this class decides."""
        self.asked = _http._now()
        return {"timeout": LIMIT, **({"again": 0} if self.answered else {})}

    def took(self, page: muninn.Changes) -> float:
        """The seconds to wait before the next question."""
        self.answered, self.pause = True, 1.0
        for commit in page["commits"]:
            if commit["number"] <= self.after:
                # Going on would give the same commits for ever.
                raise OdinError("the changes do not go forward", details={"reason": "repeated_cursor"})
            self.after = commit["number"]
        # A server that has nothing holds the question. One that answers "nothing" at once is about to stop.
        return 0.0 if page["commits"] or _http._now() - self.asked >= 1 else 1.0

    def failed(self, error: OdinError) -> float:
        """The seconds to wait before the next question, or the error."""
        passing = error.status in PASSING or (error.status == 0 and error.details.get("reason") in BROKEN)
        if not self.answered or not passing:
            raise error
        wait, self.pause = self.pause, min(self.pause * 2, LONGEST_PAUSE)
        return max(wait, error.details.get("retry_after", 0))


def _head(heard: Heard) -> int:
    whole(heard.status)
    head = heard.headers.get("odin-head", "")
    if not re.fullmatch(r"[0-9]{1,18}", head):
        raise OdinError(f"HTTP {heard.status} with an export but not its commit", status=heard.status)
    return int(head)


class Space:
    """The files, tables, collections and memory of one space."""

    def __init__(self, http: Transport, id: str) -> None:
        self._http = http
        self._id = id
        #: Read, write and change files.
        self.files = Files(http, id)
        #: Remember, recall and forget.
        self.memory = Memory(http, id)

    def info(self) -> muninn.SpaceNumbers:
        """How much the space holds, and how much it may hold."""
        return muninn.getSpace(self._http, space=self._id)

    def table(self, path: str) -> Table:
        """A table file, by its path. This asks nothing yet."""
        return Table(self._http, self._id, path)

    def collection(self, path: str) -> Collection:
        """A collection of vectors, by its path. This asks nothing yet."""
        return Collection(self._http, self._id, path)

    def collections(self) -> Collections:
        """The collections of the space. A damaged one has `damaged` and no id: it can only be deleted."""
        return muninn.listSpaceCollections(self._http, space=self._id)["collections"]

    def changes(self, *, after: int) -> Iterator[muninn.ChangesCommitsItem]:
        """The commits after the number `after`, and then each new one when it comes. It does not end by itself: leave
        the loop. Keep the `number` of the last commit you dealt with, and begin there the next time. `0` begins at the
        oldest that the server still has.

        When the connection breaks or the server restarts, it asks again after 1 second, then 2, up to 30. An error
        before the first answer and a refusal end it. With `changes_gone` (410) the server no longer has the commits
        after yours: read the files anew."""
        at = _Following(after)
        while True:
            try:
                page = muninn.listSpaceChanges(self._http._with(**at.settings()), space=self._id, after=at.after, wait=WAIT)
            except OdinError as error:
                pause = at.failed(error)
            else:
                pause = at.took(page)
                yield from page["commits"]
            if pause:
                _http._sleep(pause)

    def export(self, local: LocalPath) -> int:
        """Write the whole space into one archive (`.tar.gz`) on the disk, at the place `local`. What was there before
        is replaced only when all of it has come. The archive is not unpacked. Gives the number of the commit it shows."""
        target, heard = Target(local), Heard()
        with muninn.getSpaceExport_stream(self._http._with(heard=heard), space=self._id) as stream:
            head = _head(heard)
            with target:
                for piece in stream:
                    target.write(piece)
                target.keep()
        return head


class AsyncSpace:
    """The async form of `Space`."""

    def __init__(self, http: AsyncTransport, id: str) -> None:
        self._http = http
        self._id = id
        #: Read, write and change files.
        self.files = AsyncFiles(http, id)
        #: Remember, recall and forget.
        self.memory = AsyncMemory(http, id)

    async def info(self) -> muninn.SpaceNumbers:
        """The async form of `Space.info`."""
        return await muninn.getSpace_async(self._http, space=self._id)

    def table(self, path: str) -> AsyncTable:
        """A table file, by its path. This asks nothing yet."""
        return AsyncTable(self._http, self._id, path)

    def collection(self, path: str) -> AsyncCollection:
        """A collection of vectors, by its path. This asks nothing yet."""
        return AsyncCollection(self._http, self._id, path)

    async def collections(self) -> Collections:
        """The async form of `Space.collections`."""
        return (await muninn.listSpaceCollections_async(self._http, space=self._id))["collections"]

    async def changes(self, *, after: int) -> AsyncIterator[muninn.ChangesCommitsItem]:
        """The async form of `Space.changes`, for `async for`."""
        at = _Following(after)
        while True:
            try:
                page = await muninn.listSpaceChanges_async(self._http._with(**at.settings()), space=self._id, after=at.after, wait=WAIT)
            except OdinError as error:
                pause = at.failed(error)
            else:
                pause = at.took(page)
                for commit in page["commits"]:
                    yield commit
            if pause:
                await _http._sleep_async(pause)

    async def export(self, local: LocalPath) -> int:
        """The async form of `Space.export`. The disk is written in another thread."""
        target, heard = Target(local), Heard()
        async with await muninn.getSpaceExport_stream_async(self._http._with(heard=heard), space=self._id) as stream:
            head = _head(heard)
            with target:
                async for piece in stream:
                    await asyncio.to_thread(target.write, piece)
                target.keep()
        return head


def space_id(id: str) -> str:
    if not isinstance(id, str) or not _http.VISIBLE.fullmatch(id) or id in (".", ".."):
        raise ValueError("not the id of a space")
    return id
