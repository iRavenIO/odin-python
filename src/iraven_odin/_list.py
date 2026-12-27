"""Lists that come in pages."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping
from typing import Any, TypeVar

from ._errors import OdinError

P = TypeVar("P", bound=Mapping[str, Any])
T = TypeVar("T")


def _next(page: Mapping[str, Any], seen: set[str]) -> str | None:
    # The lists of Muninn call it `next_after`: it is the path after which the next page begins.
    cursor: str | None = page.get("next_cursor") or page.get("next_after") or None
    if cursor in seen:
        # Going on would never end.
        raise OdinError("the list gave the same cursor twice", details={"reason": "repeated_cursor"})
    if cursor is not None:
        seen.add(cursor)
    return cursor


def paginate(page: Callable[[str | None], P], items: Callable[[P], Iterable[T]]) -> Iterator[T]:
    """Every item of a list, page after page, each page asked for when it is needed.

    `page` gets one page after a cursor; `items` takes the items out of it:

        paginate(lambda c: saga.listTraces(odin.http, cursor=c), lambda p: p["traces"])
    """
    cursor: str | None = None
    seen: set[str] = set()
    while True:
        answer = page(cursor)
        yield from items(answer)
        cursor = _next(answer, seen)
        if cursor is None:
            return


async def paginate_async(
    page: Callable[[str | None], Awaitable[P]], items: Callable[[P], Iterable[T]]
) -> AsyncIterator[T]:
    """The async form of `paginate`."""
    cursor: str | None = None
    seen: set[str] = set()
    while True:
        answer = await page(cursor)
        for item in items(answer):
            yield item
        cursor = _next(answer, seen)
        if cursor is None:
            return
