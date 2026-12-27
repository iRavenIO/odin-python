"""`space.collection`: items with a vector, a text and tags, found by the nearest vector."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Literal, TypeVar, cast

from .._errors import OdinError
from .._http import AsyncTransport, Transport
from .._secret import Hidden, Masked
from ..raw import muninn
from ._files import checked, named

T = TypeVar("T")
Distance = Literal["cosine", "dot", "l2"]
Tags = Mapping[str, str | float | bool]
Found = list[muninn.ItemsFoundItemsItem]


def _id(answer: muninn.CollectionList, path: str) -> str:
    """The routes for the items know a collection by its id alone. A damaged one is listed without."""
    for one in answer["collections"]:
        if one["path"] == path and "id" in one:
            return str(cast(muninn.Collection, one)["id"])
    raise OdinError("no such collection", code="file_not_found", status=404)


def _new(path: str, dimension: int, distance: Distance) -> muninn.CollectionCreate:
    return {"path": checked(path), "dimension": dimension, "distance": distance}


def _items(items: Hidden) -> muninn.ItemsPut:
    return cast(muninn.ItemsPut, Masked[Any](items=list(items.value)))


def _query(vector: Hidden, k: int, filter: Hidden) -> muninn.ItemsQuery:
    body = Masked[Any](vector=list(vector.value), k=k)
    if filter.value is not None:
        body["filter"] = dict(filter.value)
    return cast(muninn.ItemsQuery, body)


def _which(ids: Hidden, filter: Hidden) -> muninn.ItemsDelete:
    if (ids.value is None) == (filter.value is None):
        raise ValueError("say which items: by ids, or by a filter")
    if isinstance(ids.value, str):
        raise TypeError("ids is a list")
    if ids.value is not None:
        return cast(muninn.ItemsDelete, Masked[Any](ids=list(ids.value)))
    return cast(muninn.ItemsDelete, Masked[Any](filter=dict(filter.value)))


class _Known:
    _id: str | None = None

    def _failed(self, error: OdinError) -> None:
        """A collection that is gone may be made again under its path, with another id."""
        if error.code == "file_not_found":
            self._id = None


class Collection(_Known):
    """One collection of a space, by its path. Its id is asked for at the first use."""

    def __init__(self, http: Transport, space: str, path: str) -> None:
        self._http = http
        self._space = space
        self._path = path

    def _with_id(self, call: Callable[[str], T]) -> T:
        checked(self._path)
        known = self._id  # another thread may forget it meanwhile
        if known is None:
            known = self._id = _id(muninn.listSpaceCollections(self._http, space=self._space), self._path)
        try:
            return call(known)
        except OdinError as error:
            self._failed(error)
            raise

    def create(self, dimension: int, *, distance: Distance = "cosine") -> muninn.Collection:
        """Make the collection. Each of its vectors has `dimension` numbers."""
        made = muninn.createSpaceCollection(self._http, space=self._space, body=_new(self._path, dimension, distance))
        self._id = made["id"]
        return made

    def info(self) -> muninn.Collection:
        """What the collection is: its dimension, its distance and its size."""
        return self._with_id(lambda id: muninn.getSpaceCollection(self._http, space=self._space, collection=id))

    def upsert(self, items: Sequence[muninn.ItemsPutItemsItem]) -> muninn.CreateSpaceCollectionItemAnswer:
        """Put items in. One with an id that is there already is replaced. You make the vectors, for example with an
        embeddings call to Huginn."""
        body = _items(Hidden(items))
        del items
        return self._with_id(lambda id: muninn.createSpaceCollectionItem(self._http, space=self._space, collection=id, body=body))

    def query(self, vector: Sequence[float], *, k: int = 10, filter: Tags | None = None) -> Found:
        """The `k` items nearest to a vector, the nearest first. With a `filter` only items that have these tags."""
        body = _query(Hidden(vector), k, Hidden(filter))
        del vector, filter
        return self._with_id(lambda id: muninn.querySpaceCollection(self._http, space=self._space, collection=id, body=body))["items"]

    def delete_items(self, *, ids: Sequence[str] | None = None, filter: Tags | None = None) -> muninn.DeleteSpaceCollectionItemsAnswer:
        """Delete items by their ids, or all that have the tags of a `filter`."""
        body = _which(Hidden(ids), Hidden(filter))
        del ids, filter
        return self._with_id(lambda id: muninn.deleteSpaceCollectionItems(self._http, space=self._space, collection=id, body=body))

    def delete(self) -> int:
        """Delete the collection with all its items. Gives the number of the commit."""
        self._id = None
        return muninn.deleteSpaceCollection(self._http, space=self._space, collection=named(self._path))["commit"]


class AsyncCollection(_Known):
    """The async form of `Collection`."""

    def __init__(self, http: AsyncTransport, space: str, path: str) -> None:
        self._http = http
        self._space = space
        self._path = path

    async def _with_id(self, call: Callable[[str], Awaitable[T]]) -> T:
        checked(self._path)
        known = self._id
        if known is None:
            known = self._id = _id(await muninn.listSpaceCollections_async(self._http, space=self._space), self._path)
        try:
            return await call(known)
        except OdinError as error:
            self._failed(error)
            raise

    async def create(self, dimension: int, *, distance: Distance = "cosine") -> muninn.Collection:
        """The async form of `Collection.create`."""
        made = await muninn.createSpaceCollection_async(self._http, space=self._space, body=_new(self._path, dimension, distance))
        self._id = made["id"]
        return made

    async def info(self) -> muninn.Collection:
        """The async form of `Collection.info`."""
        return await self._with_id(lambda id: muninn.getSpaceCollection_async(self._http, space=self._space, collection=id))

    async def upsert(self, items: Sequence[muninn.ItemsPutItemsItem]) -> muninn.CreateSpaceCollectionItemAnswer:
        """The async form of `Collection.upsert`."""
        body = _items(Hidden(items))
        del items
        return await self._with_id(lambda id: muninn.createSpaceCollectionItem_async(self._http, space=self._space, collection=id, body=body))

    async def query(self, vector: Sequence[float], *, k: int = 10, filter: Tags | None = None) -> Found:
        """The async form of `Collection.query`."""
        body = _query(Hidden(vector), k, Hidden(filter))
        del vector, filter
        found = await self._with_id(lambda id: muninn.querySpaceCollection_async(self._http, space=self._space, collection=id, body=body))
        return found["items"]

    async def delete_items(self, *, ids: Sequence[str] | None = None, filter: Tags | None = None) -> muninn.DeleteSpaceCollectionItemsAnswer:
        """The async form of `Collection.delete_items`."""
        body = _which(Hidden(ids), Hidden(filter))
        del ids, filter
        return await self._with_id(lambda id: muninn.deleteSpaceCollectionItems_async(self._http, space=self._space, collection=id, body=body))

    async def delete(self) -> int:
        """The async form of `Collection.delete`."""
        self._id = None
        return (await muninn.deleteSpaceCollection_async(self._http, space=self._space, collection=named(self._path)))["commit"]
