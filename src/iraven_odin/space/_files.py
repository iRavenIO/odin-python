"""`space.files`: read, write and change files by their path."""

from __future__ import annotations

import asyncio
import hashlib
import re
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass, field
from typing import TypedDict, Any, Literal, cast

from .._errors import OdinError
from .._http import AsyncTransport, Heard, Transport
from .._list import paginate, paginate_async
from .._secret import Hidden
from ..raw import muninn
from ._local import LocalFile, LocalPath, Target, whole

AGAIN = 5  # how often an update begins again after a conflict

FileKind = Literal["note", "table", "vectors", "text", "blob"]
Versions = list[muninn.VersionListVersionsItem]


class Updated(TypedDict, total=False):
    """What an update wrote."""

    commit: int
    file: muninn.File


@dataclass(frozen=True)
class FileVersion:
    """Which version of a file was read. `version` is the `base` of a write that builds on it."""

    id: str
    version: int
    sha256: str


@dataclass(frozen=True)
class FileContent(FileVersion):
    """A file that was read. A print of it does not show the content."""

    data: bytes = field(repr=False)

    @property
    def text(self) -> str:
        """The content as text. A `ValueError` when it is not UTF-8."""
        try:
            return self.data.decode()
        except UnicodeDecodeError:
            pass  # that error holds the content
        raise ValueError("the file is not a text in UTF-8")


def checked(path: str) -> str:
    """The path, when it is a text that can be sent. Its rules are the server's."""
    if isinstance(path, str) and path:
        try:
            path.encode()
        except UnicodeEncodeError:
            pass  # that error holds the path
        else:
            return path
    raise ValueError("not a path of a file")


def named(path: str) -> str:
    """How a request names a file by its path. `raw` encodes it whole, so that no part of it is a part of the address."""
    return "path:" + checked(path)


def _bytes(content: Hidden) -> bytes:
    """The bytes to send, in a container that no traceback shows. `raw` takes it for bytes."""
    value, bad = content.value, False
    if isinstance(value, str):
        try:
            value = value.encode()
        except UnicodeEncodeError:
            bad = True
        if bad:
            del value
            raise ValueError("the text holds half a character, which UTF-8 does not have")
    elif not isinstance(value, (bytes, bytearray, memoryview)):
        raise TypeError(f"the content of a file is text or bytes, not {type(value).__name__}")
    return cast(bytes, Hidden(bytes(value)))


def _version(heard: Heard) -> FileVersion:
    """Which version comes, and the checksum it must have."""
    whole(heard.status)
    version = heard.headers.get("odin-version", "")
    if not re.fullmatch(r"[0-9]{1,18}", version):
        raise OdinError(f"HTTP {heard.status} with a file but not its version", status=heard.status)
    checksum = re.fullmatch(r'(?:W/)?"([0-9a-f]{64})"', heard.headers.get("etag", ""))
    if checksum is None:
        raise OdinError(f"HTTP {heard.status} with a file but not its checksum", status=heard.status)
    return FileVersion(heard.headers.get("odin-file-id", ""), int(version), checksum[1])


def _content(heard: Heard, data: Hidden) -> FileContent:
    found = _version(heard)
    _agree(found, hashlib.sha256(data.value).hexdigest())
    return FileContent(found.id, found.version, found.sha256, data.value)


def _agree(found: FileVersion, checksum: str) -> None:
    if checksum != found.sha256:
        raise OdinError("the bytes of the file do not agree with its checksum", status=200)


def _sum(content: object) -> str:
    while isinstance(content, Hidden):
        content = content.value
    return hashlib.sha256(cast(bytes, content)).hexdigest()


def _changed(change: Callable[[str], str], old: FileContent) -> bytes:
    new = Hidden(change(old.text))
    if not isinstance(new.value, str):
        raise TypeError("the function of an update gives back the new text")
    return _bytes(new)


def _last(error: OdinError, tried: int) -> bool:
    """Whether an update ends with this error."""
    return tried == AGAIN or (error.status, error.code) != (409, "version_conflict")


def _filter(prefix: str | None, kind: FileKind | None, trash: bool) -> dict[str, Any]:
    return {"prefix": prefix, "kind": kind, "trash": "1" if trash else None}


def _restored(base: int, version: int | None) -> muninn.RestoreSpaceFileBody:
    return {"base": base} if version is None else {"base": base, "version": version}


class Files:
    """The files of a space. A path is one like `notes/today.md`, and never leads out of the space."""

    def __init__(self, http: Transport, space: str) -> None:
        self._http = http
        self._space = space

    def read(self, path: str, *, version: int | None = None) -> FileContent:
        """The content of a file, and which version it is. A large file is for `download`: this one holds at most
        `max_answer_bytes` of the client."""
        heard = Heard()
        data = Hidden(muninn.getSpaceFile(self._http._with(heard=heard), space=self._space, file=named(path), version=version))
        return _content(heard, data)

    def write(self, path: str, content: str | bytes, *, base: int, media_type: str | None = None) -> muninn.FileWritten:
        """Write a whole file. `base` is the version that was read before, or 0 for a new file. When the file has
        another version by now, the error is a `version_conflict` and nothing is written."""
        hidden = Hidden(content)
        del content
        return muninn.putSpaceFile(self._http, space=self._space, file=named(path), odin_base=base, body=_bytes(hidden),
                                   content_type=media_type)

    def update(self, path: str, change: Callable[[str], str]) -> Updated:
        """Read a text file, and write what `change` makes of it. When somebody else wrote it meanwhile, the newest
        version is read and `change` runs again, up to five times. So `change` must do nothing but give the new text.
        It is written only when the server answers this write itself with yes."""
        for tried in range(AGAIN + 1):
            old = self.read(path)
            body = Hidden(_changed(change, old))
            try:
                return cast(Updated, muninn.putSpaceFile(self._http, space=self._space, file=named(path), odin_base=old.version,
                                                         body=cast(bytes, body)))
            except OdinError as error:
                if _last(error, tried):
                    raise
        raise AssertionError("the last try returns or raises")

    def upload(self, path: str, local: LocalPath, *, base: int, media_type: str | None = None) -> muninn.FileWritten:
        """Write a file from the disk, of any size: it is sent piece by piece and never held whole. The time limit of
        the client counts for all of it: `odin.with_timeout(600)` gives more."""
        body = cast(bytes, LocalFile(local))
        return muninn.putSpaceFile(self._http, space=self._space, file=named(path), odin_base=base, body=body, content_type=media_type)

    def download(self, path: str, local: LocalPath, *, version: int | None = None) -> FileVersion:
        """Read a file of any size onto the disk, at the place `local`. What was there before is replaced only when the
        whole file has come and agrees with its checksum. Only the user of this program may read the new file."""
        file, target, heard = named(path), Target(local), Heard()
        stream = muninn.getSpaceFile_stream(self._http._with(heard=heard), space=self._space, file=file, version=version)
        with stream:
            found = _version(heard)
            with target:
                for piece in stream:
                    target.write(piece)
                _agree(found, target.checksum())
                target.keep()
        return found

    def list(self, *, prefix: str | None = None, kind: FileKind | None = None, trash: bool = False) -> Iterator[muninn.File]:
        """The files in the order of their paths, each page asked for when it is needed. With `trash` those in the trash."""
        chosen = _filter(prefix, kind, trash)
        return paginate(lambda after: muninn.listSpaceFiles(self._http, space=self._space, after=after, **chosen), lambda page: page["files"])

    def versions(self, path: str) -> Versions:
        """The versions of a file that are kept."""
        return muninn.listSpaceFileVersions(self._http, space=self._space, file=named(path))["versions"]

    def move(self, path: str, to: str, *, base: int) -> muninn.FileWritten:
        """Give a file another path. `base` is its newest version, as for `write`."""
        return muninn.moveSpaceFile(self._http, space=self._space, file=named(path), body={"path": checked(to), "base": base})

    def restore(self, path: str, *, base: int, version: int | None = None) -> muninn.FileWritten:
        """Take a file out of the trash, or make an older `version` the newest."""
        return muninn.restoreSpaceFile(self._http, space=self._space, file=named(path), body=_restored(base, version))

    def delete(self, path: str, *, base: int, purge: bool = False) -> int:
        """Put a file into the trash. With `purge` it is gone for good, with every version. Gives the number of the commit."""
        return muninn.deleteSpaceFile(self._http, space=self._space, file=named(path), odin_base=base, purge="true" if purge else None)["commit"]


class AsyncFiles:
    """The async form of `Files`."""

    def __init__(self, http: AsyncTransport, space: str) -> None:
        self._http = http
        self._space = space

    async def read(self, path: str, *, version: int | None = None) -> FileContent:
        """The async form of `Files.read`."""
        heard = Heard()
        data = Hidden(await muninn.getSpaceFile_async(self._http._with(heard=heard), space=self._space, file=named(path), version=version))
        return _content(heard, data)

    async def write(self, path: str, content: str | bytes, *, base: int, media_type: str | None = None) -> muninn.FileWritten:
        """The async form of `Files.write`."""
        hidden = Hidden(content)
        del content
        return await muninn.putSpaceFile_async(self._http, space=self._space, file=named(path), odin_base=base, body=_bytes(hidden),
                                               content_type=media_type)

    async def update(self, path: str, change: Callable[[str], str]) -> Updated:
        """The async form of `Files.update`. `change` is an ordinary function."""
        for tried in range(AGAIN + 1):
            old = await self.read(path)
            body = Hidden(_changed(change, old))
            try:
                return cast(Updated, await muninn.putSpaceFile_async(self._http, space=self._space, file=named(path),
                                                                     odin_base=old.version, body=cast(bytes, body)))
            except OdinError as error:
                if _last(error, tried):
                    raise
        raise AssertionError("the last try returns or raises")

    async def upload(self, path: str, local: LocalPath, *, base: int, media_type: str | None = None) -> muninn.FileWritten:
        """The async form of `Files.upload`. The disk is read in another thread."""
        body = cast(bytes, LocalFile(local))
        return await muninn.putSpaceFile_async(self._http, space=self._space, file=named(path), odin_base=base, body=body,
                                               content_type=media_type)

    async def download(self, path: str, local: LocalPath, *, version: int | None = None) -> FileVersion:
        """The async form of `Files.download`. The disk is written in another thread."""
        file, target, heard = named(path), Target(local), Heard()
        stream = await muninn.getSpaceFile_stream_async(self._http._with(heard=heard), space=self._space, file=file, version=version)
        async with stream:
            found = _version(heard)
            with target:
                async for piece in stream:
                    await asyncio.to_thread(target.write, piece)
                _agree(found, target.checksum())
                target.keep()
        return found

    def list(self, *, prefix: str | None = None, kind: FileKind | None = None, trash: bool = False) -> AsyncIterator[muninn.File]:
        """The async form of `Files.list`, for `async for`."""
        chosen = _filter(prefix, kind, trash)
        return paginate_async(lambda after: muninn.listSpaceFiles_async(self._http, space=self._space, after=after, **chosen),
                              lambda page: page["files"])

    async def versions(self, path: str) -> Versions:
        """The async form of `Files.versions`."""
        return (await muninn.listSpaceFileVersions_async(self._http, space=self._space, file=named(path)))["versions"]

    async def move(self, path: str, to: str, *, base: int) -> muninn.FileWritten:
        """The async form of `Files.move`."""
        return await muninn.moveSpaceFile_async(self._http, space=self._space, file=named(path), body={"path": checked(to), "base": base})

    async def restore(self, path: str, *, base: int, version: int | None = None) -> muninn.FileWritten:
        """The async form of `Files.restore`."""
        return await muninn.restoreSpaceFile_async(self._http, space=self._space, file=named(path), body=_restored(base, version))

    async def delete(self, path: str, *, base: int, purge: bool = False) -> int:
        """The async form of `Files.delete`."""
        return (await muninn.deleteSpaceFile_async(self._http, space=self._space, file=named(path), odin_base=base,
                                                   purge="true" if purge else None))["commit"]


__all__ = ["AsyncFiles", "FileContent", "FileKind", "FileVersion", "Files", "checked", "named"]
