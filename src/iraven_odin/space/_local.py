"""Files on this machine: one that is sent piece by piece, and one that is made whole or not at all."""

from __future__ import annotations

import asyncio
import hashlib
import os
import stat
import tempfile
from collections.abc import AsyncIterator, Iterator
from types import TracebackType
from typing import BinaryIO

from .._errors import OdinError
from .._http import Upload

LocalPath = str | os.PathLike[str]
PIECE = 1 << 18


def whole(status: int) -> None:
    """Nothing here asks for a part. An answer with one (206) is not the file."""
    if status != 200:
        raise OdinError(f"HTTP {status} is not an answer with the whole file", status=status)


class LocalFile(Upload):
    """The bytes a regular file has now. Each try reads them again from the beginning, and nothing holds them all."""

    def __init__(self, path: LocalPath) -> None:
        self._path = os.fspath(path)
        found = os.stat(self._path)
        if not stat.S_ISREG(found.st_mode):  # a device or a pipe may have no end
            raise ValueError("not a regular file")
        self.size = found.st_size

    def _open(self) -> BinaryIO:
        return open(self._path, "rb")

    def _read(self, file: BinaryIO, left: int) -> bytes:
        piece = file.read(min(left, PIECE))
        if not piece:
            # The server was told a length. It never takes a part for the whole.
            raise OSError("the file became shorter while it was sent")
        return piece

    def __iter__(self) -> Iterator[bytes]:
        with self._open() as file:
            left = self.size
            while left:
                piece = self._read(file, left)
                left -= len(piece)
                yield piece

    async def __aiter__(self) -> AsyncIterator[bytes]:
        file = await asyncio.to_thread(self._open)
        try:
            left = self.size
            while left:
                piece = await asyncio.to_thread(self._read, file, left)
                left -= len(piece)
                yield piece
        finally:
            file.close()


class Target:
    """The place the caller named. What is written goes into a new file beside it, which takes the place only when it
    is whole: a transfer that breaks changes nothing. The folder is the one the system finds, also behind links and
    `..`. A link at the place itself is replaced, not followed, and a device or a pipe is refused. Nothing that a server
    says has a part in the name."""

    def __init__(self, path: LocalPath) -> None:
        folder, name = os.path.split(os.fspath(path))
        if os.path.isdir(path):
            raise IsADirectoryError("the place for the file is a folder: name the file")
        if not os.path.isdir(folder or "."):
            raise FileNotFoundError("the folder for the file does not exist")
        self._path = os.path.join(os.path.realpath(folder), name)
        self._look()
        self._checksum = hashlib.sha256()
        self._whole = False

    def _look(self) -> None:
        try:
            mode = os.lstat(self._path).st_mode
        except FileNotFoundError:
            return
        if not stat.S_ISREG(mode) and not stat.S_ISLNK(mode):
            raise ValueError("not a regular file")

    def __enter__(self) -> Target:
        # Only the user of this program may read it.
        number, self._beside = tempfile.mkstemp(prefix=".odin-", dir=os.path.dirname(self._path))
        self._file = os.fdopen(number, "wb")
        return self

    def write(self, piece: bytes) -> None:
        self._file.write(piece)
        self._file.flush()
        self._checksum.update(piece)

    def checksum(self) -> str:
        """The SHA-256 of what was written."""
        return self._checksum.hexdigest()

    def keep(self) -> None:
        """All of it has come."""
        self._whole = True

    def __exit__(self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None) -> None:
        try:
            self._file.close()
            if self._whole:
                self._look()  # again: the transfer may have taken an hour
                os.replace(self._beside, self._path)
        except BaseException:
            self._whole = False
            raise
        finally:
            if not self._whole:
                os.unlink(self._beside)
