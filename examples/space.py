"""Files in the space of a user, in both forms. It needs ODIN_BASE_URL and ODIN_KEY, a key of that user."""

import asyncio

from iraven_odin import AsyncOdin, Odin


def blocking() -> None:
    with Odin() as odin:
        files = odin.space().files
        files.write("notes/today.md", "the first line\n", base=0)
        files.update("notes/today.md", lambda text: text + "one more line\n")
        for file in files.list(prefix="notes/"):
            print(file["path"])


async def asynchronous() -> None:
    async with AsyncOdin() as odin:
        files = odin.space().files
        print((await files.read("notes/today.md")).text)
        async for file in files.list(prefix="notes/"):
            print(file["path"])


blocking()
asyncio.run(asynchronous())
