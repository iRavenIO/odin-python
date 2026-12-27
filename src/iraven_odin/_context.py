"""Which block of a trace runs now, and which calls belong to it.

The place of a block is a context variable, so it follows a call through `await` and into a task that is begun
inside the block. A task or a process that outlives the block does not stay in it: only a block that is still
open, in the process that opened it, can have children by itself.
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Mapping
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ._http import Settings

# The routes that take the trace headers, behind the address of the installation. A test compares them with the
# description of Huginn.
MODEL_CALL = re.compile(r"/huginn/(?:v1/(?:chat/completions|responses|messages|embeddings)|p/[^/]+/.+)")
# An embedding is not made from a prompt: also a provider's own, such as `:embedContent`.
EMBEDDING = re.compile(r"embed[^/]*$", re.IGNORECASE)
SESSION = re.compile(r"[A-Za-z0-9._:-]{1,64}")


class Block:
    """What the context knows of a block."""

    settings: Settings  # of the client the trace belongs to
    trace_id: str
    span_id: str
    parent: Block | None
    session: str
    facts: bool
    ended: bool
    process: int
    before: Block | None  # what ran in this context when the block began
    #: The prompts filled in here: the hashes of the texts that came out, and the name of the version.
    prompts: list[tuple[frozenset[int], str]] | None = None

    def lower(self) -> None:
        self.facts = True


MOST_PROMPTS = 32

running: ContextVar[Block | None] = ContextVar("odin_block", default=None)


def present() -> Block | None:
    """The nearest block around this code that is still open."""
    block, process = running.get(), os.getpid()
    while block is not None and (block.ended or block.process != process):
        block = block.parent
    return block


def lowered() -> bool:
    """Whether this code runs inside a block of facts: then it sends no content. It holds for every client and every
    new trace, and goes on in a task, a copied context or a forked child after that block has ended. A new thread
    does not know of it, and neither does a coroutine or a generator that was only made there: a call of one runs
    nothing, and it takes the context of whoever runs it. `Settings.facts` holds in all of them."""
    block = running.get()
    return block is not None and block.facts


def enter(block: Block) -> None:
    block.before = running.get()
    running.set(block)


def leave(block: Block) -> None:
    # In another context, or with another block inside still open, the place is not ours to change.
    if running.get() is block:
        running.set(block.before)
    block.before = None


def belongs(settings: Settings, block: Block) -> bool:
    """Whether what a client does is a part of this trace: the same installation and key, and nobody else's user.
    The server drops a span in the trace of another user."""
    theirs = block.settings
    same = settings.key is theirs.key or (settings.key is not None and settings.key.same(theirs.key))
    return same and settings.base == theirs.base and settings.user in (None, theirs.user)


def attach(settings: Settings, prompt: str, texts: list[str]) -> None:
    """Keeps which version gave these texts. A model call of this block that holds them is named with it."""
    block = present()
    filled = frozenset(hash(text) for text in texts if text)
    if block is None or not belongs(settings, block) or not filled or not re.fullmatch(r"[\x21-\x7e]+", prompt):
        return
    if block.prompts is None:
        block.prompts = []
    if (filled, prompt) not in block.prompts:
        block.prompts[:] = [*block.prompts[1 - MOST_PROMPTS:], (filled, prompt)]


def _strings(value: Any) -> set[int]:
    """The texts that the body of a call holds, without the names of roles, kinds and models."""
    found: set[int] = set()
    seen: set[int] = set()
    left = [value]
    while left:
        one = left.pop()
        if isinstance(one, str):
            found.add(hash(one))
        elif isinstance(one, (dict, list, tuple)) and id(one) not in seen:
            seen.add(id(one))
            if isinstance(one, dict):
                left.extend(item for name, item in one.items() if name not in ("role", "type", "model"))
            else:
                left.extend(one)
    return found


def _used(block: Block, body: Callable[[], Any]) -> str | None:
    """The one version whose texts the call holds. With none, or with two, it cannot be known: nothing is named."""
    kept: list[tuple[frozenset[int], str]] = []
    around: Block | None = block
    while around is not None:
        kept += around.prompts or []
        around = around.parent
    if not kept:
        return None
    sent = _strings(body())
    versions = {version for texts, version in kept if texts <= sent}
    return versions.pop() if len(versions) == 1 else None


def trace_headers(settings: Settings, path: str, given: Mapping[str, str],
                  body: Callable[[], Any] | None = None) -> dict[str, str]:
    """What a call to a model says of the block it is made in. `given` are the caller's own headers, with names in
    small letters; they win, but what a trace keeps is only ever lowered."""
    if not MODEL_CALL.fullmatch(path):
        return {}
    headers = {}
    if (settings.facts or lowered()) and given.get("odin-trace") != "off":  # also when the call is not joined to the trace
        headers["odin-trace"] = "facts"
    block = present()
    if block is None or not belongs(settings, block):
        return headers
    # Not consumed: a try that is made again holds the same texts and is named the same.
    if body is not None and "odin-prompt" not in given and not EMBEDDING.search(path):
        version = _used(block, body)
        if version is not None:
            headers["odin-prompt"] = version
    if "odin-trace-id" not in given and "odin-parent-id" not in given:
        headers.update({"odin-trace-id": block.trace_id, "odin-parent-id": block.span_id})
        if SESSION.fullmatch(block.session) and "odin-session-id" not in given:
            headers["odin-session-id"] = block.session
    return headers
