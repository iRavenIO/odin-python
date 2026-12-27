"""How what a program says of a block becomes a record that the server takes.

The server refuses a whole batch for one wrong field, so a value that does not fit is made to fit or left out.
The bounds are those of the server.
"""

from __future__ import annotations

import itertools
import json
import math
import re
import types
from collections.abc import Iterator, Mapping
from typing import Any

KINDS = ("agent", "tool", "retrieval", "step", "event", "custom")
FILE_TYPES = ("image/png", "image/jpeg", "image/gif", "image/webp", "audio/mpeg", "audio/wav", "audio/ogg", "audio/mp4",
              "video/mp4", "video/webm", "application/pdf")
LONGEST_NAME = 200
LONGEST_VALUE = 256
MOST_PAIRS = 16
MOST_FILES = 16
LONGEST_MS = 86_400_000
# One side of the content, in bytes. It is above the largest record of the server (1 MiB less 16 KiB), so the server
# always cuts again what was cut here, and says so. It drops the end of a text that it cut, where half a card number
# could stand that no mask would find. A smaller bound here would hide the cut from it.
MOST_SIDE = 1 << 20
MOST_VALUES = 20_000  # of one side: the work of writing a very large object down has an end
DEEPEST = 50
MOST_BITS = 10_000  # of a whole number; Python refuses to write a much longer one, and takes long for it

PAIR = re.compile(r"[a-z0-9_]{1,32}")
WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+")
SECRET_WORDS = frozenset(("key", "keys", "token", "tokens", "pass", "pwd", "auth", "authorization", "cookie", "cookies",
                          "bearer", "jwt", "pin", "otp", "signature"))
SECRET_PARTS = re.compile("passw|secret|credential|passphrase|apikey|privatekey|accesskey|accesstoken|authtoken|"
                          "refreshtoken|idtoken")
HIDDEN = "[hidden]"
# One header, variable or field that is written as {"name": ..., "value": ...}, in small or capital letters.
NAMES = ("name", "key", "header")
VALUES = ("value", "values")
# What can be a name in a list where names and values take turns: a sentence is none. A header may keep its colon.
IN_LIST = re.compile(r"\s*[A-Za-z0-9_.-]{1,64}\s*[:=]?\s*")


def secret(name: str) -> bool:
    """Whether a value of this name is taken for a secret: by a word of the name, or by a part of it."""
    if SECRET_PARTS.search(re.sub(r"[^a-z]", "", name.lower())):
        return True
    return any(word.lower() in SECRET_WORDS for word in WORD.findall(name))


def _name(value: Any) -> str | None:
    """The text of what may be a name: a text, or its bytes, as servers give the headers of a request. The bytes are
    read for the rule only, and are not recorded. One character more than a name may have shows that it is too long."""
    kind = type(value)
    if issubclass(kind, str):
        return str(value[:LONGEST_NAME + 1])
    if issubclass(kind, (bytes, bytearray)):
        return bytes(value[:LONGEST_NAME + 1]).decode("latin-1")
    return None


def _hides(name: str, value: Any) -> bool:
    """Whether the value of this name is left out."""
    if len(name) > LONGEST_NAME:
        return True  # it is not read whole, and could be the name of a secret
    # The count of tokens is no secret.
    return secret(name) and not (name.lower().endswith("tokens") and issubclass(type(value), (int, float)))


def clean(text: str) -> str:
    """Without halves of a character, which UTF-8 does not have."""
    return text.encode("utf-8", "replace").decode("utf-8")


def _word(value: Any, longest: int) -> str | None:
    """The text of a plain value. Any other object could give away what it holds, so it has none."""
    kind = type(value)  # and not `isinstance`, which asks the object, and so may call code of the program
    if kind is bool:
        return "true" if value else "false"
    if issubclass(kind, str):
        return clean(str(value[:longest]))
    if issubclass(kind, int) and value.bit_length() > MOST_BITS:
        return "[int]"
    return str(value)[:longest] if issubclass(kind, (int, float)) else None


def label(value: Any, longest: int = LONGEST_NAME) -> str:
    return _word(value, longest) or ""


def pairs(values: Any) -> dict[str, str]:
    """Tags or meta: the first 16 whose name and value can be sent."""
    found: dict[str, str] = {}
    for name, value in itertools.islice(values.items(), MOST_VALUES) if isinstance(values, Mapping) else ():
        text = _word(value, LONGEST_VALUE)
        if text is not None and isinstance(name, str) and PAIR.fullmatch(name):
            found[name] = HIDDEN if _hides(name, value) else text
            if len(found) == MOST_PAIRS:
                break
    return found


def _of_class(kind: type, name: str) -> Any:
    """An attribute as it stands in a class or in one below it, without a call of a `__getattr__` or a property."""
    for base in type.__getattribute__(kind, "__mro__"):
        found = type.__getattribute__(base, "__dict__").get(name)
        if found is not None:
            return found
    return None


def _fields(value: Any) -> Iterator[tuple[str, Any, bool]] | None:
    """The name of each field, its value, and whether the program itself keeps it out of the print, for a namedtuple,
    a dataclass and an object of attrs or pydantic. None for any other. It reads only what is stored, and calls no
    code of the program: a property or a `__getattr__` could raise, or ask a database."""
    kind = type(value)
    if issubclass(kind, tuple):
        names = _of_class(kind, "_fields")
        if type(names) is tuple and len(names) == tuple.__len__(value):
            return ((str(name), item, False) for name, item in zip(names, tuple.__iter__(value)))
        return None
    described = (_of_class(kind, "__dataclass_fields__") or _of_class(kind, "__pydantic_fields__")
                 or _of_class(kind, "model_fields"))  # pydantic 2 before 2.10
    if type(described) is not dict:
        attributes = _of_class(kind, "__attrs_attrs__")
        if not isinstance(attributes, tuple):
            return None
        described = {one.name: one for one in tuple.__iter__(attributes)}

    def stored() -> Iterator[tuple[str, Any, bool]]:
        try:
            own = object.__getattribute__(value, "__dict__")
        except AttributeError:
            own = {}
        for name, field in described.items():
            shy = getattr(field, "repr", True) is not True  # in attrs also a function, which may mask the value
            if name in own:
                yield str(name), own[name], shy
            elif isinstance(slot := _of_class(kind, name), types.MemberDescriptorType):
                try:
                    yield str(name), slot.__get__(value, kind), shy
                except AttributeError:
                    pass  # never set

    return stored()


class _Plain:
    """Makes a value one that JSON has, and hides what has the name of a secret. It stops when it has written as much
    as is kept, so that the size of a value costs the program nothing."""

    def __init__(self) -> None:
        self.left = MOST_VALUES
        self.room = MOST_SIDE

    def full(self) -> bool:
        return self.left <= 0 or self.room <= 0

    def of(self, value: Any, depth: int = 0) -> Any:
        self.left -= 1
        self.room -= 1  # never more than JSON writes, so that a text that is too long is still seen as cut
        if self.left < 0 or depth > DEEPEST:
            return "[more]"
        kind = type(value)
        if value is None:
            return None
        if issubclass(kind, int):
            return value if value.bit_length() <= MOST_BITS else "[int]"
        if issubclass(kind, str):
            text = str(value[:max(self.room, 0)])
            self.room -= len(text)
            return text
        if issubclass(kind, float):
            return value if math.isfinite(value) else str(value)
        if issubclass(kind, Mapping):
            # A mapping of the program may answer a question for one name in its own way, so its items are read.
            return self.named([(name, item, False) for name, item in itertools.islice(value.items(), self.left + 1)], depth)
        fields = _fields(value)
        if fields is not None:
            return self.named(list(fields), depth)  # no more than the class names
        if issubclass(kind, (list, tuple, set, frozenset)) and _of_class(kind, "_fields") is None:
            items: list[Any] = []
            before: Any = None
            for item in value:
                # ("authorization", "..."): a pair, or a list where names and values take turns.
                word = _name(before)
                named = word is not None and IN_LIST.fullmatch(word) is not None and secret(word)
                items.append(HIDDEN if named else self.of(item, depth + 1))
                self.left -= named
                before = None if named else item
                if self.full():
                    items.append("[more]")
                    break
            return items
        return f"[{kind.__name__}]"

    def named(self, items: list[tuple[Any, Any, bool]], depth: int) -> dict[str, Any]:
        out: dict[str, Any] = {}
        # What may be the name for a `value` among the items. Behind the last item that is read there may be another.
        pair = [_name(item) for name, item, _ in items if (_name(name) or "").lower() in NAMES]
        unread = len(items) > self.left
        for name, item, shy in items:
            word = _word(name, LONGEST_NAME)
            word = f"[{type(name).__name__}]" if word is None else word
            text = _name(name) or word
            hidden = shy or _hides(text, item) or (
                text.lower() in VALUES and (unread or any(one is not None and _hides(one, item) for one in pair)))
            self.room -= len(word)
            out[word] = HIDDEN if hidden else self.of(item, depth + 1)
            self.left -= hidden
            if self.full():
                break
        return out


def content(value: Any) -> str:
    """The text of an input or an output: a text as it is, and anything else as JSON."""
    if issubclass(type(value), str):
        return str(value[:MOST_SIDE])
    plain = _Plain().of(value)
    text = plain if isinstance(plain, str) else json.dumps(plain, ensure_ascii=False, separators=(",", ":"))
    return text[:MOST_SIDE]


def cut(text: str, most: int = MOST_SIDE) -> str:
    """At most so many bytes, ending on a whole character."""
    data = text.encode("utf-8", "replace")
    return data[:most].decode("utf-8", "ignore")
