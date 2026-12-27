"""`odin.prompts`: prompts from Saga, kept 60 seconds, filled in, and named on the model call that uses them."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from . import _http
from ._context import attach
from ._errors import OdinError
from ._http import AsyncTransport, Transport
from ._secret import Hidden
from .raw import saga

KEPT = 60.0  # seconds
AWAY = 10.0  # how long the last version stands in before Saga is asked again
PATIENCE = 5.0  # how long a fetch may take when there is a last version to fall back on
VARIABLE = re.compile(r"\{\{([a-z][a-z0-9_]{0,31})\}\}")


def _written(value: str | int | float | bool) -> str:
    """A value as the other libraries write it: `true`, and `2` for 2.0."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


@dataclass(frozen=True)
class Prompt:
    """One version of a prompt."""

    name: str
    kind: Literal["text", "chat"]
    version: int
    label: str
    body: Any  # a text, or a list of messages with `role` and `content`
    variables: list[str]
    config: dict[str, Any]
    #: Saga was away when the prompt was due to be fetched again: this is the last version it gave.
    stale: bool
    _settings: _http.Settings = field(repr=False, compare=False)

    @property
    def headers(self) -> dict[str, str]:
        """The header that names this version on a model call. Inside a traced block it is sent by itself with a model call that holds what
        `render` gave. Where it cannot be known which version a call used, none is named."""
        return {"odin-prompt": f"{self.name}@{self.version}"}

    def render(self, values: Mapping[str, str | int | float | bool] | None = None) -> Any:
        """The body with its `{{variables}}` filled in. Raises `ValueError`, before anything is paid for, when one
        has no value."""
        # Hidden, both: a value and a filled text are content, and a print of the variables would show them.
        given = Hidden(values or {})
        del values
        missing: dict[str, None] = {}

        def fill(text: str) -> str:
            def one(found: re.Match[str]) -> str:
                value = given.value.get(found[1])
                if value is None:
                    missing[found[1]] = None
                    return found[0]
                return _written(value)

            return VARIABLE.sub(one, text)

        if isinstance(self.body, str):
            filled = Hidden(fill(self.body))
        else:
            filled = Hidden([{"role": message["role"], "content": fill(message["content"])} for message in self.body])
        if missing:
            # The names of the variables only: a value is content.
            raise ValueError(f"the prompt has no value for: {', '.join(missing)}")
        done: Any = filled.value
        texts = [done] if isinstance(done, str) else [message["content"] for message in done]
        attach(self._settings, self.headers["odin-prompt"], texts)
        return done


@dataclass
class _Entry:
    served: saga.ServedPrompt
    until: float
    stale: bool


_Slot = tuple[str, "str | None", "int | None"]
Kept = dict[_Slot, _Entry]


def _away(error: OdinError) -> bool:
    """Whether the failure says that Saga is away. A refusal, such as `prompt_not_found`, is an answer."""
    if error.details.get("reason") == "closed":
        return False
    return error.status == 0 or error.status == 429 or error.status >= 500


def _patient(settings: _http.Settings) -> float:
    return PATIENCE if settings.timeout is None else min(settings.timeout, PATIENCE)


class _Prompts:
    def __init__(self, settings: _http.Settings, kept: Kept) -> None:
        self._settings = settings
        self._kept = kept

    def _held(self, slot: _Slot) -> tuple[_Entry | None, bool]:
        entry = self._kept.get(slot)
        return entry, entry is not None and _http._now() < entry.until

    def _came(self, slot: _Slot, served: saga.ServedPrompt) -> Prompt:
        self._kept[slot] = entry = _Entry(served, _http._now() + KEPT, False)
        return self._prompt(entry)

    def _failed(self, slot: _Slot, entry: _Entry | None, error: OdinError) -> Prompt:
        newer = self._kept.get(slot)
        if newer is not None and newer is not entry and _away(error):
            return self._prompt(newer)  # another call was answered meanwhile: nothing older takes its place
        if not _away(error):
            if newer is entry:
                self._kept.pop(slot, None)
            raise error
        if entry is None:
            raise error
        self._kept[slot] = entry = _Entry(entry.served, _http._now() + AWAY, True)
        return self._prompt(entry)

    def _prompt(self, entry: _Entry) -> Prompt:
        # A copy each time: what a program does with one answer does not reach the next.
        data = copy.deepcopy(entry.served)
        return Prompt(data["name"], data["kind"], data["version"], data["label"], data["body"], data["variables"],
                      data["config"], entry.stale, self._settings)


def _slot(name: str, label: str | None, version: int | None) -> _Slot:
    return name, "production" if label is None and version is None else label, version


class Prompts(_Prompts):
    """The prompts of the installation."""

    def __init__(self, http: Transport, kept: Kept | None = None) -> None:
        super().__init__(http._settings, {} if kept is None else kept)
        self._http = http

    def get(self, name: str, *, label: str | None = None, version: int | None = None) -> Prompt:
        """One version of a prompt: the one named, or the one with the label, which is `production` when neither
        is given. It is kept for 60 seconds. When Saga is away the last version stands in, with `stale`."""
        slot = _slot(name, label, version)
        entry, fresh = self._held(slot)
        if entry is not None and fresh:
            return self._prompt(entry)
        http = self._http if entry is None else self._http._with(timeout=_patient(self._settings))
        try:
            served = saga.getPrompt(http, name=name, label=slot[1], version=version)
        except OdinError as error:
            return self._failed(slot, entry, error)
        return self._came(slot, served)


class AsyncPrompts(_Prompts):
    """The async form of `Prompts`."""

    def __init__(self, http: AsyncTransport, kept: Kept | None = None) -> None:
        super().__init__(http._settings, {} if kept is None else kept)
        self._http = http

    async def get(self, name: str, *, label: str | None = None, version: int | None = None) -> Prompt:
        """The async form of `Prompts.get`."""
        slot = _slot(name, label, version)
        entry, fresh = self._held(slot)
        if entry is not None and fresh:
            return self._prompt(entry)
        http = self._http if entry is None else self._http._with(timeout=_patient(self._settings))
        try:
            served = await saga.getPrompt_async(http, name=name, label=slot[1], version=version)
        except OdinError as error:
            return self._failed(slot, entry, error)
        return self._came(slot, served)
