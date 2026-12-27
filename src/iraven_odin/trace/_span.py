"""The blocks of a trace. Nothing here raises into the program: a block that cannot be recorded is counted as lost."""

from __future__ import annotations

import math
import os
import secrets
import time
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from types import TracebackType
from typing import Any, Literal

from .. import _http
from .._context import Block, belongs, enter, leave, lowered, present
from .._secret import Hidden, hide
from . import _record, _send

Kind = Literal["agent", "tool", "retrieval", "step", "event", "custom"]
Capture = Literal["content", "facts"]
FileType = Literal["image/png", "image/jpeg", "image/gif", "image/webp", "audio/mpeg", "audio/wav", "audio/ogg", "audio/mp4",
                   "video/mp4", "video/webm", "application/pdf"]
Values = Mapping[str, "str | float | bool"]

_tick = time.perf_counter  # for durations: nobody can set it back
_wall = time.time
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _new_id(kind: str) -> str:
    # Not from `random`: a program that gives it a seed would repeat its ids.
    return f"{kind}_{secrets.token_hex(16)}"


class Span(Block):
    """One block of a trace: `with odin.trace("answer") as t:`, or `async with`.

    Its time, its place and whether it failed are recorded by themselves. `input` and `output` are sent only when
    they are set, and never in a trace with `capture="facts"`.
    """

    def __init__(self, sender: _send.Sender, settings: _http.Settings, parent: Span | None, name: str, kind: str, *,
                 tags: Any = None, meta: Any = None, session: Any = None, facts: bool = False) -> None:
        self._sender = sender
        self.parent: Block | None = parent
        self.before = None
        self.ended = False
        self.process = -1  # not begun
        self.settings = settings if parent is None else parent.settings
        # Only ever lowered: nothing that begins inside a block of facts sends content, whatever it asks for.
        self.facts = facts or settings.facts or lowered() or (parent is not None and parent.facts)
        self.trace_id = self.span_id = self.session = ""
        self._body: dict[str, Any] = {}
        self._sides: dict[str, str] = {}
        self._files: list[tuple[bytes, str]] = []
        self._scores: list[_send.Item] = []
        self._start = self._at = 0.0
        try:
            self.trace_id = _new_id("trc") if parent is None else parent.trace_id
            self.span_id = _new_id("spn")
            self.session = _record.label(session, _record.LONGEST_VALUE) if parent is None else parent.session
            self._body = {
                "name": _record.label(name) or "unnamed",
                "kind": kind if kind in _record.KINDS else "custom",
                "tags": _record.pairs(tags), "meta": _record.pairs(meta),
            }
        except Exception:
            pass  # without a name it is counted as lost at its end

    def __repr__(self) -> str:
        return f"<Span {self.span_id} of {self.trace_id}>"

    # A block

    def __enter__(self) -> Span:
        if lowered():  # it may have been made outside the block of facts it begins in
            self.lower()
        enter(self)
        self._begin_safely()
        return self

    def lower(self) -> None:
        """From now on a block of facts, which forgets the content it was given."""
        if self.facts:
            return
        self.facts = True
        self._sides, self._files = {}, []
        top = self._outermost()
        for score in top._scores:
            if top is self or score.body.get("span") == self.span_id:
                score.body.pop("comment", None)

    def __exit__(self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None) -> None:
        leave(self)
        self._finish_safely(kind)

    async def __aenter__(self) -> Span:
        return self.__enter__()

    async def __aexit__(self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None) -> None:
        self.__exit__(kind, error, trace)

    def _begin_safely(self) -> None:
        self.process = os.getpid()
        try:
            self._begin()
        except Exception:
            self._body.clear()

    def _begin(self) -> None:
        self._start = _tick()
        outer = self.parent
        if isinstance(outer, Span) and outer._at:
            # From the outer block by the steady clock, so that a clock that is set meanwhile bends no trace.
            self._at = outer._at + (self._start - outer._start)
        else:
            self._at = _wall()

    def _finish_safely(self, failure: type[BaseException] | None) -> None:
        if self.ended or self.process != os.getpid():
            return  # after a fork it is the parent's to report
        self.ended = True
        try:
            self._finish(failure)
        except Exception:
            self._sender.lose("spans", "failed")
        self._sides, self._files, self._scores = {}, [], []

    def _finish(self, failure: type[BaseException] | None) -> None:
        body, end = self._body, _tick()
        if not body:
            return self._sender.lose("spans", "failed")
        failed = failure is not None and not issubclass(failure, GeneratorExit)  # that is a generator left early
        if failure is not None and failed and len(body["meta"]) < _record.MOST_PAIRS:
            # The type alone: a message may hold content.
            body["meta"].setdefault("error", _record.label(failure.__name__, _record.LONGEST_VALUE))
        at = EPOCH + timedelta(seconds=self._at)
        record = {
            "trace": self.trace_id, "span": self.span_id, "parent": "" if self.parent is None else self.parent.span_id,
            **body, "at": at.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "ms": min(max(round((end - self._start) * 1000), 0), _record.LONGEST_MS),
            "status": "error" if failed else "ok", "session": self.session,
        }
        record = {name: value for name, value in record.items() if value or name == "ms"}
        self._sender.put(_send.Item("spans", self.settings, record, self._sides, self._files))
        for score in self._scores:  # after the span, so that the trace is there first
            self._sender.put(score)

    # What a program says of it

    @property
    def input(self) -> Any:
        """What went in: a text, or anything that JSON has. It is read when it is set, and given back as text."""
        return self._sides.get("input")

    @input.setter
    def input(self, value: Any) -> None:
        self._keep("input", value)

    @property
    def output(self) -> Any:
        """What came out, as `input`."""
        return self._sides.get("output")

    @output.setter
    def output(self, value: Any) -> None:
        self._keep("output", value)

    def _keep(self, side: str, value: Any) -> None:
        if self.facts:
            return
        try:
            self._sides[side] = _record.content(value)
        except Exception:
            self._sender.lose("contents", "failed")

    def attach(self, data: bytes, type: FileType) -> None:
        """Keep a picture, a sound, a film or a PDF with this block: at most 16, and all that waits is at most
        64 MiB. It is uploaded in the background."""
        if self.facts:
            return
        good = isinstance(data, (bytes, bytearray, memoryview)) and type in _record.FILE_TYPES
        size = memoryview(data).nbytes if good else 0
        if not 0 < size <= _send.MOST_BYTES or len(self._files) >= _record.MOST_FILES:
            return self._sender.lose_files(1, "refused")
        self._files.append((bytes(data), type))

    def score(self, name: str | None, value: float | str | bool, *, config: str | None = None, comment: str | None = None) -> None:
        """Judge this block, or the whole trace on its first block: by a free name with a number, or by a score
        config with a value that fits it. It is sent after the trace. For a user the server keeps it only once the
        trace is stored, and does not say so; `odin.score` tells you which answer it gave."""
        try:
            span = "" if self.parent is None else self.span_id
            body = score_body(self.trace_id, span, name, value, config, None if self.facts or lowered() else hide(comment))
            item = _send.Item("scores", self.settings, body)
            if self.ended:
                self._sender.put(item)
            else:
                self._outermost()._scores.append(item)
        except Exception:
            self._sender.lose("scores", "failed")

    def _outermost(self) -> Span:
        """The first block of the trace that is still open, whose end sends the scores."""
        top = self
        while isinstance(top.parent, Span) and not top.parent.ended and top.parent.process == self.process:
            top = top.parent
        return top

    def span(self, name: str, *, kind: Kind = "step", input: Any = None, tags: Values | None = None,
             meta: Values | None = None) -> Span:
        """A block inside this one, wherever it runs: also in another thread, where `odin.span` begins a new trace."""
        inner = Span(self._sender, self.settings, self, name, kind, tags=tags, meta=meta)
        if input is not None:
            inner.input = input
        return inner


def score_body(trace: str, span: str | None, name: str | None, value: Any, config: str | None, comment: Hidden | None) -> dict[str, Any]:
    if not trace or bool(name) is bool(config):
        raise ValueError("a score needs a trace, and either a name or a config")
    if not isinstance(value, (int, float, str)) or (isinstance(value, float) and not math.isfinite(value)):
        raise ValueError("the value of a score is a number, a text or a boolean")
    body: dict[str, Any] = {"trace": str(trace), "span": span, "config": config, "name": _record.label(name, 60),
                            "comment": _record.clean(comment.value[:2000]) if comment else None}
    body = {field: item for field, item in body.items() if item}
    body["value"] = _record.clean(value) if isinstance(value, str) else value
    return body


def open_span(sender: _send.Sender, settings: _http.Settings, name: str, kind: str, *, tags: Any = None, meta: Any = None) -> Span:
    """Under the block that runs now, if this client's work belongs to it; otherwise the first of a new trace."""
    around = present()
    parent = around if isinstance(around, Span) and belongs(settings, around) else None
    return Span(sender, settings, parent, name, kind, tags=tags, meta=meta)
