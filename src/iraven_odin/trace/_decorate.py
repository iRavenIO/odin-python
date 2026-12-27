"""`odin.traced`: a function whose calls are blocks.

What it gives back is an ordinary function of the same kind: a function, a coroutine, a generator or an async
generator. No frame here holds an argument or a result under a name when an exception passes through it, because a
traceback may print variables.

`inspect.getfullargspec` shows `*args, **kwargs`. A `__signature__` would mend that, and would take `eval_str` and the
annotations that Python 3.14 reads later away from `inspect.signature`, which is right as it is.
"""

from __future__ import annotations

import functools
import inspect
import sys
import types
from collections.abc import AsyncGenerator, Callable, Generator
from typing import Any, TypeVar, cast

from .._context import lowered, running
from . import _record
from ._span import Span

F = TypeVar("F", bound=Callable[..., Any])
Open = Callable[[str], Span]


class _Recorder:
    """What one decorated function records."""

    def __init__(self, function: Callable[..., Any], open: Open, name: str | None, input: bool, output: bool) -> None:
        self.open = open
        self.name = name or getattr(function, "__qualname__", None) or type(function).__name__
        self.input = input
        self.output = output
        # A generator of `types.coroutine` is awaited: what it yields goes to the event loop, and it has a result.
        self.awaited = bool(getattr(getattr(function, "__code__", None), "co_flags", 0) & inspect.CO_ITERABLE_COROUTINE)
        self.signature: inspect.Signature | None = None
        if input:
            try:
                self.signature = _signature(function)
            except Exception:
                pass  # some functions of C tell nothing of their arguments

    def begin(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Span:
        span = self.open(self.name)
        if self.input and not span.facts:
            try:
                span.input = self.arguments(args, kwargs)
            except Exception:
                pass  # they do not fit the function, whose own error says so
        return span

    def arguments(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> dict[str, Any]:
        """The arguments by their names, without `self`. `content` hides those with the name of a secret."""
        if self.signature is None:
            return {"args": args, **kwargs}
        found: dict[str, Any] = {}
        for index, (name, value) in enumerate(self.signature.bind(*args, **kwargs).arguments.items()):
            if index == 0 and name in ("self", "cls"):
                continue
            if self.signature.parameters[name].kind is inspect.Parameter.VAR_KEYWORD:
                found.update(value)
            else:
                found[name] = value
        return found


def _signature(function: Callable[..., Any]) -> inspect.Signature:
    """Without reading the annotations: they may name what is not there yet, or never is."""
    if sys.version_info >= (3, 14):
        import annotationlib

        return inspect.signature(function, annotation_format=annotationlib.Format.STRING)
    return inspect.signature(function)


class _Steps:
    """Runs a generator step by step. The block is the parent only while the generator itself runs: between two
    steps the caller has its own place back."""

    def __init__(self, recorder: _Recorder, span: Span) -> None:
        self.span = span
        self.inner: Any = None  # the generator of the function
        self.inside: Any = span
        self.outside: Any = None
        self.sent: Any = None
        self.thrown: BaseException | None = None
        self.item: Any = None
        self.result: Any = None
        self.record = recorder.output
        self.awaited = recorder.awaited
        self.texts: list[str] = []
        self.plain = True  # every item was a text
        self.size = 0
        span._begin_safely()

    def take(self, name: str) -> Any:
        value = getattr(self, name)
        setattr(self, name, None)
        return value

    def enter(self) -> None:
        if lowered():  # this step is taken inside a block of facts, and no later one can take that back
            block = self.inside
            while block is not None and block is not self.span:  # what the generator holds open
                block.lower()
                block = block.before
            self.span.lower()
        self.outside = running.get()
        running.set(self.inside)

    def leave(self) -> None:
        self.inside = running.get()
        running.set(self.outside)
        self.outside = None

    def keep(self) -> None:
        if self.record and not self.awaited and not self.span.facts and self.size < _record.MOST_SIDE:
            try:
                text = _record.content(self.item)
                self.plain = self.plain and isinstance(self.item, str)
                self.texts.append(text)
                self.size += len(text) + 1
            except Exception:
                self.record = False
                self.span._sender.lose("contents", "failed")

    def end(self, failure: type[BaseException] | None) -> None:
        if self.record and self.texts:
            self.span.output = "".join(self.texts) if self.plain else f"[{','.join(self.texts)}]"
        self.span._finish_safely(failure)

    def go(self) -> bool:
        """One step. False when the generator has returned."""
        self.enter()
        try:
            if self.thrown is not None:
                self.item = self.inner.throw(self.take("thrown"))
            else:
                self.item = self.inner.send(self.take("sent"))
        except StopIteration as stop:
            self.result = stop.value
            if self.record and self.awaited:
                self.span.output = self.result
            self.end(None)
            return False
        except BaseException as error:
            self.end(type(error))
            raise
        finally:
            self.leave()
        self.keep()
        return True

    async def go_async(self) -> bool:
        self.enter()
        try:
            if self.thrown is not None:
                self.item = await self.inner.athrow(self.take("thrown"))
            else:
                self.item = await self.inner.asend(self.take("sent"))
        except StopAsyncIteration:
            self.end(None)
            return False
        except BaseException as error:
            self.end(type(error))
            raise
        finally:
            self.leave()
        self.keep()
        return True


def _function(recorder: _Recorder, function: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(function)
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        span = recorder.begin(args, kwargs).__enter__()
        try:
            result = function(*args, **kwargs)
        except BaseException as error:
            del args, kwargs
            span.__exit__(type(error), None, None)
            raise
        if recorder.output:
            span.output = result
        span.__exit__(None, None, None)
        return result

    return wrapped


def _coroutine(recorder: _Recorder, function: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(function)
    async def wrapped(*args: Any, **kwargs: Any) -> Any:
        span = recorder.begin(args, kwargs).__enter__()
        try:
            result = await function(*args, **kwargs)
        except BaseException as error:
            del args, kwargs
            span.__exit__(type(error), None, None)
            raise
        if recorder.output:
            span.output = result
        span.__exit__(None, None, None)
        return result

    return wrapped


def _generator(recorder: _Recorder, function: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(function)
    def wrapped(*args: Any, **kwargs: Any) -> Generator[Any, Any, Any]:
        steps = _Steps(recorder, recorder.begin(args, kwargs))
        try:
            steps.inner = function(*args, **kwargs)
        except BaseException as error:  # the arguments do not fit
            del args, kwargs
            steps.end(type(error))
            raise
        del args, kwargs
        while steps.go():
            try:
                steps.sent = yield steps.take("item")
            except BaseException as error:
                steps.thrown = error
        return steps.result

    return types.coroutine(wrapped) if recorder.awaited else wrapped


def _async_generator(recorder: _Recorder, function: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(function)
    async def wrapped(*args: Any, **kwargs: Any) -> AsyncGenerator[Any, Any]:
        steps = _Steps(recorder, recorder.begin(args, kwargs))
        try:
            steps.inner = function(*args, **kwargs)
        except BaseException as error:  # the arguments do not fit
            del args, kwargs
            steps.end(type(error))
            raise
        del args, kwargs
        while await steps.go_async():
            try:
                steps.sent = yield steps.take("item")
            except BaseException as error:
                steps.thrown = error

    return wrapped


def trace_calls(function: F, open: Open, name: str | None, input: bool, output: bool) -> F:
    if isinstance(function, (staticmethod, classmethod)):
        inner = trace_calls(function.__func__, open, name, input, output)
        return cast(F, type(function)(inner))
    if not callable(function) or isinstance(function, type):
        raise TypeError("traced takes a function")
    if inspect.isasyncgenfunction(function):
        wrapper = _async_generator
    elif inspect.isgeneratorfunction(function):
        wrapper = _generator
    elif inspect.iscoroutinefunction(function):
        wrapper = _coroutine
    else:
        wrapper = _function
    return cast(F, wrapper(_Recorder(function, open, name, input, output), function))
