"""`odin.traced`: what it gives back is, for everybody who looks, the function it was given."""

import asyncio
import copy
import functools
import inspect
import json
import pickle
import sys
import threading
import types
import typing
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from fake import KEY
from iraven_odin import Odin, _context
from test_trace import SECRET, flushed, nothing, pauses as pauses, step

KINDS = {"function": ("def", "return"), "coroutine": ("async def", "return"),
         "generator": ("def", "yield"), "async generator": ("async def", "yield")}
LAZY = sys.version_info >= (3, 14)  # annotations are read when somebody asks for them

# `decorate` is `odin.traced`. Each traced function stands beside the one it was made from.
SOURCE = '''
from typing import Annotated, Any

class Word:
    pass

{head} plain(a: Word, b: "Word | None" = None, /, c: Annotated[list[int], "x"] = [1], *rest: int, d: str = "d", e, **more: Any) -> {later}:
    """Words."""
    {end} (a, b, c, rest, d, e, more)

plain.mark = "a mark"
traced = decorate(plain)

@decorate
{head} pickled():
    {end} 1

{head} awkward(self, args, kwargs, function, begin, span, result, error, output, steps, *, wrapped, item):
    {end} (self, args, kwargs, function, begin, span, result, error, output, steps, wrapped, item)

awkward_traced = decorate(awkward)

{head} missing(a: {nowhere}) -> int:
    {end} a

missing_traced = decorate(missing)

class Tool:
    {head} method(self, a: Word, __b: int = 1) -> {later}:
        {end} (type(self).__name__, a, __b)

    {head} of_class(cls, a: Word) -> {later}:
        {end} (cls.__name__, a)

    {head} static(a: Word) -> {later}:
        {end} a

    method_traced = decorate(method)
    of_class_plain, static_plain = classmethod(of_class), staticmethod(static)
    of_class_over, static_over = decorate(classmethod(of_class)), decorate(staticmethod(static))
    of_class_under, static_under = classmethod(decorate(of_class)), staticmethod(decorate(static))

class Later:
    pass
'''


async def collect(items: Any) -> list[Any]:
    return [item async for item in items]


def drive(kind: str, call: Callable[[], Any]) -> Any:
    """The result of a call, or the one item of a generator."""
    if kind == "function":
        return call()
    if kind == "coroutine":
        return step(call())
    [item] = list(call()) if kind == "generator" else step(collect(call()))
    return item


@pytest.fixture(params=["annotations as they are", "from __future__ import annotations"])
def written(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Callable[[str, Any], Any]:
    """The module above, for one kind of function."""
    texts = request.param.startswith("from")

    def write(kind: str, decorate: Any) -> Any:
        head, end = KINDS[kind]
        module: Any = types.ModuleType("written_for_a_test")
        monkeypatch.setitem(sys.modules, module.__name__, module)
        module.decorate = decorate
        bare = texts or LAZY
        text = SOURCE.format(head=head, end=end, later="Later" if bare else '"Later"', nowhere="Nowhere" if bare else '"Nowhere"')
        exec(compile((request.param if texts else "") + text, "written", "exec", dont_inherit=True), module.__dict__)
        return module

    return write


def attempt(ask: Callable[[], Any]) -> Any:
    try:
        return ask()
    except Exception as error:
        return type(error), str(error)


def looks(function: Any) -> dict[str, Any]:
    """What others can ask of a function."""
    questions: dict[str, Callable[[], Any]] = {
        name: functools.partial(getattr(inspect, name), function)
        for name in ("isfunction", "ismethod", "iscoroutinefunction", "isgeneratorfunction", "isasyncgenfunction", "signature",
                     "get_annotations", "getdoc")}
    questions.update({
        "signature, read": lambda: inspect.signature(function, eval_str=True),
        "annotations, read": lambda: inspect.get_annotations(function, eval_str=True),
        "type hints": lambda: typing.get_type_hints(function),
        "type hints, with extras": lambda: typing.get_type_hints(function, include_extras=True),
        "asyncio": lambda: asyncio.iscoroutinefunction(function),
    })
    for name in ("__name__", "__qualname__", "__module__", "__doc__", "__annotations__", "mark"):
        questions[name] = lambda name=name: getattr(function, name, None)  # type: ignore[misc]
    if sys.version_info >= (3, 14):
        import annotationlib

        for one in (annotationlib.Format.FORWARDREF, annotationlib.Format.STRING):
            questions[f"annotations, {one}"] = lambda one=one: {  # type: ignore[misc]
                name: getattr(found, "__forward_arg__", found)  # a reference that leads nowhere also names its function
                for name, found in annotationlib.get_annotations(function, format=one).items()}
            questions[f"signature, {one}"] = lambda one=one: str(  # type: ignore[misc]
                inspect.signature(function, annotation_format=one))
    return {name: attempt(ask) for name, ask in questions.items()}


@pytest.mark.filterwarnings("ignore:.*iscoroutinefunction:DeprecationWarning")
@pytest.mark.parametrize("options", [{}, {"input": True, "output": True}])
@pytest.mark.parametrize("kind", KINDS)
def test_a_traced_function_looks_like_the_function(saga: Any, written: Any, kind: str, options: Any) -> None:
    with Odin(base_url=saga().url, key=KEY) as odin:
        module = written(kind, odin.traced(**options))
        tool = module.Tool()
        assert looks(module.traced)["mark"] == "a mark" and module.traced is not module.plain
        assert typing.get_type_hints(module.traced)["return"] is module.Later
        for plain, traced in [
            (module.plain, module.traced), (module.awkward, module.awkward_traced), (module.missing, module.missing_traced),
            (module.Tool.method, module.Tool.method_traced), (tool.method, tool.method_traced),
            *((getattr(owner, f"{name}_plain"), getattr(owner, f"{name}_{place}"))
              for owner in (tool, module.Tool) for name in ("of_class", "static") for place in ("over", "under")),
        ]:
            assert looks(traced) == looks(plain)
            assert inspect.unwrap(traced) is getattr(plain, "__func__", plain)
        assert module.traced.__wrapped__ is module.plain
        # The known limit: this old question does not look behind a wrapper. `inspect.signature` does.
        assert inspect.getfullargspec(module.traced)[:3] == ([], "args", "kwargs")
        for level in range(pickle.HIGHEST_PROTOCOL + 1):
            assert pickle.loads(pickle.dumps(module.pickled, level)) is module.pickled
        assert copy.copy(module.pickled) is copy.deepcopy(module.pickled) is module.pickled


@pytest.mark.parametrize("options", [{}, {"input": True, "output": True}])
@pytest.mark.parametrize("kind", KINDS)
def test_a_traced_function_is_called_as_the_function(saga: Any, written: Any, kind: str, options: Any) -> None:
    there = saga()
    with Odin(base_url=there.url, key=KEY) as odin:
        module = written(kind, odin.traced(**options))
        tool = module.Tool()
        default = module.plain.__defaults__[1]
        assert drive(kind, lambda: module.traced(1, e=2))[2] is default
        for call in (lambda f: f(1, 2, 3, 4, 5, d=6, e=7, a=8, z=9), lambda f: f(1, e=2, c=3), lambda f: f(1, e=2)):
            assert drive(kind, functools.partial(call, module.traced)) == drive(kind, functools.partial(call, module.plain))
        assert drive(kind, lambda: module.awkward_traced(*range(8), output=8, steps=9, item=11, wrapped=10)) == tuple(range(12))
        assert drive(kind, lambda: module.missing_traced(3)) == 3
        assert drive(kind, lambda: tool.method_traced(1)) == ("Tool", 1, 1)
        for owner in (tool, module.Tool):
            for place in ("over", "under"):
                assert drive(kind, lambda: getattr(owner, f"of_class_{place}")(1)) == ("Tool", 1)
                assert drive(kind, lambda: getattr(owner, f"static_{place}")(1)) == 1
    spans = there.taken["spans"]
    assert len(spans) == 1 + 3 + 2 + 1 + 8 and {span["status"] for span in spans} == {"ok"}
    if options:
        by_name = {span["name"]: json.loads(span["input"]) for span in spans}
        assert by_name["missing"] == {"a": 3} and by_name["Tool.method"] == {"a": 1}
        assert json.loads(spans[1]["input"]) == {"a": 8, "b": 2, "c": 3, "rest": [4, 5], "d": 6, "e": 7, "z": 9}


@pytest.mark.parametrize("kind", KINDS)
def test_a_wrong_call_fails_as_that_of_the_function(saga: Any, written: Any, kind: str) -> None:
    there = saga()
    with Odin(base_url=there.url, key=KEY) as odin:
        module = written(kind, odin.traced(input=True, output=True))
        for call in (lambda f: f(), lambda f: f(1, 2), lambda f: f(1, no=2)):
            wrong, right = (attempt(lambda: drive(kind, functools.partial(call, f))) for f in (module.missing_traced, module.missing))
            assert wrong == right and wrong[0] is TypeError and "missing" in wrong[1]
    spans = there.taken["spans"]
    assert [(span["status"], span["meta"]) for span in spans] == [("error", {"error": "TypeError"})] * 3
    assert not any({"input", "output"} & span.keys() for span in spans)


@pytest.mark.parametrize("kind", KINDS)
def test_defaults_are_not_recorded(saga: Any, written: Any, kind: str) -> None:
    there = saga()
    with Odin(base_url=there.url, key=KEY) as odin:
        module = written(kind, odin.traced(input=True))
        drive(kind, lambda: module.traced(1, e=2))
    assert json.loads(there.taken["spans"][0]["input"]) == {"a": 1, "e": 2}


ran: "list[str] | None" = None  # what the hook below saw; it cannot be taken away again
watched = 0


def watch(event: str, _: Any) -> None:
    if ran is not None and event in ("exec", "compile") and threading.get_ident() == watched:
        ran.append(event)


sys.addaudithook(watch)


@pytest.mark.parametrize("options", [{}, {"input": True, "output": True}])
@pytest.mark.parametrize("kind", KINDS)
def test_no_code_is_made_or_run_from_text(saga: Any, written: Any, kind: str, options: Any) -> None:
    """A program under an audit hook may refuse it."""
    global ran, watched
    with Odin(base_url=saga().url, key=KEY) as odin:
        module = written(kind, lambda function: function)
        ran, watched = [], threading.get_ident()
        try:
            exec("pass")
            assert ran == ["compile", "exec"]  # it does look
            ran.clear()
            for function in (module.plain, module.missing, module.Tool.method):
                traced = odin.traced(**options)(function)
                attempt(lambda: drive(kind, functools.partial(traced, 1, e=2)))
                attempt(lambda: drive(kind, functools.partial(traced, 1)))
            seen = list(ran)
        finally:
            ran = None
    assert seen == []


def foreign(kind: str) -> Callable[[Any], Any]:
    """A decorator of another library, for one kind of function."""
    def decorate(function: Any) -> Any:
        if kind == "function":
            def wrapped(*args: Any, **kwargs: Any) -> Any:
                return function(*args, **kwargs)
        elif kind == "coroutine":
            async def wrapped(*args: Any, **kwargs: Any) -> Any:  # type: ignore[misc]
                return await function(*args, **kwargs)
        elif kind == "generator":
            def wrapped(*args: Any, **kwargs: Any) -> Any:
                return (yield from function(*args, **kwargs))
        else:
            async def wrapped(*args: Any, **kwargs: Any) -> Any:
                async for item in function(*args, **kwargs):
                    yield item
        return functools.wraps(function)(wrapped)

    return decorate


@pytest.mark.parametrize("kind", KINDS)
def test_two_blocks_over_one_function(saga: Any, written: Any, kind: str) -> None:
    """Also with the decorator of another library between them, over them and under them."""
    there, other = saga(), foreign(kind)
    with Odin(base_url=there.url, key=KEY) as odin:
        outer, inner = odin.traced("outer", input=True, output=True), odin.traced("inner", input=True)
        for decorate in (lambda f: outer(inner(f)), lambda f: outer(other(inner(f))), lambda f: other(outer(inner(other(f))))):
            module = written(kind, decorate)
            assert drive(kind, lambda: module.missing_traced("x")) == "x"
            assert inspect.signature(module.traced) == inspect.signature(module.plain)
            assert typing.get_type_hints(module.traced) == typing.get_type_hints(module.plain)
    spans = there.taken["spans"]
    assert [span["name"] for span in spans] == ["inner", "outer"] * 3
    for below, above in zip(spans[::2], spans[1::2]):
        assert below["parent"] == above["span"] and "parent" not in above and "output" not in below
        assert json.loads(below["input"]) == json.loads(above["input"]) == {"a": "x"} and "x" in above["output"]


def test_a_coroutine_made_from_a_generator_is_still_awaited(saga: Any) -> None:
    there = saga()
    seen: list[Any] = []

    @types.coroutine
    def plain(text: str) -> Any:
        yield from asyncio.sleep(0).__await__()
        seen.append(text)
        return text + "!"

    async def main() -> None:
        with Odin(base_url=there.url, key=KEY) as odin:
            traced: Any = odin.traced("t", output=True)(plain)
            assert inspect.isawaitable(traced("x")) is inspect.isawaitable(plain("x")) is True
            assert inspect.isgeneratorfunction(traced) and await plain("a") == await traced("a") == "a!"

    asyncio.run(main())
    [span] = there.taken["spans"]
    assert span["output"] == "a!" and seen == ["a", "a"]  # what it waited for is no output


# The level of a generator


@pytest.mark.parametrize("begins", ["outside", "inside"])
def test_the_narrowest_level_of_all_steps_holds_for_a_generator(form: Any, client: Any, saga: Any, begins: str) -> None:
    there = saga()
    odin: Odin = client(there.url)
    levels: list[bool] = []

    def work(text: str) -> Iterator[str]:
        with odin.span("over the steps", input=text) as s:
            s.output = text
            s.score("helpful", 1, comment=text)
            for _ in range(4):
                levels.append(_context.lowered())
                with odin.span("in a step", input=text if len(levels) > 1 else None):
                    pass
                yield text

    if form.name == "blocking":
        @odin.traced("a generator", input=True, output=True)
        def stream(text: str) -> Any:
            yield from work(text)

        advance: Any = next
    else:
        @odin.traced("a generator", input=True, output=True)
        async def stream(text: str) -> Any:
            for item in work(text):
                yield item

        def advance(one: Any) -> Any:
            return step(one.__anext__())

    with odin.trace("around", input="content") as around:  # it holds the comments of all until its end
        around.score("of the trace", 1, comment="a comment")
        one = stream(SECRET)
        if begins == "outside":
            advance(one)
        with odin.trace("t", capture="facts"):
            advance(one)
            assert _context.lowered()
        assert not _context.lowered()
        advance(one)
        advance(one)
        if begins == "inside":
            advance(one)
        with pytest.raises((StopIteration, StopAsyncIteration)):
            advance(one)
    flushed(form, odin)
    assert levels == ([False, True, True, True] if begins == "outside" else [True] * 4)
    assert len(there.taken["spans"]) == 2 + 1 + 4 + 1 and there.named()["around"]["input"] == "content"
    comments = {score["name"]: score.get("comment") for score in there.taken["scores"]}
    assert comments == {"of the trace": "a comment", "helpful": None}
    assert all(SECRET.encode() not in seen.body for seen in there.seen)


def test_a_generator_beside_a_block_of_facts_keeps_its_content(form: Any, client: Any, saga: Any) -> None:
    there = saga()
    odin: Odin = client(there.url)

    @odin.traced("a generator", input=True, output=True)
    def stream(text: str) -> Iterator[str]:
        yield text
        form.inside(odin.trace("t", capture="facts"), nothing)  # its own block does not lower it
        yield text

    assert list(stream("x")) == ["x", "x"]
    flushed(form, odin)
    span = there.named()["a generator"]
    assert json.loads(span["input"]) == {"text": "x"} and span["output"] == "xx"
