"""The two forms have the same surface, and the examples of the README and of examples/ do what they say."""

import hashlib
import inspect
import json
import os
import re
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from fake import KEY, Installation, Reply, Seen
from iraven_odin import AsyncOdin, Odin

ROOT = Path(__file__).resolve().parent.parent
# What only one form has, and why.
RENAMED = {"close": "aclose", "__enter__": "__aenter__", "__exit__": "__aexit__"}


def surface(one: Any, path: str, found: dict[str, Any]) -> dict[str, Any]:
    """Every public method behind an object, by its path, with its parameters and its result."""
    for name in dir(one):
        if name.startswith("_") or name in ("http", "base_url"):
            continue
        value = getattr(one, name)
        here = f"{path}.{name}"
        if inspect.ismethod(value):
            signature = inspect.signature(value)
            found[here] = (str(signature.replace(return_annotation=inspect.Signature.empty)), str(signature.return_annotation),
                           inspect.iscoroutinefunction(value), inspect.getdoc(value))
        elif type(value).__module__.startswith("iraven_odin"):
            surface(value, here, found)
    return found


@pytest.fixture(scope="module")
def surfaces() -> tuple[dict[str, Any], dict[str, Any]]:
    both = []
    for one in (Odin(base_url="http://127.0.0.1:1", key=KEY), AsyncOdin(base_url="http://127.0.0.1:1", key=KEY)):
        found = surface(one, "odin", {})
        space = one.space()
        surface(space, "space", found)
        surface(space.table("a"), "table", found)
        surface(space.collection("a"), "collection", found)
        both.append(found)
    return both[0], both[1]


def test_both_forms_have_the_same_surface(surfaces: Any) -> None:
    blocking, later = surfaces
    names = {re.sub(r"[^.]+$", lambda m: RENAMED.get(m[0], m[0]), name) for name in blocking}
    assert names == set(later)
    assert {"odin.admin.users.list", "odin.admin.groups.create", "odin.prompts.get", "space.memory.recall", "odin.huginn.usage.me", "odin.saga.otlp", "space.files.update",
            "space.changes", "table.exec", "collection.query"} <= names
    for name, (parameters, result, waits, _) in blocking.items():
        name = re.sub(r"[^.]+$", lambda m: RENAMED.get(m[0], m[0]), name)
        theirs, their_result, their_wait, doc = later[name]
        assert parameters == theirs and not waits, name
        plain = re.sub(r"\bAsync(?=[A-Z])", "", their_result)
        assert plain == result, name
        # What goes over the network is awaited, or walked through with `async for`.
        local = result in ("Space", "Table", "Collection", "Span", "Stats", "OpenAIOptions", "AnthropicOptions", "ExporterOptions", "Any",
                           "dict[str, str]", "C") or their_result.startswith("AsyncIterator[")
        assert their_wait != local, name
        assert doc, name


def test_every_public_function_says_what_it_does(surfaces: Any) -> None:
    assert [name for name, (*_, doc) in surfaces[0].items() if not doc] == []


# The examples


def reply(value: Any, **headers: str) -> Reply:
    return Reply(body=json.dumps(value), headers={name.replace("_", "-"): text for name, text in headers.items()})


@pytest.fixture
def installation() -> Iterator[Installation]:
    text = {"value": "the first line\n"}

    def write(seen: Seen) -> Reply:
        text["value"] = seen.body.decode()
        return reply({"commit": 2, "file": {"version": 2}})

    chat = reply({"choices": [{"message": {"content": "Yes."}}]})
    events = Reply(body="data: {}\n\n", headers={"content-type": "text/event-stream"})
    one = Installation(
        traces=("GET /saga/v1/traces", lambda s: reply({"traces": [{"id": "trace-1"}], "next_cursor": None})),
        chat=("POST /huginn/v1/chat", lambda s: events if json.loads(s.body).get("stream") else chat),
        spans=("POST /saga/v1/spans", lambda s: Reply(202, json.dumps({"accepted": len(json.loads(s.body)["spans"])}))),
        scores=("POST /saga/v1/scores", lambda s: Reply(201, '{"ids": ["scr_1"]}')),
        usage=("GET /huginn/v1/usage/me", lambda s: reply({"today": {"credits": 5}, "month": {}, "ceilings": []})),
        users=("GET /heimdall/v1/users", lambda s: reply({"users": [{"id": "usr_1", "email": "a@example.com"}], "next_cursor": None})),
        totals=("GET /huginn/v1/usage", lambda s: reply({"rows": [], "next_cursor": None, "totals": {}})),
        prompt=("GET /saga/v1/prompts/", lambda s: reply({"name": "support-answer", "kind": "text", "version": 2, "label": "production",
                                                         "body": "{{customer_name}} asks {{question}}", "variables": [], "config": {}})),
        remember=("POST /muninn/v1/spaces/me/memory", lambda s: reply({"items": []} if b'"q"' in s.body else {"id": "mem_1"})),
        forget=("DELETE /muninn/v1/spaces/me/memory/", lambda s: Reply(204, "")),
        write=("PUT /muninn/v1/spaces/me/files/", write),
        read=("GET /muninn/v1/spaces/me/files/", lambda s: Reply(body=text["value"], headers={
            "odin-version": "1", "odin-file-id": "fil_1", "etag": f'"{hashlib.sha256(text["value"].encode()).hexdigest()}"'})),
        files=("GET /muninn/v1/spaces/me/files", lambda s: reply({"files": [{"path": "a.md", "version": 1}], "next_after": None})),
        sql=("POST /muninn/v1/spaces/me/sql/query", lambda s: reply({"columns": ["name"], "rows": [["x"]], "truncated": False, "version": 1})),
        change=("POST /muninn/v1/spaces/me/sql/exec", lambda s: reply({"version": 2, "commit": 3, "changed": 1})),
        items=("POST /muninn/v1/spaces/me/collections/col_1/items", lambda s: reply({"commit": 4})),
        query=("POST /muninn/v1/spaces/me/collections/col_1/query", lambda s: reply(
            {"items": [{"id": "a", "distance": 0.1, "text": "x", "tags": {}}], "commit": 4})),
        collections=("GET /muninn/v1/spaces/me/collections", lambda s: reply({"collections": [{"path": "docs", "id": "col_1"}]})),
    )
    yield one
    one.close()


def run(code: str, installation: Installation, folder: Path) -> str:
    environment = {**os.environ, "ODIN_BASE_URL": installation.url, "ODIN_KEY": KEY, "PYTHONPATH": str(ROOT / "src")}
    # Most examples keep their client until the program ends.
    result = subprocess.run([sys.executable, "-W", "error", "-W", "ignore::ResourceWarning", "-c", code], capture_output=True, text=True, timeout=60, cwd=folder, env=environment)
    assert result.returncode == 0 and result.stderr == "", result.stdout + result.stderr
    return result.stdout


# A word of each example -> what it asked for, and what it printed.
EXAMPLES: dict[str, tuple[set[str], str]] = {
    "paginate": ({"GET /saga/v1/traces", "POST /huginn/v1/chat/completions"}, "trace-1\n{}\n"),
    "auth.verify": (set(), ""),
    "odin.traced": ({"POST /saga/v1/spans", "POST /saga/v1/scores"}, ""),
    "files.update": ({"GET /muninn/v1/spaces/me/files", "PUT /muninn/v1/spaces/me/files/path%3Anotes%2Ftoday.md",
                      "GET /muninn/v1/spaces/me/files/path%3Anotes%2Ftoday.md", "POST /muninn/v1/spaces/me/sql/query",
                      "POST /muninn/v1/spaces/me/sql/exec", "GET /muninn/v1/spaces/me/collections",
                      "POST /muninn/v1/spaces/me/collections/col_1/items", "POST /muninn/v1/spaces/me/collections/col_1/query"}, "a.md 1\n"),
    "odin.prompts": ({"GET /saga/v1/prompts/support-answer", "POST /saga/v1/spans", "POST /muninn/v1/spaces/me/memory",
                      "POST /muninn/v1/spaces/me/memory/recall", "DELETE /muninn/v1/spaces/me/memory/mem_1"}, ""),
    "odin.admin": ({"GET /heimdall/v1/users", "GET /huginn/v1/usage", "GET /huginn/v1/usage/me"}, "usr_1\n{}\n5\n"),
}


def test_the_examples_of_the_README(installation: Installation, tmp_path: Path) -> None:
    blocks = re.findall(r"```python\n(.*?)```", (ROOT / "README.md").read_text(encoding="utf-8"), re.S)
    assert len(blocks) == len(EXAMPLES)
    for word, (calls, printed) in EXAMPLES.items():
        [code] = [block for block in blocks if word in block]
        installation.seen.clear()
        assert printed in run(code, installation, tmp_path)
        asked = {f"{s.method} {s.url.partition('?')[0]}" for s in installation.seen}
        assert asked == calls, word
        assert {s.headers["authorization"] for s in installation.seen} <= {f"Bearer {KEY}"}


@pytest.mark.parametrize("name, asks, prints", [
    ("trace", "/huginn/v1/chat/completions", "Yes.\nYes.\n"), ("space", "/muninn/v1/spaces/me/files", "a.md\n"),
])
def test_the_files_of_examples(installation: Installation, tmp_path: Path, name: str, asks: str, prints: str) -> None:
    code = (ROOT / "examples" / f"{name}.py").read_text(encoding="utf-8")
    assert prints in run(code, installation, tmp_path)
    assert any(s.url.startswith(asks) for s in installation.seen)
