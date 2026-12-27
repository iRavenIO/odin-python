import ast
import asyncio
import importlib.util
import inspect
import json
import shutil
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx
import pytest

from iraven_odin._http import reveal

ROOT = Path(__file__).resolve().parent.parent
RICH = ROOT / "tests" / "fixtures" / "rich.yaml"
METHODS = {"get", "put", "post", "delete", "options", "head", "patch", "trace"}


def gen(*arguments: object) -> "subprocess.CompletedProcess[str]":
    command = [sys.executable, str(ROOT / "scripts" / "gen.py"), *map(str, arguments)]
    return subprocess.run(command, capture_output=True, text=True, timeout=60)


def build(tmp_path: Path, document: Any, names: Any = None) -> "subprocess.CompletedProcess[str]":
    (tmp_path / "api").mkdir(exist_ok=True)
    (tmp_path / "api" / "rich.yaml").write_text(json.dumps(document), encoding="utf-8")
    if names is not None:
        (tmp_path / "api" / "names.json").write_text(json.dumps(names), encoding="utf-8")
    return gen("--api", tmp_path / "api", "--out", tmp_path / "raw")


def load(file: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"generated_{file.stem}", file)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def redirects(operation: Any) -> bool:
    statuses = operation["responses"].keys()
    return not any(s.startswith("2") for s in statuses) and any(s.startswith("3") for s in statuses)


def rich() -> Any:
    return json.loads(RICH.read_text(encoding="utf-8"))


def small(**operation: Any) -> Any:
    operation = {"operationId": "go", "responses": {"204": {"description": "d"}}, **operation}
    return {"openapi": "3.1.0", "info": {}, "paths": {"/a": {"get": operation}}}


def typecheck(file: Path, version: str) -> None:
    command = [sys.executable, "-m", "mypy", "--strict", "--python-version", version,
               "--cache-dir", str(file.parent / ".mypy_cache"), str(file)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=240, cwd=ROOT)
    assert result.returncode == 0, result.stdout + result.stderr


class Recorder:
    def __init__(self, result: Any = None) -> None:
        self.result = result
        self.calls: list[tuple[str, str, dict[str, Any]]] = []

    def request(self, method: str, path: str, **options: Any) -> Any:
        self.calls.append((method, path, {name: reveal(value) for name, value in options.items()}))
        return self.result


class AsyncRecorder(Recorder):
    async def request(self, method: str, path: str, **options: Any) -> Any:
        return Recorder.request(self, method, path, **options)


def both(module: ModuleType, name: str, result: Any = None, /, **arguments: Any) -> tuple[str, str, dict[str, Any]]:
    """Call the two forms; they must send the same request and give the same result."""
    blocking, later = Recorder(result), AsyncRecorder(result)
    assert getattr(module, name)(blocking, **arguments) == result
    assert asyncio.run(getattr(module, name + "_async")(later, **arguments)) == result
    assert blocking.calls == later.calls
    return blocking.calls[0]


@pytest.fixture(scope="module")
def generated(tmp_path_factory: pytest.TempPathFactory) -> Path:
    tmp_path = tmp_path_factory.mktemp("rich")
    result = build(tmp_path, rich())
    assert result.returncode == 0, result.stderr
    return tmp_path / "raw" / "rich.py"


def test_the_committed_code_is_current() -> None:
    result = gen("--check")
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("api", sorted((ROOT / "api").glob("*.yaml")) + [RICH], ids=lambda p: p.stem)
def test_every_operation_has_both_functions(api: Path, tmp_path: Path) -> None:
    (tmp_path / "api").mkdir()
    shutil.copy(api, tmp_path / "api")
    names = json.loads((ROOT / "api" / "names.json").read_text(encoding="utf-8")).get(api.stem, {})
    (tmp_path / "api" / "names.json").write_text(json.dumps({api.stem: names} if names else {}))
    assert gen("--api", tmp_path / "api", "--out", tmp_path / "raw").returncode == 0
    module = load(tmp_path / "raw" / f"{api.stem}.py")
    document = json.loads(api.read_text(encoding="utf-8"))
    for path, item in document["paths"].items():
        for method in METHODS & item.keys():
            name = item[method].get("operationId") or names[f"{method.upper()} {path}"]
            if redirects(item[method]):
                assert not hasattr(module, name)
                continue
            assert callable(getattr(module, name))
            assert inspect.iscoroutinefunction(getattr(module, name + "_async"))


def test_check_names_changed_missing_and_extra_files(tmp_path: Path) -> None:
    assert build(tmp_path, rich()).returncode == 0
    check = ("--check", "--api", tmp_path / "api", "--out", tmp_path / "raw")
    assert gen(*check).returncode == 0

    document = rich()
    document["paths"]["/rich/v1/ping"]["get"]["operationId"] = "pong"
    (tmp_path / "api" / "rich.yaml").write_text(json.dumps(document), encoding="utf-8")
    before = (tmp_path / "raw" / "rich.py").read_text()
    result = gen(*check)
    assert result.returncode == 1 and "rich.py: differs" in result.stderr
    assert (tmp_path / "raw" / "rich.py").read_text() == before

    assert build(tmp_path, rich()).returncode == 0
    (tmp_path / "raw" / "__init__.py").unlink()
    (tmp_path / "raw" / "other.py").write_text("")
    result = gen(*check)
    assert result.returncode == 1
    assert "__init__.py: missing" in result.stderr and "other.py: extra" in result.stderr


def schema(value: Any) -> Any:
    document = small()
    document["components"] = {"schemas": {"A": value}}
    return document


def answers(content: Any) -> Any:
    return small(responses={"200": {"description": "d", "content": content}})


def parameter(place: str, value: Any, name: str = "x", **more: Any) -> Any:
    return small(parameters=[{"name": name, "in": place, "schema": value, **more}])


TEXT = {"type": "string"}
NO_ID = {"openapi": "3.1.0", "info": {}, "paths": {"/a": {"get": {"responses": {}}}}}
TWICE = {"openapi": "3.1.0", "info": {}, "paths": {"/a": {"get": small()["paths"]["/a"]["get"],
                                                          "put": small()["paths"]["/a"]["get"]}}}
UNDECLARED = {"openapi": "3.1.0", "info": {}, "paths": {"/a/{id}": small()["paths"]["/a"]}}
FAILURES = {
    "no operationId": (NO_ID, '$.paths["/a"].get: an operation without operationId, and without a line in names.json'),
    "used twice": (TWICE, "put.operationId: the name 'go' is already taken"),
    "not an identifier": (small(operationId="do-it"), "operationId: 'do-it' is not a plain identifier"),
    "async clash": ({**TWICE, "paths": {"/a": {"get": small()["paths"]["/a"]["get"],
                    "put": small(operationId="go_async")["paths"]["/a"]["get"]}}}, "already taken"),
    "not": (schema({"not": TEXT}), "$.components.schemas.A.not: unsupported construct 'not'"),
    "nested allOf": (schema({"type": "object", "properties": {"b": {"allOf": []}}}), "A.properties.b.allOf"),
    "anyOf null": (schema({"anyOf": [TEXT, {"type": "null"}]}), "A.anyOf"),
    "two types": (schema({"type": ["string", "array"]}), "A.type: unsupported type"),
    "two types and an enum": (schema({"type": ["string", "integer"], "enum": ["a"]}), "A.type: unsupported type"),
    "number enum": (schema({"type": "integer", "enum": [1]}), "A.enum"),
    "text enum of a boolean": (schema({"type": "string", "enum": [True]}), "A.enum"),
    "boolean enum of a text": (schema({"type": "boolean", "enum": ["true"]}), "A.enum"),
    "boolean enum of a number": (schema({"type": "boolean", "enum": [1]}), "A.enum"),
    "other ref": (schema({"$ref": "#/components/parameters/p"}), "A.$ref"),
    "undeclared path": (UNDECLARED, "undeclared path parameter 'id'"),
    "cookie": (parameter("cookie", TEXT), "get.parameters[0]"),
    "object parameter": (parameter("query", {"type": "object"}), "parameters[0].schema"),
    "taken argument": (parameter("query", TEXT, name="body"), "cannot be used"),
    "form without fields": (small(requestBody={"content": {"application/x-www-form-urlencoded": {"schema": {"type": "object"}}}}),
                            'requestBody.content["application/x-www-form-urlencoded"].schema'),
    "form with a list": (small(requestBody={"content": {"application/x-www-form-urlencoded": {"schema": {
        "type": "object", "properties": {"a": {"type": "array", "items": TEXT}}}}}, "required": True}), "schema.properties.a"),
    "parts without fields": (small(requestBody={"content": {"multipart/form-data": {"schema": {"type": "object"}}}}),
                             'requestBody.content["multipart/form-data"].schema'),
    "optional form": (small(requestBody={"content": {"application/x-www-form-urlencoded": {"schema": {
        "type": "object", "properties": {"a": TEXT}}}}}), "must be required"),
    "two bodies": (small(requestBody={"content": {"application/json": {}, "text/plain": {}}}), "more than one media type"),
    "JSON and binary": (answers({"application/json": {}, "image/png": {}}), "responses.200.content: "),
    "events and binary": (answers({"text/event-stream": {}, "image/png": {}}), "responses.200.content: "),
    "events that are objects": (answers({"text/event-stream": {"schema": {"type": "object"}}}), "text/event-stream"),
    "unknown answer": (small(responses={"200": {"$ref": "#/components/responses/No"}}), "responses.200.$ref"),
    "answer elsewhere": (small(responses={"200": {"$ref": "#/components/schemas/A"}}), "responses.200.$ref"),
    "number const": (schema({"const": 1}), "A.const"),
    "null const": (schema({"const": None}), "A.const"),
    "const of another type": (schema({"type": "integer", "const": "a"}), "A.const"),
    "const and enum": (schema({"type": "string", "const": "a", "enum": ["a"]}), "A.enum"),
    "nullable without type": (schema({"nullable": True}), "A.nullable"),
    "nullable text": (schema({"type": "string", "nullable": "yes"}), "A.nullable"),
    "nullable false": (schema({"type": ["string", "null"], "nullable": False}), "A.nullable"),
    "required as text": (parameter("query", TEXT, required="true"), "parameters[0].required: expected true or false"),
    "required as a number": (parameter("query", TEXT, required=1), "parameters[0].required"),
    "body required as text": (small(requestBody={"content": {"application/json": {}}, "required": "true"}),
                              "requestBody.required: expected true or false"),
    "form required as text": (small(requestBody={"content": {"application/x-www-form-urlencoded": {"schema": {
        "type": "object", "properties": {"a": TEXT}}}}, "required": "true"}), "requestBody.required"),
    "required fields as text": (schema({"type": "object", "properties": {"a": TEXT}, "required": "a"}), "A.required"),
    "required fields as true": (schema({"type": "object", "properties": {"a": TEXT}, "required": True}), "A.required"),
    "deprecated as text": (small(deprecated="no"), "get.deprecated"),
    "summary as a number": (small(summary=1), "get.summary"),
    "description as a list": (schema({"type": "string", "description": ["a"]}), "A.description"),
    "type as an object": (schema({"type": {}}), "A.type"),
    "type as a list of objects": (schema({"type": [{}]}), "A.type"),
    "no types": (schema({"type": []}), "A.type"),
    "minimum as text": (schema({"type": "integer", "minimum": "1"}), "A.minimum"),
    "further fields as text": (schema({"type": "object", "additionalProperties": "false"}), "A.additionalProperties"),
    "tags as text": (small(tags="a"), "get.tags"),
    "empty oneOf": (schema({"oneOf": []}), "A.oneOf"),
    "oneOf and more": (schema({"type": "string", "oneOf": [TEXT]}), "A.type: unsupported construct"),
    "oneOf in a parameter": (parameter("query", {"oneOf": [TEXT, {"type": "integer"}]}), "parameters[0].schema"),
    "braces in the middle": (parameter("query", TEXT, name="a-{name}-b"), "parameters[0]"),
    "required pattern header": (parameter("header", TEXT, name="A-{name}", required=True), "parameters[0]"),
    "callbacks": (small(callbacks={}), "get.callbacks"),
    "schema name": (schema(TEXT) | {"components": {"schemas": {"a-b": TEXT}}}, "not a plain identifier"),
}


@pytest.mark.parametrize("document, message", FAILURES.values(), ids=FAILURES.keys())
def test_the_generator_fails_and_names_the_place(tmp_path: Path, document: Any, message: str) -> None:
    result = build(tmp_path, document)
    assert result.returncode == 1
    assert "rich.yaml: " in result.stderr and message in result.stderr
    assert not (tmp_path / "raw").exists()


def test_a_key_written_twice_fails(tmp_path: Path) -> None:
    (tmp_path / "api").mkdir()
    (tmp_path / "api" / "rich.yaml").write_text('{"openapi": "3.1.0", "paths": {}, "paths": {}}')
    result = gen("--api", tmp_path / "api", "--out", tmp_path / "raw")
    assert result.returncode == 1 and "'paths' appears twice" in result.stderr


def test_a_value_in_a_path_is_encoded(generated: Path) -> None:
    module = load(generated)
    for value, encoded in {"../x": "..%2Fx", "a/b": "a%2Fb", "...": "...",
                           "a b?c#d%": "a%20b%3Fc%23d%25"}.items():
        _, path, _ = both(module, "deleteFile", name=value)
        assert path == f"/rich/v1/files/{encoded}"
        assert httpx.URL("http://host" + path).raw_path.decode() == path
    for value in ("", ".", ".."):
        with pytest.raises(ValueError):
            module.deleteFile(Recorder(), name=value)


def test_what_is_sent(generated: Path) -> None:
    module = load(generated)
    listing: dict[str, Any] = {"items": [], "next_cursor": None}
    assert both(module, "listItems", listing, space_id="s", from_="small", dry_run=False) == (
        "GET", "/rich/v1/spaces/s/items",
        {"answer": "json", "query": {"from": "small"}, "headers": {"dryRun": "false"}},
    )
    _, _, options = both(module, "listItems", listing, space_id="s", from_="large", dry_run=True,
                         cursor="c", limit=2, tag=["a", "b"], odin_user="u")
    assert options["query"] == {"from": "large", "cursor": "c", "limit": 2, "tag": ["a", "b"]}
    assert options["headers"] == {"dryRun": "true", "Odin-User": "u"}

    item = {"id": "1", "from": "me", "note": None}
    assert both(module, "createItem", item, space_id="s", body=item)[2] == {"answer": "json", "json": item}
    assert both(module, "readFile", b"\x00", name="f")[2] == {"answer": "bytes"}
    assert both(module, "writeFile", name="f", body=b"1")[2] == {
        "answer": "none", "content": b"1", "headers": {"Content-Type": "application/octet-stream"},
    }
    assert both(module, "writeFile", name="f")[2] == {"answer": "none", "content": None, "headers": {}}
    assert both(module, "ping")[2] == {"answer": "json"}


@pytest.mark.parametrize("version", ["3.10", "3.13"])
def test_the_generated_code_passes_mypy_strict(generated: Path, version: str) -> None:
    typecheck(generated, version)


def test_the_types_are_checked(generated: Path, tmp_path: Path) -> None:
    """A wrong use is an error, so the types are not all Any."""
    shutil.copy(generated, tmp_path / "rich.py")
    (tmp_path / "use.py").write_text(
        "from iraven_odin._http import Http\nimport rich\n\n"
        "def use(http: Http) -> None:\n"
        "    item = rich.createItem(http, space_id='s', body={'id': '1', 'from': 'a', 'note': None})\n"
        "    item['nothing']\n"
        "    rich.createItem(http, space_id='s', body={'id': '1'})\n"
    )
    command = [sys.executable, "-m", "mypy", "--strict", "--cache-dir", str(tmp_path / "cache"),
               str(tmp_path / "use.py")]
    result = subprocess.run(command, capture_output=True, text=True, timeout=240, cwd=ROOT)
    assert "[typeddict-item]" in result.stdout and "Missing keys" in result.stdout
    assert "Found 2 errors" in result.stdout, result.stdout


def test_text_cannot_break_out_of_the_source(tmp_path: Path) -> None:
    nasty = 'a"""\'\'\'\nraise SystemExit(1)\n#\\'
    document = small(summary=nasty, description=nasty, parameters=[
        {"name": 'q"\nraise', "in": "query", "schema": {"type": "string", "enum": [nasty]}},
    ], requestBody={"required": True, "content": {'application/x"\n': {}}})
    document["info"] = {"title": nasty}
    document["components"] = {"schemas": {
        "A": {"type": "object", "description": nasty,
              "properties": {nasty: {"type": "string", "enum": [nasty]}}},
    }}
    document["paths"] = {'/a"\n)#': document["paths"]["/a"]}
    result = build(tmp_path, document)
    assert result.returncode == 0, result.stderr
    file = tmp_path / "raw" / "rich.py"
    tree = ast.parse(file.read_text(encoding="utf-8"))
    assert not any(isinstance(node, ast.Raise) and "SystemExit" in ast.dump(node) for node in ast.walk(tree))
    module = load(file)
    assert module.go.__doc__ is not None and "raise SystemExit(1)" in module.go.__doc__
    _, path, options = both(module, "go", q_raise=nasty, body=b"")
    assert path == '/a"\n)#' and options["query"] == {'q"\nraise': nasty}
    typecheck(file, "3.13")


NAMELESS = {"openapi": "3.1.0", "info": {}, "paths": {
    "/a": {"get": {"responses": {"204": {}}}}, "/b": {"get": {"operationId": "b", "responses": {"204": {}}}}}}


def test_a_name_from_the_table(tmp_path: Path) -> None:
    result = build(tmp_path, NAMELESS, {"rich": {"GET /a": "a"}})
    assert result.returncode == 0, result.stderr
    assert callable(load(tmp_path / "raw" / "rich.py").a)


@pytest.mark.parametrize("names, message", [
    ({}, '$.paths["/a"].get: an operation without operationId, and without a line in names.json'),
    ({"rich": {"GET /a": "a", "GET /c": "c"}}, "names.json: 'GET /c' is not an operation"),
    ({"rich": {"GET /a": "a", "GET /b": "b"}}, "names.json: 'GET /b' has its own operationId"),
    ({"rich": {"GET /a": "b"}}, "the name 'b' is already taken"),
    ({"rich": {"GET /a": "a-b"}}, "not a plain identifier"),
    ({"rich": {"GET /a": 1}}, "not a plain identifier"),
    ({"rich": {"GET /a": "a"}, "poor": {"GET /a": "a"}}, "names.json: no description of 'poor'"),
], ids=["no name", "gone", "own name", "same name", "bad name", "number", "gone product"])
def test_the_table_of_names_fails(tmp_path: Path, names: Any, message: str) -> None:
    result = build(tmp_path, NAMELESS, names)
    assert result.returncode == 1 and message in result.stderr, result.stderr
    assert not (tmp_path / "raw").exists()


def both_answers(content: Any) -> Any:
    return {"description": "d", "content": content}


FORM = "application/x-www-form-urlencoded"
REAL: Any = {
    "openapi": "3.1.0", "info": {}, "paths": {
        "/shared": {"get": {"operationId": "shared", "responses": {
            "200": {"$ref": "#/components/responses/Good"}, "default": {"$ref": "#/components/responses/Bad"}}}},
        "/again": {"get": {"operationId": "again", "responses": {
            "200": {"$ref": "#/components/responses/Good"}, "default": {"$ref": "#/components/responses/Bad"}}}},
        "/form": {"post": {"operationId": "form", "responses": {"204": {}}, "requestBody": {
            "required": True, "content": {FORM: {"schema": {
                "type": "object", "required": ["kind"],
                "properties": {"kind": {"type": "string", "enum": ["a", "b"]}, "n": {"type": "integer"}}}}}}}},
        "/parts": {"post": {"operationId": "parts", "responses": {"204": {}}, "requestBody": {
            "required": True, "content": {"multipart/form-data": {"schema": {
                "type": "object", "required": ["changes"],
                "properties": {"changes": {"type": "array", "items": {"type": "string"}}},
                "additionalProperties": {"type": "string", "format": "binary"}}}}}}},
        "/chat": {"post": {"operationId": "chat", "responses": {"200": both_answers({
            "application/json": {"schema": {"type": "object"}}, "text/event-stream": {"schema": {"type": "string"}}})}}},
        "/live": {"get": {"operationId": "live", "responses": {"200": both_answers({"text/event-stream": {}})}}},
        "/media": {"get": {"operationId": "media", "responses": {
            "200": both_answers({"image/png": {}, "image/jpeg": {}}), "206": both_answers({"image/png": {}})}}},
        "/otlp": {"post": {"operationId": "otlp", "requestBody": {"required": True, "content": {
            "application/x-protobuf": {"schema": {"type": "string", "format": "binary"}},
            "application/json": {"schema": {"type": "object"}}}}, "responses": {"202": both_answers({
                "application/x-protobuf": {}, "application/json": {"schema": {"type": "object"}}})}}},
        "/tags": {"post": {"operationId": "tags", "responses": {"204": {}}, "parameters": [
            {"name": "Odin-Tag-{name}", "in": "header", "schema": {"type": "string"}},
            {"name": "tag.{name}", "in": "query", "schema": {"type": "string"}},
            {"name": "Idempotency-Key", "in": "header", "schema": {"type": "string"}}]}},
    },
    "components": {
        "responses": {
            "Good": both_answers({"application/json": {"schema": {"$ref": "#/components/schemas/Thing"}}}),
            "Bad": both_answers({"application/json": {"schema": {
                "type": "object", "properties": {"error": {"type": "object", "properties": {"code": {"type": "string"}}}}}}}),
        },
        "schemas": {"Thing": {
            "type": "object",
            "required": ["yes", "state", "when", "pick", "maybe", "many"],
            "properties": {
                "yes": {"const": True}, "only": {"type": "boolean", "enum": [True]}, "state": {"type": "string", "const": "installed"},
                "when": {"type": "string", "nullable": True},
                "pick": {"oneOf": [{"type": "string", "enum": ["all"]}, {"type": "array", "items": {"type": "string"}}]},
                "maybe": {"oneOf": [{"$ref": "#/components/schemas/Other"}, {"type": "null"}]},
                "shape": {"oneOf": [{"type": "object", "properties": {"a": {"type": "string"}}},
                                    {"type": "object", "properties": {"b": {"type": "string"}}}]},
                "many": {"type": "array"}, "either": {"type": ["number", "string", "null"]},
            }, "additionalProperties": {"type": "integer"}},
            "Other": {"type": "object", "properties": {"id": {"type": "string"}}}},
    },
}


@pytest.fixture(scope="module")
def real(tmp_path_factory: pytest.TempPathFactory) -> Path:
    tmp_path = tmp_path_factory.mktemp("real")
    result = build(tmp_path, REAL)
    assert result.returncode == 0, result.stderr
    return tmp_path / "raw" / "rich.py"


def test_const_nullable_oneof_and_open_objects(real: Path, tmp_path: Path) -> None:
    fields = load(real).Thing.__annotations__
    shown = {name: getattr(value, "__forward_arg__", value) for name, value in fields.items()}
    assert shown == {
        "yes": "_t.Literal[True]", "only": "_NotRequired[_t.Literal[True]]", "state": "_t.Literal['installed']", "when": "str | None",
        "pick": "_t.Literal['all'] | list[str]", "maybe": "Other | None",
        "shape": "_NotRequired[ThingShape1 | ThingShape2]", "many": "list[_t.Any]", "either": "_NotRequired[float | str | None]",
    }


def test_protobuf_beside_json_is_left_to_its_own_libraries(real: Path) -> None:
    assert both(load(real), "otlp", body={"a": 1})[2] == {"answer": "json", "json": {"a": 1}}


def test_a_shared_answer_gives_one_type(real: Path) -> None:
    source = real.read_text(encoding="utf-8")
    assert "def shared(http: _http.Http) -> Thing:" in source and "def again(http: _http.Http) -> Thing:" in source
    assert source.count("BadAnswer = ") == 1


def test_form_bodies(real: Path) -> None:
    module = load(real)
    assert both(module, "form", body={"kind": "a", "n": 1})[2] == {"answer": "none", "form": {"kind": "a", "n": 1}}
    files = [("p1", b"1"), ("p2", b"2")]
    assert both(module, "parts", body={"changes": ["x"]}, parts=files)[2] == {
        "answer": "none", "parts": ({"changes": ["x"]}, files)}
    assert both(module, "parts", body={"changes": []})[2] == {"answer": "none", "parts": ({"changes": []}, ())}


def test_streams_are_functions_of_their_own(real: Path) -> None:
    module = load(real)
    source = real.read_text(encoding="utf-8")
    for name, answer in {"chat": "json", "chat_stream": "events", "live": "events",
                         "media": "bytes", "media_stream": "stream"}.items():
        assert both(module, name)[2]["answer"] == answer
    assert not hasattr(module, "live_stream")
    assert "def live(http: _http.Http) -> _http.EventStream:" in source
    assert "async def live_async(http: _http.AsyncHttp) -> _http.AsyncEventStream:" in source
    assert "def media_stream(http: _http.Http) -> _http.ByteStream:" in source


def test_a_parameter_with_a_name_to_choose_and_a_declared_idempotency_key(real: Path) -> None:
    module = load(real)
    assert both(module, "tags", odin_tag={"feature": "x"}, tag={"a": "b"}, idempotency_key="k")[2] == {
        "answer": "none", "idempotent": True, "query": {"tag.a": "b"}, "headers": {"Odin-Tag-feature": "x", "Idempotency-Key": "k"}}
    assert "idempotent" not in both(module, "chat")[2]


def test_the_real_constructs_pass_mypy_strict(real: Path) -> None:
    typecheck(real, "3.10")


def test_the_changes_of_one_file_can_be_tried_alone() -> None:
    mutate = load(ROOT / "scripts" / "mutate.py")
    assert mutate.chosen([]) == mutate.CHANGES
    assert {file.name for _, file, _, _ in mutate.chosen(["_net.py", "_wire.py"])} == {"_net.py", "_wire.py"}
    some = mutate.chosen(["closed:"])
    assert some == [change for change in mutate.CHANGES if change[0].startswith("closed:")] and some
    with pytest.raises(SystemExit, match="_nte.py"):
        mutate.chosen(["_net.py", "_nte.py"])


def test_an_operation_that_only_redirects_is_left_out(tmp_path: Path) -> None:
    document = small()
    document["paths"]["/go"] = {"get": {"operationId": "away", "responses": {"302": {}, "400": {}}}}
    result = build(tmp_path, document)
    assert result.returncode == 0, result.stderr
    assert "left out rich GET /go: it answers with a redirect only" in result.stdout
    module = load(tmp_path / "raw" / "rich.py")
    assert callable(module.go) and not hasattr(module, "away") and not hasattr(module, "away_async")
