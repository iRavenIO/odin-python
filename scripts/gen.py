"""Write src/iraven_odin/raw/ from the descriptions in api/. Standard library only.

    python scripts/gen.py            write the modules
    python scripts/gen.py --check    fail if src/iraven_odin/raw/ differs from what would be written

The descriptions are OpenAPI 3.1 in the JSON form of YAML. Only the constructs named in
the descriptions of Odin are supported; anything else stops the run with the place named.
api/names.json names the operations whose description has no operationId yet.
"""

from __future__ import annotations

import argparse
import json
import keyword
import re
import sys
import tempfile
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
METHODS = ("get", "put", "post", "delete", "options", "head", "patch", "trace")
IDENTIFIER = re.compile(r"[A-Za-z][A-Za-z0-9_]*")
PLACEHOLDER = re.compile(r"\{([^{}]*)\}")
FORM, PARTS = "application/x-www-form-urlencoded", "multipart/form-data"
# Names that generated code uses itself; a schema or an operation may not take them.
RESERVED = {"str", "int", "float", "bool", "bytes", "list", "dict", "object", "annotations", "sys"}
# Keywords of a schema that say nothing about the Python type.
NOTES = {
    "description", "title", "default", "example", "examples", "format", "deprecated",
    "readOnly", "writeOnly", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum",
    "multipleOf", "minLength", "maxLength", "pattern", "minItems", "maxItems",
    "uniqueItems", "minProperties", "maxProperties",
}
# What the notes and the common fields must be, so that a slip such as "true" for true is seen.
TRUE_OR_FALSE = "true or false"
WRITTEN_AS: dict[str, tuple[Any, str]] = {
    **dict.fromkeys(("description", "title", "summary", "format", "pattern", "name", "in"), (str, "text")),
    **dict.fromkeys(("deprecated", "readOnly", "writeOnly", "uniqueItems"), (bool, TRUE_OR_FALSE)),
    **dict.fromkeys((k for k in NOTES if re.match("min|max|exclusive|multiple", k)), ((int, float), "a number")),
    "tags": (list, "a list"),
    "additionalProperties": ((bool, dict), "true, false or a schema"),
}
SCALARS = {"string": "str", "integer": "int", "number": "float", "boolean": "bool"}
TEXT = """def _text(value: object) -> str:
    if isinstance(value, bool):
        return 'true' if value else 'false'
    return str(value)
"""
SEGMENT = """def _segment(value: object) -> str:
    text = _quote(_text(value), safe='')
    # Servers read "." and ".." as steps in the path, their encoded forms too.
    if text in ('', '.', '..'):
        raise ValueError('a value in a path must not be empty, "." or ".."')
    return text
"""


class GenError(Exception):
    pass


def at(where: str, key: object) -> str:
    text = str(key)
    return f"{where}.{text}" if re.fullmatch(r"[A-Za-z0-9_$-]+", text) else f"{where}[{json.dumps(text)}]"


def fail(where: str, message: str) -> GenError:
    return GenError(f"{where}: {message}")


def without_protobuf(content: dict[str, Any]) -> dict[str, Any]:
    """Beside JSON, protobuf is a second form of the same message, for the libraries that speak it."""
    return {m: v for m, v in content.items() if m != "application/x-protobuf" or "application/json" not in content}


def mapping(value: Any, where: str, allowed: set[str] | None = None) -> dict[str, Any]:
    """The value as an object, with no key outside `allowed` (extensions `x-` pass)."""
    if not isinstance(value, dict):
        raise fail(where, "expected an object")
    if allowed is not None:
        for key in value:
            if key not in allowed and not key.startswith("x-"):
                raise fail(at(where, key), f"unsupported construct {key!r}")
            kind, words = WRITTEN_AS.get(key, (object, ""))
            if not isinstance(value[key], kind) or (words == "a number" and isinstance(value[key], bool)):
                raise fail(at(where, key), f"expected {words}")
    return value


def flag(owner: dict[str, Any], where: str) -> bool:
    """Whether a parameter or a body is required."""
    value = owner.get("required", False)
    if not isinstance(value, bool):
        raise fail(at(where, "required"), f"expected {TRUE_OR_FALSE}")
    return value


def array(value: Any, where: str) -> list[Any]:
    if not isinstance(value, list):
        raise fail(where, "expected an array")
    return value


def safe(name: str) -> str:
    return name + "_" if keyword.iskeyword(name) else name


def snake(name: str) -> str:
    text = re.sub(r"[^A-Za-z0-9]+", "_", name)
    text = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", text)
    text = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", text)
    return text.lower().strip("_")


def pascal(name: str) -> str:
    return "".join(part[:1].upper() + part[1:] for part in re.split(r"[^A-Za-z0-9]+", name))


def union(types: list[str]) -> str:
    unique = list(dict.fromkeys(types))
    if "_t.Any" in unique:
        return "_t.Any"
    if "None" in unique:
        unique.remove("None")
        unique.append("None")
    return " | ".join(unique)


class Module:
    """One description, turned into the source of one module."""

    def __init__(self, document: Any, names: Any = None) -> None:
        top = {"openapi", "info", "paths", "components", "servers", "tags", "security", "externalDocs"}
        self.document = mapping(document, "$", top)
        version = self.document.get("openapi")
        if not isinstance(version, str) or not version.startswith("3.1."):
            raise fail("$.openapi", "only OpenAPI 3.1 is supported")
        components = mapping(self.document.get("components", {}), "$.components", {"schemas", "responses", "securitySchemes"})
        self.schemas = mapping(components.get("schemas", {}), "$.components.schemas")
        self.answers = mapping(components.get("responses", {}), "$.components.responses")
        self.shared: dict[str, dict[str, str]] = {}  # a shared answer -> its kinds and types
        self.table = mapping({} if names is None else names, "names.json")
        self.types: dict[str, str] = {}  # name -> the statement that defines it
        self.names: set[str] = set()  # every module-level name taken
        self.operations: list[str] = []
        self.described: set[str] = set()
        self.left_out: list[str] = []
        self.refs: dict[str, str] = {}

    def claim(self, name: str, where: str) -> str:
        if not IDENTIFIER.fullmatch(name):
            raise fail(where, f"{name!r} is not a plain identifier")
        name = safe(name)
        if name in RESERVED or name in self.names:
            raise fail(where, f"the name {name!r} is already taken")
        self.names.add(name)
        return name

    def source(self) -> str:
        for key in self.schemas:
            self.refs[key] = self.claim(key, at("$.components.schemas", key))
        for key, schema in self.schemas.items():
            self.component(self.refs[key], schema, at("$.components.schemas", key))
        self.paths()
        head = (
            "# Generated by scripts/gen.py. Do not edit.\n"
            "from __future__ import annotations\n\n"
            "import sys\n"
            "import typing as _t\n"
            "from urllib.parse import quote as _quote\n\n"
            "from iraven_odin import _http\n\n"
            "if sys.version_info >= (3, 11):\n"
            "    from typing import NotRequired as _NotRequired\n"
            "elif _t.TYPE_CHECKING:\n"
            "    # Only a type checker reads the name: the annotations that use it are strings.\n"
            "    from typing_extensions import NotRequired as _NotRequired\n"
        )
        helpers = []
        if any("_text(" in op or "_segment(" in op for op in self.operations):
            helpers.append(TEXT)
        if any("_segment(" in op for op in self.operations):
            helpers.append(SEGMENT)
        return "\n\n".join([head, *self.types.values(), *helpers, *self.operations])

    # Schemas

    def component(self, name: str, schema: Any, where: str) -> None:
        schema = mapping(schema, where)
        if schema.get("type") == "object" and "properties" in schema and "nullable" not in schema:
            self.typed_dict(name, schema, where)
        else:
            expression = self.type_of(schema, where, name + "Item")
            self.types[name] = f"{name}: _t.TypeAlias = {expression!r}\n"

    def type_of(self, schema: Any, where: str, hint: str) -> str:
        """The type expression of a schema; inline objects become a TypedDict named `hint`."""
        schema = mapping(schema, where)
        if "$ref" in schema:
            mapping(schema, where, NOTES | {"$ref"})
            ref = schema["$ref"]
            prefix = "#/components/schemas/"
            if not isinstance(ref, str) or not ref.startswith(prefix) or ref[len(prefix):] not in self.refs:
                raise fail(at(where, "$ref"), f"unsupported or unknown reference {ref!r}")
            return self.refs[ref[len(prefix):]]
        if "oneOf" in schema:
            mapping(schema, where, NOTES | {"oneOf"})
            choices = array(schema["oneOf"], at(where, "oneOf"))
            if not choices:
                raise fail(at(where, "oneOf"), "no alternatives")
            return union([part for index, choice in enumerate(choices, 1) for part in
                          self.alternative(choice, f"{at(where, 'oneOf')}[{index - 1}]", f"{hint}{index}")])
        if "const" in schema:
            mapping(schema, where, NOTES | {"type", "const"})
            value = schema["const"]
            if not isinstance(value, (str, bool)):
                raise fail(at(where, "const"), "a const must be a string or a boolean")
            if schema.get("type", "string" if isinstance(value, str) else "boolean") != (
                "string" if isinstance(value, str) else "boolean"
            ):
                raise fail(at(where, "const"), "a const of another type than the schema")
            return f"_t.Literal[{value!r}]"
        mapping(schema, where, NOTES | {"type", "enum", "items", "properties", "required", "additionalProperties",
                                        "nullable"})
        if "nullable" in schema and (schema["nullable"] is not True or "type" not in schema):
            raise fail(at(where, "nullable"), "'nullable' must be true and stand beside a type")
        if "type" not in schema:
            for key in schema:
                if key in ("enum", "items", "properties", "required", "additionalProperties"):
                    raise fail(at(where, key), f"{key!r} without a type")
            return "_t.Any"
        declared = schema["type"]
        kinds = declared if isinstance(declared, list) else [declared]
        if not kinds or not all(isinstance(k, str) for k in kinds):
            raise fail(at(where, "type"), f"unsupported type {declared!r}")
        rest = [k for k in kinds if k != "null"]
        nullable = len(rest) < len(kinds) or "nullable" in schema
        if not rest:
            return "None"
        if len(rest) > 1 and all(k in SCALARS for k in rest) and not schema.keys() & {
            "enum", "items", "properties", "required", "additionalProperties"
        }:
            return union([SCALARS[k] for k in rest] + ["None"] * nullable)
        # A list among several types: "a text or these items", or any JSON that is not a number.
        if len(rest) > 1 and "array" in rest and ("items" in schema or "object" in rest) and not schema.keys() & {
            "enum", "properties", "required", "additionalProperties"
        } and all(k in (*SCALARS, "object", "array") for k in rest):
            parts = []
            for k in rest:
                if k == "array":
                    parts.append(f"list[{self.type_of(schema.get('items', {}), at(where, 'items'), hint + 'Item')}]")
                else:
                    parts.append("dict[str, _t.Any]" if k == "object" else SCALARS[k])
            return union(parts + ["None"] * nullable)
        if len(rest) != 1 or rest[0] not in (*SCALARS, "object", "array"):
            raise fail(at(where, "type"), f"unsupported type {declared!r}")
        kind = rest[0]
        belongs = {"enum": "string", "items": "array", "properties": "object",
                   "required": "object", "additionalProperties": "object"}
        for key, owner in belongs.items():
            if key in schema and kind != owner and (key, kind) != ("enum", "boolean"):
                raise fail(at(where, key), f"unsupported {key!r} on type {kind!r}")
        if "enum" in schema:
            values = array(schema["enum"], at(where, "enum"))
            some = [v for v in values if v is not None]
            fits = all(type(v) is (str if kind == "string" else bool) for v in some)
            if not some or not fits or (None in values and not nullable):
                raise fail(at(where, "enum"), "an enum must list values of its type, and null only if the type allows it")
            result = f"_t.Literal[{', '.join(map(repr, some))}]"
            nullable = None in values
        elif kind == "array":
            result = f"list[{self.type_of(schema.get('items', {}), at(where, 'items'), hint + 'Item')}]"
        elif kind == "object":
            extra = schema.get("additionalProperties", True)
            if "properties" in schema:
                result = self.claim(hint, where)
                self.typed_dict(result, schema, where)
            elif "required" in schema:
                raise fail(at(where, "required"), "'required' without properties")
            elif isinstance(extra, bool):
                result = "dict[str, _t.Any]"
            else:
                result = f"dict[str, {self.type_of(extra, at(where, 'additionalProperties'), hint + 'Value')}]"
        else:
            result = SCALARS[kind]
        return union([result, "None"]) if nullable else result

    def alternative(self, schema: Any, where: str, hint: str) -> list[str]:
        """The types of one alternative of a oneOf; the ones that may be null stay apart."""
        expression = self.type_of(schema, where, hint)
        return [expression[: -len(" | None")], "None"] if expression.endswith(" | None") else [expression]

    def typed_dict(self, name: str, schema: dict[str, Any], where: str) -> None:
        mapping(schema, where, NOTES | {"type", "properties", "required", "additionalProperties", "nullable"})
        extra = schema.get("additionalProperties", True)
        if not isinstance(extra, bool):
            # A TypedDict cannot say this: such fields arrive, and the type does not name them.
            self.type_of(extra, at(where, "additionalProperties"), name + "Value")
        properties = mapping(schema["properties"], at(where, "properties"))
        required = array(schema.get("required", []), at(where, "required"))
        for key in required:
            if not isinstance(key, str) or key not in properties:
                raise fail(at(where, "required"), f"{key!r} is not a property")
        fields = []
        for key, value in properties.items():
            expression = self.type_of(value, at(at(where, "properties"), key), name + pascal(key))
            if key not in required:
                expression = f"_NotRequired[{expression}]"
            # The keys are the names on the wire, so they stay as written, keywords too.
            fields.append(f"    {key!r}: {expression!r},\n")
        self.types[name] = f"{name} = _t.TypedDict({name!r}, {{\n{''.join(fields)}}})\n"

    # Operations

    def paths(self) -> None:
        for path, item in mapping(self.document.get("paths", {}), "$.paths").items():
            where = at("$.paths", path)
            item = mapping(item, where, {*METHODS, "parameters", "summary", "description"})
            shared = self.parameters(item, where)
            for method in METHODS:
                if method in item:
                    self.operation(path, method, item[method], shared, at(where, method))
        for line in self.table:
            if line not in self.described:
                raise GenError(f"names.json: {line!r} is not an operation")

    def parameters(self, owner: dict[str, Any], where: str) -> dict[tuple[str, str], tuple[dict[str, Any], str]]:
        found: dict[tuple[str, str], tuple[dict[str, Any], str]] = {}
        where = at(where, "parameters")
        for index, value in enumerate(array(owner.get("parameters", []), where)):
            here = f"{where}[{index}]"
            allowed = {"name", "in", "required", "schema", "description", "deprecated", "example", "examples"}
            value = mapping(value, here, allowed)
            name, place = value.get("name"), value.get("in")
            if not isinstance(name, str) or place not in ("path", "query", "header") or "schema" not in value:
                raise fail(here, "a parameter needs a name, a schema and 'in' of path, query or header")
            if "{" in name and (place == "path" or flag(value, here)
                                or not re.fullmatch(r"[A-Za-z0-9-]+[-.]\{[a-z]+\}", name)
                                or value["schema"].get("type") != "string"):
                raise fail(here, "a name with a part to choose needs that part at the end, and must be optional text")
            if (name, place) in found:
                raise fail(here, f"parameter {name!r} is declared twice")
            found[name, place] = (value, here)
        return found

    def parameter_type(self, schema: Any, place: str, where: str) -> str:
        """Scalars and enums anywhere; a list of them in the query only."""
        schema = mapping(schema, where)
        target, seen = schema, set()
        while "$ref" in target:
            self.type_of(target, where, "")
            key = target["$ref"].rsplit("/", 1)[1]
            if key in seen:
                raise fail(where, "a reference that leads to itself")
            seen.add(key)
            target = mapping(self.schemas[key], where)
        kinds = target.get("type")
        kinds = kinds if isinstance(kinds, list) else [kinds]
        if "array" in kinds and place == "query":
            self.parameter_type(target.get("items"), "item", at(where, "items"))
        elif not any(k in SCALARS for k in kinds) or (place in ("path", "item") and "null" in kinds):
            raise fail(where, f"unsupported type for a parameter in the {place}")
        return self.type_of(schema, where, "")

    def body(self, holder: dict[str, Any], where: str, hint: str) -> tuple[str, str, str]:
        """(kind, type, media type) of what an operation takes."""
        where = at(where, "content")
        content = without_protobuf(mapping(holder.get("content", {}), where))
        if len(content) != 1:
            raise fail(where, "more than one media type" if content else "a request body without content")
        [(media, value)] = content.items()
        here = at(where, media)
        kind = {FORM: "form", PARTS: "parts"}.get(media) or self.kind(media)
        if kind not in ("form", "parts"):
            return kind, self.payload(kind, value, here, hint), media
        schema = mapping(mapping(value, here, {"schema", "example", "examples"}).get("schema"), at(here, "schema"))
        fields = mapping(schema.get("properties", {}), at(at(here, "schema"), "properties"))
        if schema.get("type") != "object" or not fields:
            raise fail(at(here, "schema"), "a form needs an object with properties")
        if not flag(holder, where.removesuffix(".content")):
            raise fail(where, "a form must be required")
        for name, field in fields.items() if kind == "form" else ():
            self.parameter_type(field, "form", at(at(at(here, "schema"), "properties"), name))
        if kind == "parts" and schema.get("additionalProperties") != {"type": "string", "format": "binary"}:
            raise fail(at(here, "schema"), "parts need additionalProperties that are binary")
        return kind, self.type_of(schema, at(here, "schema"), hint), media

    def kind(self, media: str) -> str:
        base = media.split(";")[0].strip().lower()
        if base == "application/json" or base.endswith("+json"):
            return "json"
        return "events" if base == "text/event-stream" else "bytes"

    def payload(self, kind: str, value: Any, here: str, hint: str) -> str:
        value = mapping(value, here, {"schema", "example", "examples"})
        if kind == "json":
            return self.type_of(value.get("schema", {}), at(here, "schema"), hint)
        schema = mapping(value.get("schema", {}), at(here, "schema"))
        shape = {k: v for k, v in schema.items() if k in ("type", "format") or k not in NOTES}
        if shape not in ({}, {"type": "string"}, {"type": "string", "format": "binary"}):
            raise fail(at(here, "schema"), "a body that is not JSON must be a string or have no schema")
        return "bytes"

    def response(self, value: Any, where: str, hint: str) -> dict[str, str]:
        """kind -> type of one answer; `none` when it is empty."""
        value = mapping(value, where)
        if "$ref" in value:
            mapping(value, where, {"$ref"})
            prefix, ref = "#/components/responses/", value["$ref"]
            name = ref[len(prefix):] if isinstance(ref, str) and ref.startswith(prefix) else ""
            if name not in self.answers:
                raise fail(at(where, "$ref"), f"unsupported or unknown reference {ref!r}")
            if name not in self.shared:
                here = at("$.components.responses", name)
                if "$ref" in mapping(self.answers[name], here):
                    raise fail(at(here, "$ref"), "a shared answer that is a reference")
                self.shared[name] = self.response(self.answers[name], here, pascal(name) + "Answer")
            return self.shared[name]
        mapping(value, where, {"description", "content", "headers"})
        where = at(where, "content")
        found: dict[str, str] = {}
        for media, part in without_protobuf(mapping(value.get("content", {}), where)).items():
            kind = self.kind(media)
            if kind == "json" and kind in found:
                raise fail(where, "more than one JSON media type")
            found[kind] = self.payload(kind, part, at(where, media), hint)
        if "bytes" in found and len(found) > 1:
            raise fail(where, "a binary answer beside another kind")
        return found or {"none": "None"}

    def operation(self, path: str, method: str, value: Any, shared: dict[Any, Any], where: str) -> None:
        allowed = {"operationId", "summary", "description", "tags", "parameters",
                   "requestBody", "responses", "security", "deprecated", "externalDocs"}
        op = mapping(value, where, allowed)
        line = f"{method.upper()} {path}"
        self.described.add(line)
        if "operationId" not in op and line not in self.table:
            raise fail(where, "an operation without operationId, and without a line in names.json")
        if "operationId" in op and line in self.table:
            raise GenError(f"names.json: {line!r} has its own operationId now; remove the line")
        raw = op.get("operationId", self.table.get(line))
        if not isinstance(raw, str):
            raise fail(at(where, "operationId"), "not a plain identifier")
        name = self.claim(raw, at(where, "operationId"))
        statuses = [str(s) for s in mapping(op.get("responses", {}), at(where, "responses"))]
        if any(s.startswith("3") for s in statuses) and not any(s.startswith("2") for s in statuses):
            # A page for a browser. The library follows no redirect, so a function would only raise.
            self.left_out.append(f"{line}: it answers with a redirect only")
            return

        arguments: dict[str, str] = {}  # Python name -> declaration
        query: list[str] = []
        headers: list[str] = []
        in_path: dict[str, str] = {}
        declared_here = {**shared, **self.parameters(op, where)}
        for (wire, place), (param, here) in declared_here.items():
            chosen = PLACEHOLDER.search(wire) if place != "path" else None
            argument = safe(snake(wire[: chosen.start()] if chosen else wire))
            if not argument.isidentifier() or argument in ("http", "body", "parts") or argument in arguments:
                raise fail(here, f"parameter {wire!r} gives the argument name {argument!r}, which cannot be used")
            expression = self.parameter_type(param["schema"], place, at(here, "schema"))
            required = flag(param, here)
            if place == "path":
                if not required:
                    raise fail(here, "a path parameter must be required")
                in_path[wire] = argument
            arguments[argument] = (
                f"{argument}: {expression}" if required else f"{argument}: {union([expression, 'None'])} = None"
            )
            if chosen:
                arguments[argument] = f"{argument}: _t.Mapping[str, str] | None = None"
                target, variable = (query, "_query") if place == "query" else (headers, "_headers")
                target.append(f"    {variable}.update(({wire[: chosen.start()]!r} + _n, _v) "
                              f"for _n, _v in ({argument} or {{}}).items())\n")
            elif place != "path":
                target, variable = (query, "_query") if place == "query" else (headers, "_headers")
                text = argument if place == "query" else f"_text({argument})"
                line = f"{variable}[{wire!r}] = {text}\n"
                target.append(f"    {line}" if required else f"    if {argument} is not None:\n        {line}")

        used = PLACEHOLDER.findall(path)
        for wire in used:
            if wire not in in_path:
                raise fail(where, f"undeclared path parameter {wire!r}")
        for wire in in_path:
            if wire not in used:
                raise fail(where, f"path parameter {wire!r} is not in the path")
        pieces = PLACEHOLDER.split(path)  # text, name, text, name, ..., text
        url = " + ".join(
            f"_segment({in_path[piece]})" if index % 2 else repr(piece)
            for index, piece in enumerate(pieces)
            if index % 2 or piece
        )

        call = [repr(method.upper()), url]
        if "requestBody" in op:
            here = at(where, "requestBody")
            body = mapping(op["requestBody"], here, {"content", "required", "description"})
            kind, expression, media = self.body(body, here, pascal(raw) + "Body")
            if kind == "events":
                raise fail(here, "a request body of events")
            required = flag(body, here)
            arguments["body"] = (
                f"body: {expression}" if required else f"body: {union([expression, 'None'])} = None"
            )
            if kind == "parts":
                arguments["parts"] = "parts: _t.Sequence[tuple[str, bytes]] = ()"
            call.append(f"{ {'bytes': 'content'}.get(kind, kind)}=_body")
            if kind == "bytes" and "*" not in media:
                line = f"_headers['Content-Type'] = {media!r}\n"
                headers.append(f"    {line}" if required else f"    if body is not None:\n        {line}")

        if any(place == "header" and wire.lower() == "idempotency-key" for wire, place in declared_here):
            call.append("idempotent=True")
        setup = ""
        if query:
            setup += "    _query: dict[str, _t.Any] = _http.Masked()\n" + "".join(query)
            call.append("query=_query")
        if headers:
            setup += "    _headers: dict[str, str] = _http.Masked()\n" + "".join(headers)
            call.append("headers=_headers")

        if "body" in arguments:
            setup += f"    _body = _http.Hidden({'(body, parts)' if 'parts' in arguments else 'body'})\n"
        # They are in the containers that no traceback shows; the arguments themselves must go.
        given = [a for a in arguments if a not in in_path.values()]
        setup += f"    del {', '.join(given)}\n" if given else ""

        text = "\n\n".join(str(op[k]) for k in ("summary", "description") if op.get(k))
        doc = f"    {text!r}\n" if text else ""
        declared = sorted(arguments.values(), key=lambda a: " = " in a)
        keywords = ", *, " + ", ".join(declared) if declared else ""
        for extra, answer, results in self.functions(op, where, pascal(raw) + "Answer"):
            if extra:
                self.claim(name + extra, at(where, "operationId"))
            self.claim(name + extra + "_async", at(where, "operationId"))
            for prefix, suffix, transport, wait, result in (
                ("", "", "Http", "", results[0]), ("async ", "_async", "AsyncHttp", "await ", results[1])
            ):
                send = f"{wait}http.request({', '.join([*call[:2], f'answer={answer!r}', *call[2:]])})"
                if answer == "none":
                    last = f"    {send}\n"
                else:
                    last = f"    _result: {result} = {send}\n    return _result\n"
                self.operations.append(f"{prefix}def {name}{extra}{suffix}"
                                       f"(http: _http.{transport}{keywords}) -> {result}:\n{doc}{setup}{last}")

    def functions(self, op: dict[str, Any], where: str, hint: str) -> list[tuple[str, str, tuple[str, str]]]:
        """(end of the name, how the answer is read, its blocking and its async type) of each function."""
        where = at(where, "responses")
        found: dict[str, list[str]] = {}
        succeeded = False
        for status, value in mapping(op.get("responses", {}), where).items():
            if status.startswith("x-"):
                continue
            if not re.fullmatch(r"[1-5](\d\d|XX)|default", status):
                raise fail(at(where, status), "not a status")
            good = status.startswith("2")
            kinds = self.response(value, at(where, status), hint if good else hint + pascal(status))
            succeeded = succeeded or good
            for kind, result in kinds.items() if good else ():
                found.setdefault(kind, []).append(result)
        if not succeeded:
            raise fail(where, "no answer of success (2xx or 3xx)")
        if "bytes" in found and found.keys() & {"json", "events"}:
            raise fail(where, "both a binary answer and another kind")
        events = ("events", ("_http.EventStream", "_http.AsyncEventStream"))
        if "bytes" in found:
            whole = union(["bytes", *found.get("none", [])])
            return [("", "bytes", (whole, whole)), ("_stream", "stream", ("_http.ByteStream", "_http.AsyncByteStream"))]
        if "json" in found:
            whole = union(found["json"] + found.get("none", []))
            return [("", "json", (whole, whole)), *([("_stream", *events)] if "events" in found else [])]
        return [("", *events)] if "events" in found else [("", "none", ("None", "None"))]


def no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        keys = [k for k, _ in pairs]
        raise GenError(f"the key {next(k for k in keys if keys.count(k) > 1)!r} appears twice in one object")
    return result


def generate(api: Path, out: Path) -> list[str]:
    """Write every module into `out` and remove other Python files there. The operations left out."""
    files = sorted(api.glob("*.yaml"))
    if not files:
        raise GenError(f"{api}: no descriptions")
    modules: dict[str, str] = {}
    left_out: list[str] = []
    table = api / "names.json"
    names: dict[str, Any] = {}
    if table.exists():
        try:
            names = mapping(json.loads(table.read_text(encoding="utf-8"), object_pairs_hook=no_duplicates), "$")
        except (GenError, ValueError) as error:
            raise GenError(f"{table}: {error}") from None
    for product in names.keys() - {file.stem for file in files}:
        raise GenError(f"names.json: no description of {product!r}")
    for file in files:
        product = file.stem
        try:
            if not IDENTIFIER.fullmatch(product) or keyword.iskeyword(product):
                raise GenError("the file name is not a plain identifier")
            document = json.loads(file.read_text(encoding="utf-8"), object_pairs_hook=no_duplicates)
            module = Module(document, names.get(product))
            modules[product] = module.source()
            left_out += [f"left out {product} {line}" for line in module.left_out]
        except (GenError, ValueError) as error:
            raise GenError(f"{file}: {error}") from None
    modules["__init__"] = (
        "# Generated by scripts/gen.py. Do not edit.\n"
        '"""One function per operation of each product."""\n\n'
        f"from . import {', '.join(sorted(modules))}\n\n"
        f"__all__ = {sorted(modules)!r}\n"
    )
    out.mkdir(parents=True, exist_ok=True)
    for old in out.glob("*.py"):
        if old.stem not in modules:
            old.unlink()
    for name, source in modules.items():
        (out / f"{name}.py").write_bytes(source.encode("utf-8"))
    return left_out


def contents(folder: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(folder)): p.read_bytes()
        for p in folder.rglob("*")
        if p.is_file() and "__pycache__" not in p.parts
    }


def check(api: Path, out: Path) -> list[str]:
    with tempfile.TemporaryDirectory() as temporary:
        generate(api, Path(temporary))
        new, old = contents(Path(temporary)), contents(out)
    problems = [f"{out / n}: missing" for n in new.keys() - old.keys()]
    problems += [f"{out / n}: extra" for n in old.keys() - new.keys()]
    problems += [f"{out / n}: differs" for n in new.keys() & old.keys() if new[n] != old[n]]
    return sorted(problems)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate the raw layer.")
    parser.add_argument("--check", action="store_true", help="compare only; write nothing in --out")
    parser.add_argument("--api", type=Path, default=ROOT / "api")
    parser.add_argument("--out", type=Path, default=ROOT / "src" / "iraven_odin" / "raw")
    options = parser.parse_args()
    try:
        if not options.check:
            for line in generate(options.api, options.out):
                print(f"gen: {line}")
            return 0
        problems = check(options.api, options.out)
    except GenError as error:
        print(f"gen: {error}", file=sys.stderr)
        return 1
    for problem in problems:
        print(f"gen: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
