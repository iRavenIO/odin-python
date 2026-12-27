"""`space.table`: a file with rows and columns, asked and changed in SQL."""

from __future__ import annotations

import base64
import math
from collections.abc import Sequence
from typing import Any, TypedDict, cast

from .._http import AsyncTransport, Transport
from .._secret import Hidden, Masked
from ..raw import muninn
from ._files import checked, named

Value = float | str | bytes | None  # a whole number is a float to a type checker, and True and False are 1 and 0


class _Sql(TypedDict):
    sql: str


class Statement(_Sql, total=False):
    """One statement and the values for its question marks."""

    params: Sequence[Value]


class Rows(TypedDict):
    """The answer to a question. `truncated` says that there were more rows than an answer takes."""

    columns: list[str]
    rows: list[list[Value]]
    truncated: bool
    version: int


def _sent(values: Any) -> tuple[list[Any], Exception | None]:
    """The values as JSON has them, or what is wrong. The error is raised elsewhere: this frame holds the values."""
    if isinstance(values, (str, bytes)) or not isinstance(values, Sequence):
        return [], TypeError("the values of a statement are a list")
    sent: list[Any] = []
    for value in values:
        if isinstance(value, bytes):
            sent.append({"$blob": base64.b64encode(value).decode()})
        elif isinstance(value, float) and not math.isfinite(value):
            return [], ValueError("a table has no value that is infinite or not a number")
        elif value is None or isinstance(value, (int, float, str)):
            sent.append(int(value) if isinstance(value, bool) else value)
        else:
            return [], TypeError(f"a table has no value of the type {type(value).__name__}: only numbers, text, bytes and None")
    return sent, None


def _statement(given: Any) -> tuple[dict[str, Any], Exception | None]:
    if isinstance(given, str):
        return {"sql": given}, None
    if not isinstance(given, dict) or not isinstance(given.get("sql"), str) or set(given) - {"sql", "params"}:
        return {}, TypeError('a statement is a text, or a dict with "sql" and "params"')
    if "params" not in given:
        return {"sql": given["sql"]}, None
    params, wrong = _sent(given["params"])
    return {"sql": given["sql"], "params": params}, wrong


def _all(statements: Any) -> tuple[list[dict[str, Any]], Exception | None]:
    if isinstance(statements, (str, dict)) or not isinstance(statements, Sequence):
        return [], TypeError("the statements are a list")
    made = [_statement(one) for one in statements]
    return [one for one, _ in made], next((wrong for _, wrong in made if wrong is not None), None)


def _query(path: str, sql: Hidden, params: Hidden, version: int | None) -> muninn.SqlQuery:
    file = named(path)
    values, wrong = _sent(params.value)
    if wrong is not None:
        del values
        raise wrong
    body = Masked[Any](file=file, sql=sql.value, params=values)
    if version is not None:
        body["version"] = version
    return cast(muninn.SqlQuery, body)


def _statements(statements: Hidden) -> list[dict[str, Any]]:
    made, wrong = _all(statements.value)
    if wrong is not None:
        del made
        raise wrong
    return made


def _exec(path: str, base: int, statements: Hidden) -> muninn.SqlExec:
    return cast(muninn.SqlExec, Masked[Any](file=named(path), base=base, statements=_statements(statements)))


def _create(path: str, statements: Hidden) -> muninn.SqlCreate:
    body = Masked[Any](path=checked(path))
    if statements.value is not None:
        body["statements"] = _statements(statements)
    return cast(muninn.SqlCreate, body)


def _rows(answer: muninn.SqlRows) -> Rows:
    rows = [[base64.b64decode(value["$blob"]) if isinstance(value, dict) else value for value in row] for row in answer["rows"]]
    return {"columns": answer["columns"], "rows": rows, "truncated": answer["truncated"], "version": answer["version"]}


class Table:
    """One table file of a space. Give values as `params`, never as a part of the SQL."""

    def __init__(self, http: Transport, space: str, path: str) -> None:
        self._http = http
        self._space = space
        self._path = path

    def query(self, sql: str, params: Sequence[Value] = (), *, version: int | None = None) -> Rows:
        """Ask in SQL: `table.query("select a from t where b = ?", [5])`. `version` asks an older version. A question
        that got no answer is not sent again by itself."""
        text, values = Hidden(sql), Hidden(params)
        del sql, params
        return _rows(muninn.querySpaceSql(self._http, space=self._space, body=_query(self._path, text, values, version)))

    def exec(self, base: int, statements: Sequence[str | Statement]) -> muninn.SqlChanged:
        """Change the table: all of the statements or none. `base` is the version that was read before. When the table
        has another version by now, the error is a `version_conflict`."""
        hidden = Hidden(statements)
        del statements
        return muninn.execSpaceSql(self._http, space=self._space, body=_exec(self._path, base, hidden))

    def create(self, statements: Sequence[str | Statement] | None = None) -> muninn.FileWritten:
        """Make the file, and run the statements in it, such as `create table`."""
        hidden = Hidden(statements)
        del statements
        return muninn.createSpaceSql(self._http, space=self._space, body=_create(self._path, hidden))

    def schema(self, *, version: int | None = None) -> muninn.SqlSchema:
        """The tables of the file with their columns and indexes."""
        return muninn.getSpaceSqlSchema(self._http, space=self._space, file=named(self._path), version=version)


class AsyncTable:
    """The async form of `Table`."""

    def __init__(self, http: AsyncTransport, space: str, path: str) -> None:
        self._http = http
        self._space = space
        self._path = path

    async def query(self, sql: str, params: Sequence[Value] = (), *, version: int | None = None) -> Rows:
        """The async form of `Table.query`."""
        text, values = Hidden(sql), Hidden(params)
        del sql, params
        return _rows(await muninn.querySpaceSql_async(self._http, space=self._space, body=_query(self._path, text, values, version)))

    async def exec(self, base: int, statements: Sequence[str | Statement]) -> muninn.SqlChanged:
        """The async form of `Table.exec`."""
        hidden = Hidden(statements)
        del statements
        return await muninn.execSpaceSql_async(self._http, space=self._space, body=_exec(self._path, base, hidden))

    async def create(self, statements: Sequence[str | Statement] | None = None) -> muninn.FileWritten:
        """The async form of `Table.create`."""
        hidden = Hidden(statements)
        del statements
        return await muninn.createSpaceSql_async(self._http, space=self._space, body=_create(self._path, hidden))

    async def schema(self, *, version: int | None = None) -> muninn.SqlSchema:
        """The async form of `Table.schema`."""
        return await muninn.getSpaceSqlSchema_async(self._http, space=self._space, file=named(self._path), version=version)
