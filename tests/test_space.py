"""A space: files, tables, collections, changes and the export, in both forms."""

import base64
import hashlib
import json
import logging
import os
import tracemalloc
import traceback
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pytest

from fake import DROP, KEY, Blocking, Mass, Reply, no, pages
from iraven_odin import OdinError
from iraven_odin.space import FileContent, _local

SECRET = "the-content-of-a-user"
FILES = "/muninn/v1/spaces/me/files/"
WRITTEN = Reply(body='{"commit": 9, "file": {"id": "fil_1", "version": 2}}')
CONFLICT = no(409, "version_conflict")
NOTHING: Any = None  # what an error has below it


def file(data: bytes | str = "old", version: Any = 1, **more: Any) -> Reply:
    whole = b"".join(more.get("pieces") or [data.encode() if isinstance(data, str) else data])
    return Reply(body=data, headers={"odin-version": str(version), "odin-file-id": "fil_1", "etag": f'"{sha(whole)}"'}, **more)


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def library_frames(error: BaseException) -> str:
    """What a traceback that prints variables shows of the library's own frames."""
    summary = traceback.TracebackException.from_exception(error, capture_locals=True).stack
    return "\n".join(f"{f.name} {f.locals}" for f in summary if "/tests/" not in f.filename and "asyncio" not in f.filename)


# Files


PATHS = ["notes/today.md", "..", "../x", "a/../../b", ".", "%2f", "a%2F..%2Fb", "a?b=c", "a#b", "a b", "\u65e5\u672c/\u00e9.md",
         "/etc/passwd", "a//b", "fil_01", "a\\b", "a\r\nx: y", "a;b", "@host/x", "path:a"]


@pytest.mark.parametrize("path", PATHS)
def test_a_path_is_one_part_of_the_address(form: Any, client: Any, server: Any, path: str) -> None:
    there = server(file(), Reply(body='{"versions": [], "commit": 1}'))
    space = client(there.url).space()
    form.run(space.files.read, path)
    form.run(space.files.write, path, b"x", base=0)
    form.run(space.files.versions, path)
    form.run(space.files.move, path, path, base=1)
    form.run(space.files.restore, path, base=1)
    form.run(space.files.delete, path, base=1)
    assert len(there.seen) == 6
    for seen, end in zip(there.seen, ("", "", "/versions", "/move", "/restore", "")):
        assert seen.url.startswith(FILES) and seen.url.endswith(end)
        part = seen.url[len(FILES):len(seen.url) - len(end)]
        assert not set(part) & set("/?#\\ ;@") and unquote(part) == "path:" + path
    assert json.loads(there.seen[3].body) == {"path": path, "base": 1}


@pytest.mark.parametrize("path", ["", 5, None, b"a", "a\ud800" + SECRET])
def test_what_is_no_path_is_not_sent(form: Any, client: Any, server: Any, tmp_path: Path, path: Any) -> None:
    there = server()
    space = client(there.url).space()
    calls: list[Callable[[], Any]] = [
        lambda: form.run(space.files.read, path), lambda: form.run(space.files.write, path, "", base=0),
        lambda: form.run(space.files.download, path, tmp_path / "x"), lambda: form.run(space.files.delete, path, base=1),
        lambda: form.run(space.files.move, "a", path, base=1),
        lambda: form.run(space.table(path).schema), lambda: form.run(space.collection(path).info)]
    for call in calls:
        with pytest.raises(ValueError, match="not a path") as caught:
            call()
        assert SECRET not in str(caught.value) and caught.value.__context__ is None
    assert there.seen == [] and list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("space, part", [("spc_1", "spc_1"), ("usr_1", "usr_1"), ("../admin", "..%2Fadmin"), ("a?b", "a%3Fb")])
def test_which_space(form: Any, client: Any, server: Any, space: str, part: str) -> None:
    there = server()
    odin = client(there.url).for_user("usr_9")
    form.run(odin.space(space).info)
    assert there.seen[0].url == f"/muninn/v1/spaces/{part}" and there.seen[0].headers["odin-user"] == "usr_9"
    for bad in ("", ".", "..", 5):
        with pytest.raises(ValueError, match="not the id of a space"):
            odin.space(bad)


def test_reading_a_file(form: Any, client: Any, server: Any) -> None:
    there = server(no(503, "store_unavailable"), file("caf\u00e9", 7), file(b"\xff" + SECRET.encode()))
    files = client(there.url).space().files
    got = form.run(files.read, "a", version=7)
    assert isinstance(got, FileContent)
    assert (got.data, got.text, got.version, got.id, got.sha256) == ("caf\u00e9".encode(), "caf\u00e9", 7, "fil_1", sha("caf\u00e9".encode()))
    assert there.seen[0].url.endswith("?version=7") and len(there.seen) == 2, "a read is sent again"
    binary = form.run(files.read, "a")
    assert "?" not in there.seen[2].url and SECRET not in repr(binary) and SECRET in str(binary.data)
    with pytest.raises(ValueError, match="not a text in UTF-8") as caught:
        binary.text
    assert caught.value.__context__ is None and SECRET not in library_frames(caught.value)


@pytest.mark.parametrize("version", ["", "x", "-1", "1.5"])
def test_a_file_without_its_version_is_an_error(form: Any, client: Any, server: Any, tmp_path: Path, version: str) -> None:
    files = client(server(file(version=version)).url).space().files
    calls: list[Callable[[], Any]] = [lambda: form.run(files.read, "a"), lambda: form.run(files.download, "a", tmp_path / "a")]
    for call in calls:
        with pytest.raises(OdinError, match="version"):
            call()
    assert list(tmp_path.iterdir()) == []


def test_a_file_that_is_too_large_to_hold(form: Any, client: Any, server: Any, tmp_path: Path) -> None:
    files = client(server(file(b"x" * 2000)).url, max_answer_bytes=1000).space().files
    with pytest.raises(OdinError) as caught:
        form.run(files.read, "a")
    assert caught.value.details["reason"] == "answer_too_large"
    form.run(files.download, "a", tmp_path / "a")
    assert (tmp_path / "a").read_bytes() == b"x" * 2000


def test_writing_a_file(form: Any, client: Any, server: Any) -> None:
    there = server(no(503, "store_unavailable"), DROP, WRITTEN)
    files = client(there.url).space().files
    assert form.run(files.write, "a.md", "caf\u00e9", base=1, media_type="text/markdown")["file"]["version"] == 2
    assert {(s.method, s.body, s.headers["odin-base"], s.headers["content-type"]) for s in there.seen} == {
        ("PUT", "caf\u00e9".encode(), "1", "text/markdown")}
    assert len(there.seen) == 3 and len({s.headers["idempotency-key"] for s in there.seen}) == 1
    form.run(files.write, "a", bytearray(b"\0\xff"), base=0)
    assert there.seen[3].body == b"\0\xff" and "content-type" not in there.seen[3].headers
    for bad in (5, None, ["x"], "\ud800"):
        with pytest.raises((TypeError, ValueError)) as caught:
            form.run(files.write, "a", bad, base=0)
        assert caught.value.__context__ is None
    assert len(there.seen) == 4


def test_a_conflict_of_a_write_goes_to_the_caller(form: Any, client: Any, server: Any) -> None:
    there = server(CONFLICT)
    with pytest.raises(OdinError) as caught:
        form.run(client(there.url).space().files.write, "a", "x", base=1)
    assert (caught.value.status, caught.value.code, len(there.seen)) == (409, "version_conflict", 1)


def test_Update_RetriesOnConflict(form: Any, client: Any, server: Any) -> None:
    there = server(file("one", 3), CONFLICT, file("two", 4), WRITTEN)
    seen: list[str] = []

    def change(old: str) -> str:
        seen.append(old)
        return old + "!"

    assert form.run(client(there.url).space().files.update, "a", change)["commit"] == 9
    assert seen == ["one", "two"]
    assert [(s.body, s.headers["odin-base"]) for s in there.seen if s.method == "PUT"] == [(b"one!", "3"), (b"two!", "4")]
    keys = [s.headers["idempotency-key"] for s in there.seen if s.method == "PUT"]
    assert len(set(keys)) == 2, "another content is another write"


def test_Update_RetriesOnConflict_FiveTimes(form: Any, client: Any, server: Any) -> None:
    there = server(*[file("x"), CONFLICT] * 20)
    with pytest.raises(OdinError) as caught:
        form.run(client(there.url).space().files.update, "a", lambda old: old)
    assert caught.value.code == "version_conflict"
    assert [s.method for s in there.seen] == ["GET", "PUT"] * 6, "once, and five times again"


@pytest.mark.parametrize("reply", [no(409, "idempotency_conflict"), no(413, "space_full"), no(403, "version_conflict")])
def test_an_update_goes_on_after_a_conflict_alone(form: Any, client: Any, server: Any, reply: Reply) -> None:
    there = server(file("x"), reply)
    with pytest.raises(OdinError):
        form.run(client(there.url).space().files.update, "a", lambda old: old)
    assert len(there.seen) == 2


def test_what_the_function_of_an_update_does_wrong(form: Any, client: Any, server: Any) -> None:
    there = server(file(SECRET))
    files = client(there.url).space().files

    def broken(old: str) -> str:
        raise KeyError("theirs")

    with pytest.raises(KeyError, match="theirs") as caught:
        form.run(files.update, "a", broken)
    assert SECRET not in library_frames(caught.value)
    for wrong in (None, b"bytes"):
        with pytest.raises(TypeError, match="new text"):
            form.run(files.update, "a", lambda old, wrong=wrong: wrong)
    assert {s.method for s in there.seen} == {"GET"}


def test_listing_files(form: Any, client: Any, server: Any) -> None:
    there = server(*pages({"files": [{"path": "a"}, {"path": "b"}], "next_after": "b&c"}, {"files": [{"path": "d"}], "next_after": None}))
    files = client(there.url).space().files
    assert [f["path"] for f in form.list(files.list(prefix="n/ x", kind="note", trash=True))] == ["a", "b", "d"]
    assert [s.url for s in there.seen] == [
        "/muninn/v1/spaces/me/files?prefix=n%2F+x&kind=note&trash=1",
        "/muninn/v1/spaces/me/files?prefix=n%2F+x&kind=note&trash=1&after=b%26c"]
    there = server(*pages({"files": [], "next_after": "a"}))
    with pytest.raises(OdinError) as caught:
        form.list(client(there.url).space().files.list())
    assert caught.value.details == {"reason": "repeated_cursor"} and len(there.seen) == 2
    assert there.seen[0].url == "/muninn/v1/spaces/me/files"


def test_the_small_verbs_of_files(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(body='{"commit": 1, "versions": [{"version": 1}]}'))
    files = client(there.url).space().files
    assert form.run(files.versions, "a") == [{"version": 1}]
    assert form.run(files.delete, "a", base=2) == 1
    form.run(files.delete, "a", base=2, purge=True)
    form.run(files.restore, "a", base=2, version=1)
    form.run(files.restore, "a", base=2)
    assert [s.url.partition("?")[2] for s in there.seen] == ["", "", "purge=true", "", ""]
    assert there.seen[1].headers["odin-base"] == "2" == there.seen[2].headers["odin-base"]
    assert [json.loads(s.body) for s in there.seen[3:]] == [{"base": 2, "version": 1}, {"base": 2}]


# Files on the disk


def test_an_upload(form: Any, client: Any, server: Any, tmp_path: Path) -> None:
    data = os.urandom(700_000)
    local = tmp_path / "a.bin"
    local.write_bytes(data)
    there = server(no(503, "store_unavailable"), DROP, WRITTEN)
    odin = client(there.url)
    answer = form.run(odin.space().files.upload, "b.bin", local, base=4, media_type="image/png")
    assert answer["commit"] == 9 and [s.body == data for s in there.seen] == [True] * 3, "each try sends the whole file"
    assert {(s.url, s.method, s.headers["content-length"], s.headers["odin-base"], s.headers["content-type"], s.headers["host"])
            for s in there.seen} == {(FILES + "path%3Ab.bin", "PUT", "700000", "4", "image/png", there.url[7:])}
    assert len({s.headers["idempotency-key"] for s in there.seen}) == 1
    assert "transfer-encoding" not in there.seen[0].headers
    empty = tmp_path / "empty"
    empty.touch()
    form.run(odin.space().files.upload, "e", str(empty), base=0)
    assert there.seen[3].headers["content-length"] == "0" and there.seen[3].body == b""


def test_what_cannot_be_uploaded(form: Any, client: Any, server: Any, tmp_path: Path) -> None:
    there = server(WRITTEN)
    files = client(there.url).space().files
    with pytest.raises(FileNotFoundError):
        form.run(files.upload, "a", tmp_path / "missing", base=0)
    pipe = tmp_path / "pipe"
    os.mkfifo(pipe)
    for bad in (tmp_path, pipe, "/dev/zero"):
        with pytest.raises(ValueError, match="not a regular file"):
            form.run(files.upload, "a", bad, base=0)
    assert there.seen == []


def test_a_local_file_comes_to_its_end(tmp_path: Path) -> None:
    """It stands before the tests that send such a file, which would wait for ever without this."""
    local = tmp_path / "a"
    local.write_bytes(b"x" * 10)
    body = _local.LocalFile(local)
    local.write_bytes(b"x")
    with pytest.raises(OSError, match="shorter"):
        for count, _ in enumerate(body):
            assert count < 10, "it gives nothing for ever"


@pytest.mark.parametrize("change", ["shorter", "gone"])
def test_a_file_that_changes_while_it_is_sent(form: Any, client: Any, server: Any, tmp_path: Path, monkeypatch: Any, change: str) -> None:
    local = tmp_path / "a"
    local.write_bytes(b"x" * 100_000)
    there = server(WRITTEN)
    real = _local.LocalFile.__init__

    def later(self: Any, path: Any) -> None:
        real(self, path)
        local.write_bytes(b"x" * 10) if change == "shorter" else local.unlink()

    monkeypatch.setattr(_local.LocalFile, "__init__", later)
    with pytest.raises(OSError) as caught:
        form.run(client(there.url).space().files.upload, "a", local, base=0)
    # The server was told 100,000 bytes, so it knows that this was not the whole file.
    assert len(there.seen) <= 1 and all(len(s.body) < 100_000 == int(s.headers["content-length"]) for s in there.seen)
    assert KEY not in library_frames(caught.value)


def test_a_file_that_grows_is_sent_as_it_was(form: Any, client: Any, server: Any, tmp_path: Path, monkeypatch: Any) -> None:
    local = tmp_path / "a"
    local.write_bytes(b"x" * 1000)
    there = server(WRITTEN)
    real = _local.LocalFile.__init__

    def later(self: Any, path: Any) -> None:
        real(self, path)
        local.write_bytes(b"x" * 1000 + b"y" * 1000)

    monkeypatch.setattr(_local.LocalFile, "__init__", later)
    form.run(client(there.url).space().files.upload, "a", local, base=0)
    assert there.seen[0].body == b"x" * 1000


def test_a_download(form: Any, client: Any, server: Any, tmp_path: Path) -> None:
    data = os.urandom(300_000)
    evil = {"odin-version": "3", "odin-file-id": "fil_1", "etag": f'"{sha(data)}"', "content-disposition": 'attachment; filename="../../evil"'}
    there = server(no(503, "store_unavailable"), Reply(body=data, headers=evil))
    folder = tmp_path / "in"
    folder.mkdir()
    (folder / "a").write_text("before")
    got = form.run(client(there.url).space().files.download, "../../notes/a", folder / "a", version=3)
    assert (got.version, got.id, got.sha256) == (3, "fil_1", sha(data)) and there.seen[1].url.endswith("?version=3")
    assert (folder / "a").read_bytes() == data
    assert list(folder.iterdir()) == [folder / "a"] and list(tmp_path.iterdir()) == [folder], "nothing beside it"


@pytest.mark.parametrize("reply", [
    file(pieces=[b"x" * 100, b"y"], end="cut"), file(framed=False), no(404, "file_not_found"), DROP,
], ids=["cut", "no end", "refused", "dropped"])
def test_a_download_that_fails_leaves_no_trace(form: Any, client: Any, server: Any, tmp_path: Path, reply: Reply) -> None:
    target = tmp_path / "a"
    target.write_text("before")
    with pytest.raises(OdinError):
        form.run(client(server(reply).url).space().files.download, "a", target)
    assert target.read_text() == "before" and list(tmp_path.iterdir()) == [target]


def test_where_a_download_goes(form: Any, client: Any, server: Any, tmp_path: Path) -> None:
    there = server(file("new"))
    files = client(there.url).space().files
    with pytest.raises(IsADirectoryError):
        form.run(files.download, "a", tmp_path)
    with pytest.raises(FileNotFoundError):
        form.run(files.download, "a", tmp_path / "missing" / "a")
    assert there.seen == [] and list(tmp_path.iterdir()) == []
    # A link that somebody put there is replaced. What it leads to is not touched.
    outside, link = tmp_path / "outside", tmp_path / "link"
    outside.write_text("theirs")
    link.symlink_to(outside)
    form.run(files.download, "a", link)
    assert link.read_text() == "new" and not link.is_symlink() and outside.read_text() == "theirs"
    assert link.stat().st_mode & 0o077 == 0, "nobody else reads it"


DATA = b"new" * 1000


@pytest.mark.parametrize("reply, says", [
    (Reply(206, DATA, {"odin-version": "1", "etag": f'"{sha(DATA)}"', "content-range": "bytes 0-2999/9000"}), "whole file"),
    (Reply(200, DATA, {"odin-version": "1", "etag": f'"{sha(b"other")}"'}), "checksum"),
    (Reply(200, DATA[:-1], {"odin-version": "1", "etag": f'"{sha(DATA)}"'}), "checksum"),
    (Reply(200, DATA, {"odin-version": "1"}), "checksum"), (Reply(200, DATA, {"odin-version": "1", "etag": '"abc"'}), "checksum"),
], ids=["part", "other", "short", "no checksum", "no SHA-256"])
def test_only_the_whole_file_with_its_checksum_is_taken(
    form: Any, client: Any, server: Any, tmp_path: Path, reply: Reply, says: str
) -> None:
    files = client(server(reply).url).space().files
    target = tmp_path / "a"
    target.write_text("before")
    with pytest.raises(OdinError, match=says):
        form.run(files.download, "a", target)
    assert target.read_text() == "before" and list(tmp_path.iterdir()) == [target]
    with pytest.raises(OdinError, match=says):
        form.run(files.read, "a")


def test_a_part_of_an_export_is_not_taken(form: Any, client: Any, server: Any, tmp_path: Path) -> None:
    with pytest.raises(OdinError, match="whole"):
        form.run(client(server(Reply(206, b"x", {"odin-head": "1"})).url).space().export, tmp_path / "a")
    assert list(tmp_path.iterdir()) == []


def test_a_place_that_is_no_file_is_refused(form: Any, client: Any, server: Any, tmp_path: Path) -> None:
    there = server(file("new"))
    files = client(there.url).space().files
    pipe = tmp_path / "pipe"
    os.mkfifo(pipe)
    for bad in (pipe, "/dev/null"):
        with pytest.raises(ValueError, match="not a regular file"):
            form.run(files.download, "a", bad)
    assert there.seen == [] and pipe.is_fifo()

    # It is looked at again when the file has come.
    late = tmp_path / "late"
    real = _local.Target.keep

    def keep(self: Any) -> None:
        os.mkfifo(late)
        real(self)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(_local.Target, "keep", keep)
        with pytest.raises(ValueError, match="not a regular file"):
            form.run(files.download, "a", late)
    assert late.is_fifo() and sorted(p.name for p in tmp_path.iterdir()) == ["late", "pipe"]


def test_a_place_behind_a_link_is_the_one_the_system_means(form: Any, client: Any, server: Any, tmp_path: Path, monkeypatch: Any) -> None:
    files = client(server(file("new")).url).space().files
    (tmp_path / "far" / "inside").mkdir(parents=True)
    (tmp_path / "near").mkdir()
    (tmp_path / "near" / "link").symlink_to(tmp_path / "far" / "inside")
    form.run(files.download, "a", f"{tmp_path}/near/link/../x")
    assert (tmp_path / "far" / "x").read_text() == "new" and not (tmp_path / "near" / "x").exists()
    # A place without a folder is in the folder of now.
    monkeypatch.chdir(tmp_path / "near")
    form.run(files.download, "a", "plain")
    assert (tmp_path / "near" / "plain").read_text() == "new"


SIZE = 200 * 1024 * 1024


@pytest.mark.parametrize("way", ["upload", "download"])
def test_LargeFile_Streamed(form: Any, client: Any, tmp_path: Path, way: str) -> None:
    there = Mass(SIZE)
    local = tmp_path / "large"
    files = client(there.url, timeout=600).space().files
    try:
        if way == "upload":
            with local.open("wb") as out:
                for _ in range(SIZE // len(Mass.BLOCK)):
                    out.write(Mass.BLOCK)
        tracemalloc.start()
        try:
            if way == "upload":
                form.run(files.upload, "a", local, base=0)
            else:
                form.run(files.download, "a", local)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    finally:
        there.close()
    assert peak < 20_000_000, f"{peak} bytes were held at once"
    assert local.stat().st_size == SIZE
    if way == "upload":
        assert there.taken == SIZE and there.right


# Tables


def test_a_table(form: Any, client: Any, server: Any) -> None:
    blob = {"$blob": base64.b64encode(b"\0\xff").decode()}
    there = server(Reply(body=json.dumps({"columns": ["a", "b"], "rows": [[1, blob], [None, "x"]], "truncated": False, "version": 3})),
                   Reply(body='{"version": 4, "commit": 7, "changed": 1}'))
    table = client(there.url).space().table("health/r.db")
    rows = form.run(table.query, "select * from t where a = ? and b = ?", [1, b"\0\xff"], version=3)
    assert rows["rows"] == [[1, b"\0\xff"], [None, "x"]] and rows["version"] == 3
    assert there.seen[0].url == "/muninn/v1/spaces/me/sql/query" and json.loads(there.seen[0].body) == {
        "file": "path:health/r.db", "sql": "select * from t where a = ? and b = ?", "params": [1, blob], "version": 3}
    assert form.run(table.exec, 3, ["delete from t", {"sql": "insert into t values (?, ?)", "params": [True, 1.5]}])["version"] == 4
    assert json.loads(there.seen[1].body) == {"file": "path:health/r.db", "base": 3, "statements": [
        {"sql": "delete from t"}, {"sql": "insert into t values (?, ?)", "params": [1, 1.5]}]}
    assert b"true" not in there.seen[1].body, "a table has numbers for them"
    form.run(table.create, ["create table t (a)"])
    assert json.loads(there.seen[2].body) == {"path": "health/r.db", "statements": [{"sql": "create table t (a)"}]}
    form.run(table.create)
    assert json.loads(there.seen[3].body) == {"path": "health/r.db"}
    form.run(table.schema, version=2)
    assert there.seen[4].url == "/muninn/v1/spaces/me/sql/schema?file=path%3Ahealth%2Fr.db&version=2"


def test_a_change_of_a_table_is_repeated_and_a_question_not(form: Any, client: Any, server: Any) -> None:
    # As the descriptions say: the change has an Idempotency-Key, the question has none.
    there = server(no(503, "a"), Reply(body='{"version": 2, "commit": 1, "changed": 0}'))
    form.run(client(there.url).space().table("a.db").exec, 1, ["delete from t"])
    assert len(there.seen) == 2 and there.seen[0].headers["idempotency-key"] == there.seen[1].headers["idempotency-key"]
    there = server(no(503, "a"))
    with pytest.raises(OdinError):
        form.run(client(there.url).space().table("a.db").query, "select 1")
    assert len(there.seen) == 1


@pytest.mark.parametrize("bad", [object(), [1], {"a": 1}, float("nan"), float("inf")])
def test_a_value_that_a_table_does_not_have(form: Any, client: Any, server: Any, bad: Any) -> None:
    there = server()
    table = client(there.url).space().table("a.db")
    with pytest.raises((TypeError, ValueError), match="a table has no value"):
        form.run(table.query, "select ?", [bad])
    for statements in ("delete from t", [5]):
        with pytest.raises(TypeError, match="statement"):
            form.run(table.exec, 1, statements)
    assert there.seen == []


# Collections


COLLECTIONS = Reply(body=json.dumps({"collections": [
    {"path": "docs", "damaged": True}, {"path": "docs/old", "id": "col_0"}, {"path": "docs", "id": "col_1"}]}))
AT = "/muninn/v1/spaces/me/collections"


def test_a_collection(form: Any, client: Any, server: Any) -> None:
    there = server(COLLECTIONS, Reply(body='{"commit": 5, "deleted": 2, "items": [{"id": "x", "distance": 0.5, "text": null, "tags": {}}]}'))
    docs = client(there.url).space().collection("docs")
    items = [{"id": "x", "vector": [0.5, 1], "text": SECRET, "tags": {"a": 1}}]
    form.run(docs.upsert, items)
    assert [i["id"] for i in form.run(docs.query, [0.5, 1], k=3, filter={"a": 1})] == ["x"]
    form.run(docs.info)
    form.run(docs.delete_items, ids=["x"])
    form.run(docs.delete_items, filter={"a": 1})
    assert [(s.method, s.url) for s in there.seen] == [
        ("GET", AT), ("POST", AT + "/col_1/items"), ("POST", AT + "/col_1/query"), ("GET", AT + "/col_1"),
        ("DELETE", AT + "/col_1/items"), ("DELETE", AT + "/col_1/items")], "its id is asked for once"
    assert [json.loads(s.body) for s in (there.seen[1], there.seen[2], there.seen[4], there.seen[5])] == [
        {"items": items}, {"vector": [0.5, 1], "k": 3, "filter": {"a": 1}}, {"ids": ["x"]}, {"filter": {"a": 1}}]


def test_which_items_are_deleted_must_be_said(form: Any, client: Any, server: Any) -> None:
    there = server(COLLECTIONS)
    docs = client(there.url).space().collection("docs")
    for options in ({}, {"ids": ["x"], "filter": {"a": 1}}):
        with pytest.raises(ValueError, match="which items"):
            form.run(docs.delete_items, **options)
    with pytest.raises(TypeError, match="ids is a list"):
        form.run(docs.delete_items, ids="xyz")  # not the items x, y and z
    assert there.seen == []


def test_making_and_deleting_a_collection(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(201, '{"id": "col_7", "path": "a/b"}'), Reply(body='{"items": [], "commit": 1}'))
    one = client(there.url).space().collection("a/b")
    form.run(one.create, 3, distance="dot")
    assert (there.seen[0].url, json.loads(there.seen[0].body)) == (AT, {"path": "a/b", "dimension": 3, "distance": "dot"})
    form.run(one.query, [1, 2, 3])
    assert there.seen[1].url == AT + "/col_7/query" and json.loads(there.seen[1].body)["k"] == 10
    form.run(one.delete)
    # By its path: a damaged one has no id.
    assert (there.seen[2].method, there.seen[2].url) == ("DELETE", AT + "/path%3Aa%2Fb")


def test_the_id_of_a_deleted_collection_is_forgotten(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(201, '{"id": "col_7", "path": "docs"}'), Reply(body='{"commit": 1}'), COLLECTIONS, Reply())
    docs = client(there.url).space().collection("docs")
    form.run(docs.create, 3)
    form.run(docs.delete)
    form.run(docs.info)  # somebody made it again, with another id
    assert [s.url for s in there.seen[2:]] == [AT, AT + "/col_1"]


def test_a_collection_that_is_not_there(form: Any, client: Any, server: Any) -> None:
    there = server(COLLECTIONS, no(404, "file_not_found"), Reply(body='{"collections": [{"path": "docs", "id": "col_2"}]}'), Reply())
    space = client(there.url).space()
    with pytest.raises(OdinError) as caught:
        form.run(space.collection("other").info)
    assert (caught.value.status, caught.value.code) == (404, "file_not_found") and len(there.seen) == 1
    there = server(COLLECTIONS, no(404, "file_not_found"), Reply(body='{"collections": [{"path": "docs", "id": "col_2"}]}'), Reply())
    docs = client(there.url).space().collection("docs")
    with pytest.raises(OdinError):
        form.run(docs.info)
    form.run(docs.info)  # deleted and made again meanwhile: the next call asks for its id anew
    assert [s.url for s in there.seen] == [AT, AT + "/col_1", AT, AT + "/col_2"]


def test_the_collections_of_a_space(form: Any, client: Any, server: Any) -> None:
    assert [c["path"] for c in form.run(client(server(COLLECTIONS).url).space().collections)] == ["docs", "docs/old", "docs"]


# Changes


def commits(*numbers: int, head: int = 9) -> Reply:
    return Reply(body=json.dumps({"head": head, "commits": [{"number": n, "changes": []} for n in numbers]}))


def take(form: Any, stream: Any, count: int) -> list[int]:
    return [form.next(stream)["number"] for _ in range(count)]


def test_changes(form: Any, client: Any, server: Any, waits: Any) -> None:
    there = server(commits(5, 6), commits(8))
    stream = client(there.url).space().changes(after=4)
    assert there.seen == [] and take(form, stream, 3) == [5, 6, 8] and waits == []
    assert [s.url for s in there.seen] == ["/muninn/v1/spaces/me/changes?after=4&wait=30", "/muninn/v1/spaces/me/changes?after=6&wait=30"]


def test_Changes_ReconnectsAndContinues(form: Any, client: Any, server: Any, waits: Any) -> None:
    there = server(commits(1), DROP, no(503, "store_unavailable"), Reply(502), no(429, "rate_limited", retry_after="60"),
                   *[DROP] * 3, commits(2), DROP, commits(3))
    assert take(form, client(there.url).space().changes(after=0), 3) == [1, 2, 3]
    # 1 second doubling to 30, the longer time that the server named, and from the start after a success.
    assert waits == [1, 2, 4, 60, 16, 30, 30, 1]
    assert [s.url.split("after=")[1].split("&")[0] for s in there.seen] == ["0"] + ["1"] * 8 + ["2"] * 2


@pytest.mark.parametrize("named, header, seconds", [
    ("60", None, 1), (None, None, 1), (1e12, None, 1), (True, None, 1), (-5, None, 1), ({"a": 1}, None, 1), (60, None, 60),
    (1, "86400", 86400), (60, "5", 60), ("soon", "60", 60), (5, "9" * 30, 5),
])
def test_what_a_server_says_of_the_wait_cannot_break_the_changes(
    form: Any, client: Any, server: Any, waits: Any, named: Any, header: str | None, seconds: float
) -> None:
    error = {"error": {"code": "rate_limited", "details": {"retry_after": named}}}
    busy = Reply(429, json.dumps(error), {} if header is None else {"retry-after": header})
    assert take(form, client(server(commits(1), busy, commits(2)).url).space().changes(after=0), 2) == [1, 2]
    assert waits == [seconds]


def test_a_wait_without_a_commit(form: Any, client: Any, server: Any, waits: Any, monkeypatch: Any) -> None:
    now = [0.0]
    monkeypatch.setattr("iraven_odin._http._now", lambda: now[0])
    # An empty answer that came at once is a server that stops: it is not asked again without a pause.
    there = server(commits(), commits(), commits(1))
    assert take(form, client(there.url).space().changes(after=0), 1) == [1] and waits == [1, 1]


def test_an_error_before_the_first_answer_and_a_refusal_end_the_changes(form: Any, client: Any, server: Any, waits: Any) -> None:
    there = server(DROP)
    with pytest.raises(OdinError) as caught:
        take(form, client(there.url).space().changes(after=0), 1)
    assert caught.value.status == 0 and len(there.seen) == 4, "a wrong address or a wrong key is seen"
    for reply, reason in ((no(410, "changes_gone"), "changes_gone"), (no(403, "consent_needed"), "consent_needed")):
        waits.clear()
        stream = client(server(commits(1), reply).url).space().changes(after=0)
        assert take(form, stream, 1) == [1]
        with pytest.raises(OdinError) as caught:
            take(form, stream, 1)
        assert caught.value.code == reason and waits == []
    stream = client(server(commits(1), Reply(body=b" " * 5000)).url, max_answer_bytes=1000).space().changes(after=0)
    take(form, stream, 1)
    with pytest.raises(OdinError) as caught:
        take(form, stream, 1)
    assert caught.value.details["reason"] == "answer_too_large", "it would be too large the next time too"


def test_changes_that_do_not_go_forward(form: Any, client: Any, server: Any) -> None:
    stream = client(server(commits(5), commits(5)).url).space().changes(after=4)
    assert take(form, stream, 1) == [5]
    with pytest.raises(OdinError) as caught:
        take(form, stream, 1)
    assert caught.value.details == {"reason": "repeated_cursor"}


@pytest.mark.parametrize("timeout", [5, None])
def test_the_wait_fits_into_the_time_of_its_call(form: Any, client: Any, server: Any, monkeypatch: Any, timeout: Any) -> None:
    from iraven_odin import _http

    seen: list[float | None] = []
    real = _http.Call.request

    def request(self: Any) -> Any:
        if "/changes" in self.url:  # the traces of an earlier test may be on their way in another thread
            seen.append(self.settings.timeout)
        return real(self)

    monkeypatch.setattr(_http.Call, "request", request)
    take(form, client(server(commits(1)).url, timeout=timeout).space().changes(after=0), 1)
    assert seen == [60], "neither shorter than the wait of the server nor without an end"


# Export


def test_an_export(form: Any, client: Any, server: Any, tmp_path: Path) -> None:
    there = server(Reply(pieces=[b"a" * 1000, b"b"], headers={"odin-head": "12"}), Reply(pieces=[b"a"], end="cut", headers={"odin-head": "12"}))
    space = client(there.url).space()
    target = tmp_path / "all.tar.gz"
    assert form.run(space.export, target) == 12 and target.read_bytes() == b"a" * 1000 + b"b"
    with pytest.raises(OdinError):
        form.run(space.export, target)
    for head in ({}, {"odin-head": "x"}):
        with pytest.raises(OdinError, match="not its commit"):
            form.run(client(server(Reply(body=b"a", headers=head)).url).space().export, target)
    assert target.stat().st_size == 1001 and list(tmp_path.iterdir()) == [target], "a broken archive replaces nothing"


# Nothing leaks


def test_no_content_and_no_key_in_an_error_a_print_or_a_log(form: Any, client: Any, server: Any, caplog: Any) -> None:
    caplog.set_level(logging.DEBUG)
    error = Reply(400, json.dumps({"error": {"code": "invalid_request", "message": f"no {KEY}"}}))
    odin = client(server(error).url)
    space = odin.space()
    space.collection("c")._id = "col_1"
    docs = space.collection("c")
    docs._id = "col_1"
    calls: list[Callable[[], Any]] = [
        lambda: form.run(space.files.write, "a", SECRET, base=0),
        lambda: form.run(space.table("a").query, SECRET, [SECRET]),
        lambda: form.run(space.table("a").exec, 1, [{"sql": SECRET, "params": [SECRET]}]),
        lambda: form.run(space.table("a").create, [SECRET]),
        lambda: form.run(docs.upsert, [{"id": "x", "vector": [1], "text": SECRET}]),
        lambda: form.run(docs.query, [1], filter={"a": SECRET}),
        lambda: form.run(docs.delete_items, filter={"a": SECRET}),
    ]
    for call in calls:
        with pytest.raises(OdinError) as caught:
            call()
        shown = library_frames(caught.value) + repr(caught.value) + str(caught.value)
        assert "http.request" in shown or "_http" in shown or "request" in shown
        assert SECRET not in shown and KEY not in shown
    for one in (space, space.files, space.table(SECRET), docs):
        assert KEY not in repr(one) + repr(vars(one)) and SECRET not in repr(one)
    assert [r for r in caplog.records if not r.name.startswith("asyncio")] == []


def test_blocking_work_does_not_hold_the_event_loop(server: Any, tmp_path: Path, monkeypatch: Any) -> None:
    """The async form reads and writes the disk in another thread."""
    import asyncio
    import threading

    from iraven_odin import AsyncOdin

    threads: dict[str, int] = {}

    def watched(kind: Any, name: str) -> None:
        real = getattr(kind, name)

        def instead(*arguments: Any) -> Any:
            threads[name] = threading.get_ident()
            return real(*arguments)

        monkeypatch.setattr(kind, name, instead)

    watched(_local.LocalFile, "_open")
    watched(_local.LocalFile, "_read")
    watched(_local.Target, "write")
    (tmp_path / "a").write_bytes(b"x")

    async def main() -> None:
        async with AsyncOdin(base_url=server(WRITTEN, file()).url, key=KEY) as odin:
            await odin.space().files.upload("a", tmp_path / "a", base=0)
            await odin.space().files.download("a", tmp_path / "b")

    asyncio.run(main())
    assert set(threads) == {"_open", "_read", "write"} and threading.get_ident() not in threads.values()


def test_a_cancelled_download_leaves_no_trace(server: Any, tmp_path: Path) -> None:
    import asyncio

    from iraven_odin import AsyncOdin

    there = server(file(pieces=[b"x" * 1000], end="hold"))

    async def main() -> None:
        async with AsyncOdin(base_url=there.url, key=KEY) as odin:
            task = asyncio.create_task(odin.space().files.download("a", tmp_path / "a"))
            while not any(p.stat().st_size for p in tmp_path.iterdir()):
                await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(main())
    assert list(tmp_path.iterdir()) == []


def test_the_forms_are_named(form: Blocking, client: Any) -> None:
    assert type(client("http://127.0.0.1:1").space()).__name__ == ("Space" if form.name == "blocking" else "AsyncSpace")


def test_an_update_whose_answer_was_lost_is_not_written_twice(form: Any, client: Any, server: Any) -> None:
    # Muninn keeps the Idempotency-Key: the repeat gets the answer of the first commit.
    there = server(file("a", 1), no(502, "bad_gateway"), WRITTEN)
    assert form.run(client(there.url).space().files.update, "a", lambda old: old + "b")["commit"] == 9
    assert [s.method for s in there.seen] == ["GET", "PUT", "PUT"]
    assert there.seen[1].headers["idempotency-key"] == there.seen[2].headers["idempotency-key"]


def test_two_clients_that_each_add_one_give_two(form: Any, client: Any, server: Any) -> None:
    # The other wrote the same bytes first. That is its write, not ours: ours is made on what is there now.
    there = server(file("1", 1), CONFLICT, file("2", 2), WRITTEN)
    added = lambda old: str(int(old) + 1)
    assert form.run(client(there.url).space().files.update, "a", added)["commit"] == 9
    assert [(s.body, s.headers["odin-base"]) for s in there.seen if s.method == "PUT"] == [(b"2", "1"), (b"3", "2")]
