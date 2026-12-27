"""Management, a caller's own usage, and the options for an OpenTelemetry exporter."""

import copy
import json
import pickle
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from fake import KEY, Reply, no, pages
from iraven_odin import OdinError, _http

SECRET = "a-password-of-a-user"
ROOT = Path(__file__).resolve().parent.parent


def asked(there: Any) -> list[tuple[str, str, Any]]:
    return [(s.method, s.url, json.loads(s.body) if s.body else None) for s in there.seen]


def test_the_usage_of_the_caller(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(body='{"today": {}, "month": {}, "ceilings": []}'))
    odin = client(there.url).for_user("usr_1")
    assert form.run(odin.huginn.usage.me)["ceilings"] == []
    form.run(odin.huginn.usage.me, from_="2026-12-01", to="2026-12-24", tz="Europe/Oslo", group_by="model")
    assert [s.url for s in there.seen] == [
        "/huginn/v1/usage/me", "/huginn/v1/usage/me?from=2026-12-01&to=2026-12-24&tz=Europe%2FOslo&group_by=model"]
    assert there.seen[0].headers["odin-user"] == "usr_1"


def test_users(form: Any, client: Any, server: Any) -> None:
    there = server(*pages({"users": [{"id": "usr_1"}], "next_cursor": "c"}, {"users": [{"id": "usr_2"}], "next_cursor": None},
                          {"id": "usr_1", "sessions": [{"id": "ses_1"}], "keys": [{"id": "key_1"}], "next_cursor": None}))
    users = client(there.url).admin.users
    assert [u["id"] for u in form.list(users.list(q="a b", status="active", group="g", role="admin"))] == ["usr_1", "usr_2"]
    form.run(users.get, "a/../b")
    form.run(users.create, {"email": "a@example.com", "display_name": "A"})
    form.run(users.change, "usr_1", {"version": 1, "status": "suspended"})
    form.run(users.delete, "usr_1")
    assert form.run(users.sessions, "usr_1") == [{"id": "ses_1"}]
    form.run(users.sign_out, "usr_1")
    assert form.run(users.keys, "usr_1") == [{"id": "key_1"}]
    form.run(users.revoke_key, "usr_1", "key_1")
    at = "/heimdall/v1/users"
    assert asked(there) == [
        ("GET", at + "?q=a+b&status=active&group=g&role=admin", None),
        ("GET", at + "?q=a+b&status=active&group=g&role=admin&cursor=c", None),
        ("GET", at + "/a%2F..%2Fb", None), ("POST", at, {"email": "a@example.com", "display_name": "A"}),
        ("PATCH", at + "/usr_1", {"version": 1, "status": "suspended"}), ("DELETE", at + "/usr_1", None),
        ("GET", at + "/usr_1/sessions", None),
        ("DELETE", at + "/usr_1/sessions", None), ("GET", at + "/usr_1/keys", None), ("DELETE", at + "/usr_1/keys/key_1", None)]


def test_groups(form: Any, client: Any, server: Any) -> None:
    there = server(*pages({"groups": [{"id": "grp_1"}], "keys": [{"id": "key_1"}], "id": "key_2", "secret": SECRET}))
    admin = client(there.url).admin
    assert form.run(admin.groups.list) == [{"id": "grp_1"}]
    form.run(admin.groups.create, "care")
    form.run(admin.groups.rename, "grp_1", "nurses")
    form.run(admin.groups.delete, "grp_1")
    assert asked(there) == [
        ("GET", "/heimdall/v1/groups", None), ("POST", "/heimdall/v1/groups", {"name": "care"}),
        ("PATCH", "/heimdall/v1/groups/grp_1", {"name": "nurses"}), ("DELETE", "/heimdall/v1/groups/grp_1", None)]
    assert not any(hasattr(admin, part) for part in ("keys", "ceilings", "settings")), "no key can use these"


def test_usage(form: Any, client: Any, server: Any) -> None:
    there = server(*pages({"rows": [{"id": "cal_1"}], "next_cursor": None, "totals": {}}))
    admin = client(there.url).admin
    assert form.run(admin.usage.get, group_by="model", tag={"feature": "chat"}, from_="2026-12-01")["totals"] == {}
    assert [c["id"] for c in form.list(admin.usage.calls(user="usr_1"))] == ["cal_1"]
    assert asked(there) == [
        ("GET", "/huginn/v1/usage?from=2026-12-01&tag.feature=chat&group_by=model", None),
        ("GET", "/huginn/v1/usage/calls?user=usr_1", None)]


def test_no_password_in_a_traceback(form: Any, client: Any, server: Any) -> None:
    from test_space import library_frames

    admin = client(server(no(400, "invalid_request")).url).admin
    calls: list[Callable[[], Any]] = [
        lambda: form.run(admin.users.create, {"email": "a", "display_name": "b", "password": SECRET})]
    for call in calls:
        with pytest.raises(OdinError) as caught:
            call()
        assert SECRET not in library_frames(caught.value) and KEY not in library_frames(caught.value)


# OpenTelemetry


def test_the_options_of_an_exporter(form: Any, client: Any) -> None:
    odin = client("https://odin.example.com/base/")
    options = odin.saga.otlp()
    assert options.endpoint == "https://odin.example.com/base/saga/v1/otlp/v1/traces"
    # The one place where the key leaves: an explicit call, with real texts.
    assert options.headers() == {"authorization": f"Bearer {KEY}"} and type(options.headers()) is dict
    assert odin.for_user("usr_1").saga.otlp().headers() == {"authorization": f"Bearer {KEY}", "odin-user": "usr_1"}
    for shown in (repr(options), str(options), repr(vars(options)), repr(copy.copy(options)), repr(vars(odin.saga)), repr(odin.saga)):
        assert KEY not in shown
    described = json.loads((ROOT / "api" / "saga.yaml").read_text(encoding="utf-8"))["paths"]
    assert "post" in described[options.endpoint.removeprefix("https://odin.example.com/base")]


def test_no_exporter_without_a_key(form: Any, monkeypatch: Any) -> None:
    monkeypatch.delenv("ODIN_KEY", raising=False)
    with pytest.raises(ValueError, match="needs a key"):
        form.client(base_url="https://h").saga.otlp()


def test_CaptureFacts_gives_no_exporter(form: Any, client: Any) -> None:
    """What an exporter sends is out of the library's hands, so it makes no promise there."""
    facts = client("https://h", capture="facts")
    refusals = [facts, facts.for_user("usr_1"), facts.with_timeout(5)]
    for odin in refusals:
        with pytest.raises(ValueError, match='capture="facts"') as caught:
            odin.saga.otlp()
        assert "odin.trace" in str(caught.value) and KEY not in str(caught.value)
    odin = client("https://h")

    def inside(_: Any) -> None:
        with pytest.raises(ValueError, match='capture="facts"'):
            odin.saga.otlp()

    form.inside(odin.trace("t", capture="facts"), inside)
    options = odin.saga.otlp()
    assert options.headers()

    def later(_: Any) -> None:
        with pytest.raises(ValueError, match='capture="facts"'):
            options.headers()  # taken before the block, and asked for inside it

    form.inside(odin.trace("t", capture="facts"), later)


def test_the_table_of_verbs_is_that_of_the_descriptions(form: Any, client: Any, server: Any) -> None:
    """Making a user has no Idempotency-Key in its description, so it is never sent twice."""
    for path in (("users", "create", {"email": "a", "display_name": "b"}),):
        there = server(no(503, "store_unavailable"))
        with pytest.raises(OdinError):
            form.run(getattr(getattr(client(there.url).admin, path[0]), path[1]), path[2])
        assert len(there.seen) == 1


def test_only_the_generated_layer_names_a_route() -> None:
    """The hand-written part calls `raw`; the one address it writes itself is that of the exporter."""
    found = []
    for file in [*(ROOT / "src/iraven_odin/space").glob("*.py"), ROOT / "src/iraven_odin/admin.py", ROOT / "src/iraven_odin/saga.py"]:
        found += re.findall(r"\"/(?:muninn|heimdall|huginn|saga|odin)/[^\"]*", file.read_text(encoding="utf-8"))
    assert found == ['"/saga/v1/otlp/v1/traces'] and _http.LONGEST_RETRY_AFTER == 10
