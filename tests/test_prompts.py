"""Prompts and memory, in both forms."""

import dataclasses
import json
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from fake import DROP, HOLD, Reply, no
from iraven_odin import OdinError
from iraven_odin._secret import Hidden
from test_space import library_frames

CHAT = {"name": "answer", "kind": "chat", "version": 3, "label": "production", "variables": ["who"], "config": {},
        "body": [{"role": "user", "content": "Hello {{who}}"}]}
TEXT = {**CHAT, "kind": "text", "body": "{{who}} has {{count}}, {{ready}}", "variables": ["who", "count", "ready"]}
FOUND = Reply(body=json.dumps(CHAT))
DOWN = no(503, "store_unavailable")


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[float]]:
    now = [1000.0]
    monkeypatch.setattr("iraven_odin._http._now", lambda: now[0])
    yield now


def test_a_prompt_is_kept_for_a_minute(form: Any, client: Any, server: Any, clock: list[float]) -> None:
    there = server(FOUND)
    odin = client(there.url)
    first = form.run(odin.prompts.get, "answer")
    assert (first.name, first.version, first.label, first.stale) == ("answer", 3, "production", False)
    assert first.headers == {"odin-prompt": "answer@3"}
    first.body[0]["content"] = "changed by the program"
    clock[0] += 59
    again = form.run(odin.with_timeout(9).prompts.get, "answer")
    assert again.render({"who": "you"}) == [{"role": "user", "content": "Hello you"}]
    assert [s.url for s in there.seen] == ["/saga/v1/prompts/answer?label=production"]
    clock[0] += 1
    form.run(odin.prompts.get, "answer")
    assert len(there.seen) == 2
    form.run(odin.for_user("usr_1").prompts.get, "answer")
    assert len(there.seen) == 3


def test_a_version_or_a_label(form: Any, client: Any, server: Any) -> None:
    there = server(FOUND)
    odin = client(there.url)
    form.run(odin.prompts.get, "answer", version=2)
    form.run(odin.prompts.get, "answer", label="next")
    assert [s.url for s in there.seen] == ["/saga/v1/prompts/answer?version=2", "/saga/v1/prompts/answer?label=next"]


def test_the_variables(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(body=json.dumps(TEXT)))
    prompt = form.run(client(there.url).prompts.get, "answer")
    assert prompt.render({"who": "A", "count": 2.0, "ready": True}) == "A has 2, true"
    with pytest.raises(ValueError, match="no value for: count, ready") as caught:
        prompt.render({"who": "a-secret-value", "count": None})
    assert "a-secret-value" not in str(caught.value)
    with pytest.raises(ValueError, match="no value for: who, count, ready"):
        prompt.render()


def test_the_last_version_stands_in_when_saga_is_away(form: Any, client: Any, server: Any, clock: list[float]) -> None:
    there = server(FOUND, DOWN)
    odin = client(there.url)
    form.run(odin.prompts.get, "answer")
    clock[0] += 61
    stale = form.run(odin.prompts.get, "answer")
    assert stale.stale and stale.version == 3
    asked = len(there.seen)
    clock[0] += 9
    assert form.run(odin.prompts.get, "answer").stale and len(there.seen) == asked
    clock[0] += 2
    form.run(odin.prompts.get, "answer")
    assert len(there.seen) > asked


def test_a_slow_saga_is_not_waited_for_long(form: Any, client: Any, server: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("iraven_odin.prompts.KEPT", 0.0)
    monkeypatch.setattr("iraven_odin.prompts.PATIENCE", 0.3)
    there = server(FOUND, HOLD)
    odin = client(there.url)
    form.run(odin.prompts.get, "answer")
    assert form.run(odin.prompts.get, "answer").stale


def test_without_a_last_version_the_error_comes(form: Any, client: Any, server: Any) -> None:
    there = server(DOWN)
    with pytest.raises(OdinError) as caught:
        form.run(client(there.url).prompts.get, "answer")
    assert caught.value.status == 503


def test_a_refusal_is_an_answer(form: Any, client: Any, server: Any, clock: list[float]) -> None:
    there = server(FOUND, no(404, "prompt_not_found"), DOWN)
    odin = client(there.url)
    form.run(odin.prompts.get, "answer")
    clock[0] += 61
    with pytest.raises(OdinError) as caught:
        form.run(odin.prompts.get, "answer")
    assert caught.value.code == "prompt_not_found"
    with pytest.raises(OdinError):  # what was taken away does not come back when Saga is away
        form.run(odin.prompts.get, "answer")


def test_a_version_is_named_on_the_call_that_holds_its_text(form: Any, client: Any, server: Any) -> None:
    there = server(FOUND, Reply(body=json.dumps({**CHAT, "version": 4, "body": [{"role": "user", "content": "Bye {{who}}"}]})))
    odin = client(there.url)

    def call(messages: Any, route: str = "chat/completions") -> str | None:
        form.run(odin.http.request, "POST", f"/huginn/v1/{route}", answer="json", json=Hidden({"messages": messages}))
        named: str | None = there.seen[-1].headers.get("odin-prompt")
        return named

    hello = form.run(odin.prompts.get, "answer")
    bye = form.run(odin.prompts.get, "answer", version=4)
    outside = hello.render({"who": "you"})
    assert call(outside) is None
    with odin.trace("answer"):
        first = hello.render({"who": "you"})
        with odin.span("fill"):
            second = bye.render({"who": "you"})
            inner = call(second)
        assert inner == "answer@4"
        assert call(first, "embeddings") is None
        assert call([{"role": "user", "content": "something else"}]) is None
        assert call(first) == "answer@3"
        assert call(first) == "answer@3", "a call that is made again keeps it"
        both = hello.render({"who": "me"}) + bye.render({"who": "me"})
        assert call(both) is None, "two versions in one call: which one cannot be known"


ITEM = {"id": "mem_1", "text": "Prefers short answers"}


def test_memory(form: Any, client: Any, server: Any) -> None:
    there = server(Reply(body=json.dumps(ITEM)), Reply(body=json.dumps({"items": [ITEM]})), Reply(status=204, body=""))
    memory = client(there.url).space().memory
    assert form.run(memory.remember, "Prefers short answers", kind="preference")["id"] == "mem_1"
    assert form.run(memory.recall, "answers", k=5) == [ITEM]
    form.run(memory.forget, "mem_1")
    assert [(s.method, s.url, json.loads(s.body or "null")) for s in there.seen] == [
        ("POST", "/muninn/v1/spaces/me/memory", {"text": "Prefers short answers", "kind": "preference"}),
        ("POST", "/muninn/v1/spaces/me/memory/recall", {"q": "answers", "k": 5}),
        ("DELETE", "/muninn/v1/spaces/me/memory/mem_1", None)]


def test_a_lost_answer_does_not_write_twice(form: Any, client: Any, server: Any) -> None:
    there = server(DROP, Reply(body=json.dumps(ITEM)), DROP, Reply(status=204, body=""))
    memory = client(there.url).space().memory
    form.run(memory.remember, "x")
    form.run(memory.forget, "mem_1")
    keys = [s.headers["idempotency-key"] for s in there.seen]
    assert len(keys) == 4 and keys[0] == keys[1] != keys[2] == keys[3]


def test_no_traceback_shows_what_a_person_remembers_or_asks(form: Any, client: Any, server: Any) -> None:
    memory = client(server(no(400, "invalid_request")).url).space().memory
    calls: list[Callable[[], Any]] = [lambda: form.run(memory.remember, "a-private-thing", subject="a-private-subject", tags=["a-private-tag"]),
             lambda: form.run(memory.recall, "a-private-question", subject="a-private-subject")]
    for call in calls:
        with pytest.raises(OdinError) as caught:
            call()
        assert "a-private" not in library_frames(caught.value)


def test_no_traceback_shows_the_values_of_a_prompt(form: Any, client: Any, server: Any) -> None:
    prompt = form.run(client(server(Reply(body=json.dumps(TEXT))).url).prompts.get, "answer")
    with pytest.raises(ValueError) as caught:
        prompt.render({"who": "a-private-name"})
    assert "a-private" not in library_frames(caught.value)


@pytest.mark.parametrize("route, body, named", [
    ("v1/chat/completions", {"model": "m", "messages": [{"role": "user", "content": "other"}]}, None),
    ("v1/chat/completions", {"model": "user", "messages": [{"type": "user", "content": "other"}]}, None),
    ("v1/chat/completions", {"model": "m", "messages": [{"role": "system", "content": "user"}]}, "answer@3"),
    ("p/google/v1beta/models/x:embedContent", {"content": {"parts": [{"text": "user"}]}}, None),
])
def test_what_of_a_body_names_a_prompt(form: Any, client: Any, server: Any, route: str, body: Any, named: str | None) -> None:
    there = server(Reply(body=json.dumps({**TEXT, "body": "user"})))
    odin = client(there.url)
    prompt = form.run(odin.prompts.get, "answer")
    with odin.trace("answer"):
        prompt.render()
        form.run(odin.http.request, "POST", f"/huginn/{route}", answer="json", json=Hidden(body))
    sent = [s for s in there.seen if s.url.startswith("/huginn/")]
    assert sent[0].headers.get("odin-prompt") == named


def test_a_slow_failed_fetch_keeps_the_newer_version(form: Any, client: Any, server: Any, clock: list[float]) -> None:
    odin = client(server(FOUND).url)
    form.run(odin.prompts.get, "answer")
    prompts = odin.prompts
    slot = ("answer", "production", None)
    older = prompts._kept[slot]
    newer = dataclasses.replace(older, served={**older.served, "version": 4}, until=clock[0] + 60, stale=False)
    prompts._kept[slot] = newer  # answered while the older call was still on its way
    kept = prompts._failed(slot, older, OdinError("late", status=503))
    assert (kept.version, kept.stale, prompts._kept[slot]) == (4, False, newer)
