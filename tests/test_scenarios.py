"""The runner of the scenarios in scenarios/, which the libraries for JavaScript and Python share."""

from __future__ import annotations

import base64
import contextvars
import hashlib
import json
import secrets
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, build_opener, urlopen

import pytest

from iraven_odin import Odin, OdinError
from iraven_odin.raw import huginn

KEY = "odin_test_0123456789abcdef"
# Which version a model call should name, by what it says.
VERSION = {"Hello you": "answer@3", "Goodbye you": "farewell@5"}
FOLDER = Path(__file__).resolve().parent.parent / "scenarios"
SCENARIOS = sorted(file.stem for file in FOLDER.glob("*.yaml"))


class Stay(HTTPRedirectHandler):
    def redirect_request(self, *args: Any) -> None:
        return None


def signed_in(base: str) -> str:
    """A user's access token. This library has no sign-in: the harness does what a browser does and hands it over."""
    verifier = secrets.token_urlsafe(48)
    asked = {"response_type": "code", "client_id": "app_scenarios", "redirect_uri": "http://app.localhost/",
             "state": "s", "nonce": "n", "code_challenge_method": "S256",
             "code_challenge": base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")}
    try:
        build_opener(Stay).open(f"{base}/heimdall/authorize?{urlencode(asked)}", timeout=10)
    except HTTPError as sent_on:
        code = parse_qs(urlsplit(sent_on.headers["location"]).query)["code"][0]
    given = {"grant_type": "authorization_code", "code": code, "client_id": asked["client_id"],
             "redirect_uri": asked["redirect_uri"], "code_verifier": verifier}
    with urlopen(f"{base}/heimdall/token", urlencode(given).encode(), timeout=10) as answer:
        return str(json.load(answer)["access_token"])


def other_writes_first(base: str, given: dict[str, Any]) -> None:
    with urlopen(f"{base}/_other_writes_first", json.dumps(given).encode(), timeout=10):
        pass


def send(odin: Odin, messages: Any) -> None:
    """A model call with these messages. The vendors' libraries are not installed here."""
    huginn.createChatCompletion(odin.http, body={"model": "chat", "messages": messages})


def prompt_call(odin: Odin, given: dict[str, Any]) -> None:
    with odin.trace("work"):
        send(odin, odin.prompts.get(given["name"]).render(given["values"]))
    odin.flush()


def two_calls(odin: Odin, given: dict[str, Any]) -> None:
    """Both are filled in before the first is sent; the first is sent again, as a vendor's library does after a failure."""
    with odin.trace("work"):
        first, second = [odin.prompts.get(name).render(given["values"]) for name in given["names"]]
        for messages in (first, second, first):
            send(odin, messages)
    odin.flush()


def prompts_named(base: str) -> dict[str, Any]:
    calls = seen(base)["calls"]
    return {"calls": len(calls), "named": [call.get("odin-prompt", "") for call in calls],
            "wrong": [call for call in calls if call.get("odin-prompt") not in (None, VERSION[call["said"][0]])]}


def seen(base: str) -> Any:
    with urlopen(f"{base}/_seen", timeout=10) as answer:
        return json.load(answer)


def nested(odin: Odin) -> None:
    def branch(name: str) -> None:
        with odin.span(name):
            time.sleep(0.01)
            with odin.span(f"{name}1"):
                pass

    with odin.trace("root"):
        threads = [threading.Thread(target=contextvars.copy_context().run, args=(branch, name)) for name in "ab"]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    odin.flush()


def model_call(odin: Odin) -> None:
    with odin.trace("root"), odin.span("model"):
        huginn.createChatCompletion(odin.http, body={"model": "chat", "messages": [{"role": "user", "content": "x"}]})
    odin.flush()


def loop(odin: Odin, count: int) -> dict[str, float]:
    begun = time.monotonic()
    for _ in range(count):
        with odin.trace("slow-saga"):
            pass
    odin.space().info()
    return {"took_ms": (time.monotonic() - begun) * 1000}


def tree(base: str) -> list[str]:
    spans = seen(base)["spans"]
    names = {s.get("span_id", s.get("span", s.get("id"))): s["name"] for s in spans}
    return sorted(f"{names.get(s.get('parent_id', s.get('parent')), '')}>{s['name']}" for s in spans)


def joined(base: str) -> str | None:
    told = seen(base)
    wanted = told["calls"][-1].get("odin-parent-id")
    return next((s["name"] for s in told["spans"] if s.get("span_id", s.get("span", s.get("id"))) == wanted), None)


DO: dict[str, Callable[[Odin, str, dict[str, Any]], Any]] = {
    "space.info": lambda o, b, w: o.space().info(),
    "space.files.write": lambda o, b, w: o.space().files.write(w["path"], w["text"], base=w["base"]),
    "space.files.update": lambda o, b, w: o.space().files.update(w["path"], lambda old: old + w["append"]),
    "space.files.read": lambda o, b, w: {"text": o.space().files.read(w["path"]).text},
    "space.table.create": lambda o, b, w: o.space().table(w["path"]).create(w["statements"]),
    "space.table.exec": lambda o, b, w: o.space().table(w["path"]).exec(w["base"], [{"sql": w["sql"], "params": w["params"]}]),
    "space.table.query": lambda o, b, w: o.space().table(w["path"]).query(w["sql"]),
    "space.collection.create": lambda o, b, w: o.space().collection(w["path"]).create(w["dimension"]),
    "space.collection.upsert": lambda o, b, w: o.space().collection(w["path"]).upsert(w["items"]),
    "space.collection.query": lambda o, b, w: {
        "ids": [item["id"] for item in o.space().collection(w["path"]).query(w["vector"], k=w["k"])]},
    "space.memory.remember": lambda o, b, w: o.space().memory.remember(w["text"])["id"],
    "space.memory.recall": lambda o, b, w: {"texts": [item["text"] for item in o.space().memory.recall(w["q"])]},
    "space.memory.forget": lambda o, b, w: o.space().memory.forget(w["id"]),
    "prompt.render": lambda o, b, w: {"messages": o.prompts.get(w["name"]).render(w["values"])},
    "prompt.call": lambda o, b, w: prompt_call(o, w),
    "prompt.two_calls": lambda o, b, w: two_calls(o, w),
    "server.prompts_named": lambda o, b, w: prompts_named(b),
    "server.other_writes_first": lambda o, b, w: other_writes_first(b, w),
    "trace.nested": lambda o, b, w: nested(o),
    "trace.model_call": lambda o, b, w: model_call(o),
    "trace.loop": lambda o, b, w: loop(o, w["count"]),
    "server.tree": lambda o, b, w: {"tree": tree(b)},
    "server.model_call": lambda o, b, w: {"joined_to": joined(b)},
}


def run(name: str, broken: bool) -> None:
    steps = json.loads((FOLDER / f"{name}.yaml").read_text(encoding="utf-8"))["steps"]
    command = [sys.executable, "-I", str(FOLDER / "fake.py"), *(["--break", name] if broken else [])]
    fake = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    clients: dict[str, Odin] = {}
    saved: dict[str, Any] = {}
    try:
        assert fake.stdout is not None
        base = f"http://127.0.0.1:{int(fake.stdout.readline())}"
        for step in steps:
            todo = DO.get(step["do"])
            assert todo, f"this runner does not know {step['do']!r}"
            if step["as"] not in clients:
                key = signed_in(base) if step["as"] == "signed_in_user" else KEY
                clients[step["as"]] = Odin(base_url=base, key=key)
            odin = clients[step["as"]]
            given = {name: saved[value[1:]] if isinstance(value, str) and value.startswith("$") else value
                     for name, value in step.get("with", {}).items()}
            try:
                answer = todo(odin, base, given)
            except (OdinError, ValueError) as error:
                code = error.code if isinstance(error, OdinError) else "missing_variable" if "no value for" in str(error) else ""
                if code != step.get("expect_error"):
                    raise
                continue
            assert "expect_error" not in step, f"{step['do']} did not fail"
            wanted = dict(step.get("expect", {}))
            if "under_ms" in wanted:
                assert answer["took_ms"] < wanted.pop("under_ms")
            for key, value in wanted.items():
                assert answer[key] == value
            if "save" in step:
                saved[step["save"]] = answer
    finally:
        fake.kill()
        fake.wait()


@pytest.mark.parametrize("name", SCENARIOS)
def test_scenario(name: str) -> None:
    run(name, False)


@pytest.mark.parametrize("name", SCENARIOS)
def test_scenario_is_red_when_the_server_does_it_wrong(name: str) -> None:
    with pytest.raises((AssertionError, OdinError, ValueError)):
        run(name, True)
