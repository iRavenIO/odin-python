"""`odin.auth.verify`: the check of a user's token on a customer's server."""

import asyncio
import base64
import copy
import hashlib
import hmac
import importlib.util
import json
import logging
import os
import pickle
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

from fake import DROP, HOLD, KEY, Child, Reply, no
from iraven_odin import AsyncOdin, Odin, OdinError, User, _http
from test_client import shown_frames

APP = "cli_01testtesttesttesttesttest"
OTHER = "cli_01testtesttesttesttestaaaa"
USER = "usr_01testtesttesttesttesttest"
SESSION = "ses_01testtesttesttesttesttest"
NOW = 1_800_000_000
PATH = "/heimdall/.well-known/jwks.json"


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class Signer:
    def __init__(self, kid: str) -> None:
        self.kid = kid
        self.private = ec.generate_private_key(ec.SECP256R1())
        numbers = self.private.public_key().public_numbers()
        self.jwk = {"kty": "EC", "crv": "P-256", "x": b64(numbers.x.to_bytes(32, "big")),
                    "y": b64(numbers.y.to_bytes(32, "big")), "kid": kid, "use": "sig", "alg": "ES256"}

    def sign(self, text: bytes) -> bytes:
        r, s = decode_dss_signature(self.private.sign(text, ec.ECDSA(hashes.SHA256())))
        return r.to_bytes(32, "big") + s.to_bytes(32, "big")

    def token(self, issuer: str, header: Any = None, sign: Callable[[bytes], bytes] | None = None, **changes: Any) -> str:
        """An access token as Heimdall makes it. A change to None leaves the claim out."""
        claims = {"iss": f"{issuer}/heimdall", "sub": USER, "tid": "ten_1", "aud": ["odin", APP], "sid": SESSION,
                  "cid": APP, "iat": NOW, "exp": NOW + 600, "scope": "openid huginn.call", "groups": ["grp_1"],
                  "attrs": {"city": "Oslo"}, "amr": ["pwd"], **changes}
        claims = {name: value for name, value in claims.items() if value is not None}
        head = {"alg": "ES256", "typ": "JWT", "kid": self.kid, **(header or {})}
        text = ".".join(b64(json.dumps(part).encode()) for part in (head, claims))
        return f"{text}.{b64((sign or self.sign)(text.encode()))}"


ONE, TWO = Signer("one"), Signer("two")


def keys(*signers: Signer, **more: Any) -> Reply:
    return Reply(body=json.dumps({"keys": [s.jwk for s in signers]}), **more)


class Clock:
    def __init__(self) -> None:
        self.now, self.wall = 1000.0, float(NOW)


@pytest.fixture(autouse=True)
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    one = Clock()
    monkeypatch.setattr("iraven_odin._http._now", lambda: one.now)
    monkeypatch.setattr("iraven_odin._http._clock", lambda: one.wall)
    return one


def verify(form: Any, odin: Any, token: Any, audience: Any = APP) -> User:
    user = form.run(odin.auth.verify, token, audience=audience)
    assert isinstance(user, User)
    return user


def refused(form: Any, odin: Any, token: Any, audience: Any = APP) -> OdinError:
    with pytest.raises(OdinError) as caught:
        verify(form, odin, token, audience)
    return caught.value


def invalid(form: Any, odin: Any, token: Any, audience: Any = APP) -> bool:
    error = refused(form, odin, token, audience)
    assert (error.code, error.status, error.message, error.details) == (
        "invalid_token", 401, "the token is not valid", {}), "no word on which check failed"
    return True


# A good token


def test_Verify_GoodToken(form: Any, client: Any, server: Any) -> None:
    there = server(keys(ONE))
    odin = client(there.url)
    user = verify(form, odin, ONE.token(there.url))
    assert user == User(id=USER, client=APP, session=SESSION, expires_at=NOW + 600, scopes=("openid", "huginn.call"),
                        groups=("grp_1",), attributes={"city": "Oslo"})
    assert "Oslo" not in repr(user)
    bare = verify(form, odin.for_user("usr_x").with_timeout(5), ONE.token(there.url, scope=None, groups=None, attrs=None))
    assert (bare.scopes, bare.groups, bare.attributes) == ((), (), {})
    assert [(s.method, s.url) for s in there.seen] == [("GET", PATH)], "the keys are kept, for derived clients too"
    assert "authorization" not in there.seen[0].headers and "odin-user" not in there.seen[0].headers


def test_it_needs_no_key(form: Any, server: Any) -> None:
    there = server(keys(ONE))
    assert verify(form, form.client(base_url=there.url + "/"), ONE.token(there.url)).id == USER


def test_the_example(form: Any, client: Any, server: Any) -> None:
    file = Path(__file__).parent.parent / "examples" / "verify.py"
    spec = importlib.util.spec_from_file_location("example", file)
    assert spec is not None and spec.loader is not None
    example = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(example)
    there = server(keys(ONE))
    odin, check = client(there.url), form.raw(example, "user_of")
    assert form.run(check, odin, "Bearer " + ONE.token(there.url)).id == USER
    assert form.run(check, odin, "Bearer x") == 401
    assert form.run(check, client(server(Reply(404)).url), "Bearer " + ONE.token(there.url)) == 503


# What is refused


@pytest.mark.parametrize("changes", [
    {"iss": "https://other.example/heimdall"}, {"iss": "BASE"}, {"iss": "BASE/heimdall/"}, {"iss": None},
    {"aud": ["odin", OTHER], "cid": OTHER}, {"aud": ["odin"]}, {"aud": APP}, {"aud": [APP]}, {"aud": None},
    {"aud": f"odin {APP}"}, {"aud": {"odin": 1, APP: 1}},
    {"exp": NOW - 60}, {"exp": None}, {"exp": str(NOW + 600)}, {"exp": True}, {"exp": float("inf")},
    {"nbf": NOW + 61}, {"nbf": "0"}, {"iat": NOW + 61}, {"iat": None},
    {"sub": "odin-internal"}, {"sub": None}, {"sub": USER + "\n"}, {"sid": None}, {"sid": "ses_1"}, {"cid": None},
    {"scope": 5}, {"scope": "a  b"}, {"scope": "A"}, {"scope": " ".join(["a"] * 21)},
    {"groups": "grp_1"}, {"groups": [1]}, {"attrs": ["a"]}, {"attrs": {"a": 1}},
], ids=str)
def test_Verify_WrongIssuerAudienceExpiry(form: Any, client: Any, server: Any, changes: Any) -> None:
    there = server(keys(ONE))
    changes = {n: v.replace("BASE", there.url) if isinstance(v, str) else v for n, v in changes.items()}
    assert invalid(form, client(there.url), ONE.token(there.url, **changes))


def test_the_leeway_is_60_seconds(form: Any, client: Any, server: Any) -> None:
    there = server(keys(ONE))
    odin = client(there.url)
    goods: list[Any] = [{"exp": NOW - 59}, {"nbf": NOW + 60}, {"iat": NOW + 60}]
    for good in goods:
        assert verify(form, odin, ONE.token(there.url, **good)).id == USER


def test_the_issuer_is_the_configured_address(form: Any, client: Any, server: Any) -> None:
    there = server(keys(ONE))
    behind = client(there.url + "/behind")
    assert invalid(form, behind, ONE.token(there.url))
    assert verify(form, behind, ONE.token(there.url + "/behind")).id == USER
    assert {s.url for s in there.seen} == {"/behind" + PATH}


@pytest.mark.parametrize("audience", ["", "odin", [], [""], [APP, "odin"], None, 5, [5], APP.encode()], ids=str)
def test_an_audience_that_checks_nothing_is_refused(form: Any, client: Any, server: Any, audience: Any) -> None:
    there = server(keys(ONE))
    with pytest.raises(ValueError, match="audience"):
        verify(form, client(there.url), ONE.token(there.url), audience)
    assert there.seen == []


def test_the_audience_must_be_given(form: Any, client: Any, server: Any) -> None:
    there = server(keys(ONE))
    with pytest.raises(TypeError, match="audience"):
        form.run(client(there.url).auth.verify, ONE.token(there.url))


def test_one_of_several_applications(form: Any, client: Any, server: Any) -> None:
    there = server(keys(ONE))
    odin = client(there.url)
    assert verify(form, odin, ONE.token(there.url), [OTHER, APP]).client == APP
    assert invalid(form, odin, ONE.token(there.url), [OTHER, "cli_x"])


def test_the_algorithm_is_never_the_tokens_choice(form: Any, client: Any, server: Any) -> None:
    there = server(keys(ONE))
    odin = client(there.url)
    assert verify(form, odin, ONE.token(there.url)).id == USER
    public = ONE.private.public_key()
    pem = public.public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    point = public.public_bytes(serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint)

    def nothing(text: bytes) -> bytes:
        return b""

    for algorithm in ("none", "None", "", None, ["ES256"], "es256", "ES384", "RS256", "HS256"):
        assert invalid(form, odin, ONE.token(there.url, {"alg": algorithm}))
        assert invalid(form, odin, ONE.token(there.url, {"alg": algorithm}, nothing))
    for secret in (pem, pem.strip(), point, json.dumps(ONE.jwk).encode()):
        for algorithm in ("HS256", "ES256"):
            def mac(text: bytes, secret: bytes = secret) -> bytes:
                return hmac.new(secret, text, hashlib.sha256).digest()

            assert invalid(form, odin, ONE.token(there.url, {"alg": algorithm}, mac))
            assert invalid(form, odin, ONE.token(there.url, {"alg": algorithm}, lambda text: mac(text) * 2))
    assert len(there.seen) == 1


@pytest.mark.parametrize("name", ["jku", "x5u", "jwk", "x5c", "crit"])
def test_a_key_that_the_token_brings_is_refused(form: Any, client: Any, server: Any, name: str) -> None:
    there, theirs = server(keys(ONE)), server(keys(TWO))
    value: Any = {"jwk": TWO.jwk, "x5c": ["a"], "crit": ["exp"]}.get(name, theirs.url + PATH)
    odin = client(there.url)
    for signer in (TWO, ONE):
        for kid in ("one", "two"):
            assert invalid(form, odin, signer.token(there.url, {name: value, "kid": kid}))
    assert theirs.seen == [] and there.seen == []


def test_a_token_that_is_damaged(form: Any, client: Any, server: Any) -> None:
    there = server(keys(ONE))
    odin = client(there.url)
    good = ONE.token(there.url)
    head, body, signature = good.split(".")
    more = ONE.token(there.url, sub="usr_01testtesttesttesttestaaaa").split(".")[1]
    # The last character of 64 bytes has bits that say nothing; another one there is another text.
    twin = signature[:-1] + "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"[
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".index(signature[-1]) + 1]
    zero = b64(bytes(64))
    bad: list[Any] = [
        "", "x", "..", f"{head}.{body}", f"{head}.{body}.", f"{head}.{more}.{signature}", f"{head}.{body}.{zero}",
        f"{head}.{body}.{twin}", good + "=", good + "\n", " " + good, "Bearer " + good, good + ".x", KEY, None, 5,
        good.encode(), f"{b64(b'[]')}.{body}.{signature}", f"{b64(b'{')}.{body}.{signature}",
        f"{b64(b'[' * 2500)}.{body}.{signature}", TWO.token(there.url, {"kid": "one"}),
        ONE.token(there.url, {"kid": ["one"]}), ONE.token(there.url, {"kid": None}), ONE.token(there.url, {"kid": ""}),
        ONE.token(there.url, amr=["x" * 4096]), good[:40] + "\u00e9" + good[41:],
    ]
    for token in bad:
        assert invalid(form, odin, token), token
    signed = f"{head}.{b64(b'[]')}"
    assert invalid(form, odin, f"{signed}.{b64(ONE.sign(signed.encode()))}")
    assert verify(form, odin, good).id == USER
    assert len(there.seen) == 1


# The published keys


def test_Verify_UnknownKidFetchesOnce(form: Any, client: Any, server: Any, clock: Clock) -> None:
    there = server(keys(ONE), keys(ONE), keys(ONE, TWO))
    odin = client(there.url)
    assert invalid(form, odin, ONE.token(there.url, {"kid": "made-up"}))
    assert len(there.seen) == 1, "a set that was read for this very call is not read again"
    clock.now += 1
    for number in range(50):
        assert invalid(form, odin, ONE.token(there.url, {"kid": f"made-up-{number}"}))
    assert len(there.seen) == 2
    clock.now += 59
    assert invalid(form, odin, TWO.token(there.url))
    assert len(there.seen) == 2
    clock.now += 1
    assert verify(form, odin, TWO.token(there.url)).id == USER, "a new key is found"
    assert verify(form, odin, ONE.token(there.url)).id == USER
    assert len(there.seen) == 3


def test_the_keys_are_kept_for_5_minutes(form: Any, client: Any, server: Any, clock: Clock) -> None:
    there = server(keys(ONE, TWO), keys(TWO))
    odin = client(there.url)
    assert verify(form, odin, ONE.token(there.url)).id == USER
    clock.now += 299
    assert verify(form, odin, ONE.token(there.url)).id == USER
    assert len(there.seen) == 1
    clock.now += 1
    assert invalid(form, odin, ONE.token(there.url)), "a key that is no longer published"
    assert len(there.seen) == 2


@pytest.mark.parametrize("reply", [
    Reply(404), no(401, "invalid_token"), Reply(302, headers={"location": "/x"}), Reply(body="x"), Reply(body="[]"),
    Reply(body="{}"), Reply(body='{"keys": {}}'), Reply(204), DROP, Reply(body='{"keys": []}'),
    Reply(body=json.dumps({"keys": [{**ONE.jwk, "use": "enc"}]})),
], ids=["404", "401", "302", "not JSON", "list", "empty", "object", "204", "drop", "no key", "no usable key"])
def test_keys_that_cannot_be_read_refuse_the_token(
    form: Any, client: Any, server: Any, clock: Clock, reply: Reply
) -> None:
    dropped = 4 if reply is DROP else 1
    there = server(keys(ONE), *[reply] * dropped, keys(ONE))
    odin = client(there.url)
    assert verify(form, odin, ONE.token(there.url)).id == USER
    clock.now += 300
    for _ in range(20):
        clock.now += 0.1
        error = refused(form, odin, ONE.token(there.url))
        assert (error.code, error.status) == ("store_unavailable", 503), "not judged: this must not sign the user out"
        assert error.message.startswith("the published keys could not be read")
    assert len(there.seen) == 1 + dropped, "no flood while the keys cannot be read"
    clock.now += 5
    assert verify(form, odin, ONE.token(there.url)).id == USER


def test_a_new_key_for_many_callers_at_the_same_moment(server: Any, clock: Clock) -> None:
    """While the set is read for one new key id, the others with this id wait and are not refused."""
    go = threading.Event()
    there = server(keys(ONE), keys(ONE, TWO, after=go))

    async def main() -> None:
        async with AsyncOdin(base_url=there.url) as odin:
            await odin.auth.verify(ONE.token(there.url), audience=APP)
            clock.now += 1
            tasks = [asyncio.create_task(odin.auth.verify(TWO.token(there.url), audience=APP)) for _ in range(20)]
            while len(there.seen) < 2 and not all(task.done() for task in tasks):
                await asyncio.sleep(0)
            assert (await odin.auth.verify(ONE.token(there.url), audience=APP)).id == USER, "a kept key does not wait"
            go.set()
            assert [user.id for user in await asyncio.gather(*tasks)] == [USER] * 20

    asyncio.run(main())
    assert len(there.seen) == 2


def test_a_failed_reading_ends_the_check_that_waited_for_it(form: Any, client: Any, server: Any, monkeypatch: Any) -> None:
    """Also when the check comes back to it after the pause: it does not begin another reading."""
    monkeypatch.setattr("iraven_odin.auth.FAILED_AGAIN", 0.0)
    there = server(Reply(404), keys(ONE))
    assert refused(form, client(there.url), ONE.token(there.url)).code == "store_unavailable"
    assert len(there.seen) == 1


def test_an_unknown_kid_while_the_keys_cannot_be_read(form: Any, client: Any, server: Any, clock: Clock) -> None:
    there = server(keys(ONE), Reply(404), keys(ONE, TWO))
    odin = client(there.url)
    assert verify(form, odin, ONE.token(there.url)).id == USER
    clock.now += 1
    for seconds in (0, 5, 54):
        clock.now += seconds
        assert refused(form, odin, TWO.token(there.url)).code == "store_unavailable"
        assert verify(form, odin, ONE.token(there.url)).id == USER, "a kept key still serves"
    assert len(there.seen) == 2
    clock.now += 1
    assert verify(form, odin, TWO.token(there.url)).id == USER


def test_a_published_key_of_another_kind_is_left_out(form: Any, client: Any, server: Any) -> None:
    changes: list[Any] = [{"kty": "RSA"}, {"crv": "P-384"}, {"use": "enc"}, {"alg": "ES384"}, {"x": b64(bytes(32))},
                          {"x": ONE.jwk["x"][:-4]}, {"x": 5}, {"y": None}, {"kid": 5}]
    for change in changes:
        listed = json.dumps({"keys": [None, "x", {**ONE.jwk, **change}, TWO.jwk]})
        there = server(Reply(body=listed))
        odin = client(there.url)
        assert invalid(form, odin, ONE.token(there.url)), change
        assert verify(form, odin, TWO.token(there.url)).id == USER


# Many at once


def test_many_threads_read_the_keys_once(server: Any) -> None:
    go = threading.Event()
    there = server(keys(ONE, after=go))
    found: list[str] = []
    with Odin(base_url=there.url) as odin:
        def work() -> None:
            found.append(odin.auth.verify(ONE.token(there.url), audience=APP).id)

        threads = [threading.Thread(target=work) for _ in range(20)]
        for thread in threads:
            thread.start()
        go.set()
        for thread in threads:
            thread.join(30)
    assert found == [USER] * 20 and len(there.seen) == 1


def test_many_tasks_read_the_keys_once_and_a_cancelled_one_harms_none(server: Any) -> None:
    go = threading.Event()
    there = server(keys(ONE, after=go))

    async def main() -> None:
        async with AsyncOdin(base_url=there.url) as odin:
            token = ONE.token(there.url)
            first = asyncio.create_task(odin.auth.verify(token, audience=APP))
            while not there.seen and not first.done():
                await asyncio.sleep(0)
            others = [asyncio.create_task(odin.auth.verify(token, audience=APP)) for _ in range(20)]
            await asyncio.sleep(0)
            first.cancel()
            with pytest.raises(asyncio.CancelledError) as caught:
                await first
            assert token not in shown_frames(caught.value)
            go.set()
            assert [user.id for user in await asyncio.gather(*others)] == [USER] * 20

    asyncio.run(main())
    assert len(there.seen) == 1


def test_the_time_limit_is_the_callers_own(form: Any, client: Any, server: Any, monkeypatch: Any) -> None:
    go = threading.Event()
    there = server(keys(ONE, after=go))
    odin = client(there.url)
    error = refused(form, odin.with_timeout(0.05), ONE.token(there.url))
    assert (error.code, error.status, error.details) == ("store_unavailable", 503, {"reason": "timeout"})
    go.set()
    assert verify(form, odin, ONE.token(there.url)).id == USER, "the reading went on for the next caller"
    assert len(there.seen) == 1


def test_a_reading_has_a_limit_of_its_own(form: Any, client: Any, server: Any, monkeypatch: Any) -> None:
    monkeypatch.setattr("iraven_odin.auth.LONGEST_READING", 0.1)
    monkeypatch.setattr("iraven_odin._http._now", time.monotonic)
    seen: list[float | None] = []
    real = _http.Call.request

    def request(self: Any) -> Any:
        if self.url.endswith(PATH):  # the traces of an earlier test may be on their way in another thread
            seen.append(self.settings.timeout)
            assert self.settings.timeout is not None, "a reading without an end"
        return real(self)

    monkeypatch.setattr(_http.Call, "request", request)
    error = refused(form, client(server(HOLD).url, timeout=None), ONE.token("x"))
    assert seen == [0.1] and (error.code, error.details) == ("store_unavailable", {"reason": "timeout"})


@pytest.mark.parametrize("moment", ["reading", "locked", "reading for a new key"])
def test_a_fork_while_the_keys_are_read(server: Any, clock: Clock, moment: str) -> None:
    """The child has neither the thread that reads nor the one that holds the lock."""
    if not hasattr(os, "fork"):
        assert sys.platform == "win32"  # the one system without it: there is nothing to reset there
        return
    go = threading.Event()
    held = [keys(ONE)] if moment == "reading for a new key" else []
    there = server(*held, *([] if moment == "locked" else [keys(ONE, TWO, after=go)]), keys(ONE, TWO))
    odin = Odin(base_url=there.url, timeout=10)
    if held:
        odin.auth.verify(ONE.token(there.url), audience=APP)
        clock.now += 1
    token = TWO.token(there.url)
    beside = threading.Thread(target=lambda: odin.auth.verify(token, audience=APP))
    if moment == "locked":
        odin.auth._reader.lock.acquire()
    else:
        beside.start()
        while len(there.seen) <= len(held) and beside.is_alive():
            beside.join(0.001)
    try:
        assert Child(lambda: odin.auth.verify(token, audience=APP).id).result() == USER
    finally:
        go.set()
        if moment == "locked":
            odin.auth._reader.lock.release()
        else:
            beside.join(30)
    assert odin.auth.verify(token, audience=APP).id == USER, "the parent goes on"


def test_a_fork_while_a_task_reads_the_keys(server: Any) -> None:
    if not hasattr(os, "fork"):
        assert sys.platform == "win32"
        return
    go = threading.Event()
    there = server(keys(ONE, after=go), keys(ONE))
    odin = AsyncOdin(base_url=there.url, timeout=10)
    token = ONE.token(there.url)

    async def check() -> bool:
        return (await odin.auth.verify(token, audience=APP)).id == USER

    async def main() -> None:
        first = asyncio.create_task(check())
        while not there.seen and not first.done():
            await asyncio.sleep(0)
        try:
            assert Child(lambda: asyncio.run(check())).result() is True
        finally:
            go.set()
        assert await first
        await odin.aclose()

    asyncio.run(main())


# The user


def test_a_user_can_be_hashed_and_not_changed(form: Any, client: Any, server: Any) -> None:
    there = server(keys(ONE))
    odin = client(there.url)
    first, second = (verify(form, odin, ONE.token(there.url)) for _ in range(2))
    other = verify(form, odin, ONE.token(there.url, attrs={"city": "Rome"}))
    assert first == second and hash(first) == hash(second) and len({first, second, other}) == 2
    assert dict(first.attributes) == {"city": "Oslo"} == first.attributes and first.attributes["city"] == "Oslo"
    changed: Any = first.attributes
    with pytest.raises(TypeError):
        changed["city"] = "Rome"
    with pytest.raises(TypeError):
        del changed["city"]
    with pytest.raises(AttributeError):
        changed.clear()
    given = {"a": "b"}
    made = User(USER, APP, SESSION, NOW, attributes=given)
    given["a"] = "c"
    assert made.attributes == {"a": "b"}
    assert "Oslo" not in repr(first.attributes)
    for copied in (copy.deepcopy(first), pickle.loads(pickle.dumps(first))):
        assert copied == first and hash(copied) == hash(first)


# Secrets, and the package that checks a signature


def test_no_token_in_an_error_a_log_or_a_traceback(form: Any, client: Any, server: Any, caplog: Any) -> None:
    caplog.set_level(logging.DEBUG)
    there = server(keys(ONE))
    good = client(there.url)
    calls: Any = [
        (good, ONE.token(there.url, exp=1), APP), (good, ONE.token(there.url)[:-9], APP),
        (good, TWO.token(there.url, {"kid": "one"}), APP), (good, ONE.token(there.url), ""),
        (client(server(Reply(404)).url), ONE.token(there.url), APP), (client(server(DROP).url), ONE.token(there.url), APP),
        (client(server(keys(ONE, after=threading.Event())).url, timeout=0.05), ONE.token(there.url), APP),
    ]
    for odin, token, audience in calls:
        with pytest.raises((OdinError, ValueError)) as caught:
            verify(form, odin, token, audience)
        frames = shown_frames(caught.value)
        assert "auth.py" in frames
        for part in token.split("."):
            assert part not in frames and part not in repr(caught.value) + str(caught.value)
        assert USER not in frames and "Oslo" not in frames
        assert caught.value.__context__ is None and caught.value.__cause__ is None
        assert token.split(".")[2] not in caplog.text
    assert KEY not in repr(good.auth) + repr(vars(good.auth))


def test_without_the_package_it_says_what_to_install(form: Any, client: Any, server: Any, monkeypatch: Any) -> None:
    there = server(keys(ONE))
    for name in [name for name in sys.modules if name.split(".")[0] == "cryptography"]:
        monkeypatch.setitem(sys.modules, name, None)
    with pytest.raises(ImportError, match=r"iraven-odin\[verify\]"):
        form.run(client(there.url).auth.verify, "x", audience=APP)
