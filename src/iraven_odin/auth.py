"""`odin.auth.verify`: a customer's server checks the access token that a user's application sent.

The library asks nobody about a token: it reads the published keys of the installation, keeps them, and judges
by itself. So it cannot know that a session was ended: such a token stays valid until it expires.
"""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import json
import math
import re
import threading
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any, TypeGuard

import httpx

from . import _http
from ._errors import OdinError
from ._fork import Known, known, usable
from ._secret import Hidden
from .raw import heimdall

ALGORITHM = "ES256"  # the only one; the header of a token must say the same
PLATFORM = "odin"  # in the audience of every access token, whatever its application
LEEWAY = 60  # seconds that the clocks may differ
KEPT = 300.0  # how long the published keys are used
UNKNOWN_AGAIN = 60.0  # between two readings for a key id that is not in the kept set
FAILED_AGAIN = 5.0  # after a reading that failed
LONGEST_READING = 10.0
LONGEST_TOKEN = 4096
MOST_SCOPES = 20

FORM = re.compile(r"([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]{86})")
# A header with one of these brings its own key, or asks for something this library does not know.
FOREIGN = ("jku", "jwk", "x5u", "x5c", "crit")
USER = re.compile(r"usr_[0-7][0-9a-hjkmnp-tv-z]{25}")
SESSION = re.compile(r"ses_[0-7][0-9a-hjkmnp-tv-z]{25}")
SCOPE = re.compile(r"[a-z0-9._]{1,64}")


class _Attributes(Mapping[str, str]):
    """A mapping that cannot be changed, so that a `User` can be hashed. Its print shows the names alone."""

    __slots__ = ("_values",)

    def __init__(self, values: Mapping[str, str]) -> None:
        self._values = dict(values)

    def __getitem__(self, name: str) -> str:
        return self._values[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)

    def __hash__(self) -> int:
        return hash(frozenset(self._values.items()))

    def __repr__(self) -> str:
        return f"<attributes {', '.join(self._values)}>"


@dataclass(frozen=True)
class User:
    """The user of a token that was checked, and what the token allows.

    `client` is the application the user signed in to. `groups` and `attributes` are there only when the
    token has a scope of a product, such as huginn.call.
    """

    id: str
    client: str
    session: str
    expires_at: int  # seconds since 1970
    scopes: tuple[str, ...] = ()
    groups: tuple[str, ...] = ()
    attributes: Mapping[str, str] = field(default_factory=dict, repr=False)  # read only

    def __post_init__(self) -> None:
        object.__setattr__(self, "attributes", _Attributes(self.attributes))


class _Token:
    """The parts of a token. It has no print of its own, so a traceback shows none of them."""

    def __init__(self, signed: bytes, signature: bytes, kid: str, claims: dict[str, Any]) -> None:
        self.signed = signed
        self.signature = signature
        self.kid = kid
        self.claims = claims


class _Keys:
    """The published keys: one set for a client and all clients made from it."""

    def __init__(self) -> None:
        self.held: dict[str, Any] | None = None
        self.read = -math.inf  # when the reading of the held set began
        self.asked = -math.inf  # the last reading for an unknown key id
        self.failure: OdinError | None = None  # of the last reading
        self.failed = -math.inf

    def find(self, kid: str, began: float, reading: bool) -> tuple[bool, Any]:
        """Whether the keys must be read first; and the key, or None when there is no such key.

        `began` is when the check of the token began, `reading` whether the keys are being read now.
        Raises when the keys cannot be known now.
        """
        now = _http._now()
        fresh = self.held is not None and now - self.read < KEPT
        if fresh and self.held is not None and kid in self.held:
            return False, self.held[kid]
        if reading:
            return True, None
        # Made-up ids and a server that does not answer must not become a flood of requests.
        known = fresh and (self.read >= began or now - self.asked < UNKNOWN_AGAIN)
        # A reading that failed during this very check is its answer, however late the check comes back to it.
        failed = self.failed >= began or now - self.failed < FAILED_AGAIN
        if self.failure is not None and (known or failed):
            raise _unread(self.failure)
        if known:
            return False, None
        if fresh:
            self.asked = now
        return True, None

    def take(self, began: float, answer: Any) -> None:
        keys = _published(answer)
        if keys is None:
            self.fail(OdinError("the answer holds no key that can be used"))
        else:
            self.held, self.read, self.failure = keys, began, None

    def fail(self, error: OdinError) -> None:
        self.failure, self.failed = error, _http._now()


def _unread(error: OdinError) -> OdinError:
    """The token was not judged. This is not `invalid_token`, which would sign the user out."""
    return OdinError(
        f"the published keys could not be read: {error.message}", code="store_unavailable", status=503,
        request_id=error.request_id, details=dict(error.details) if error.status == 0 else {},
    )


def _late() -> OdinError:
    return _unread(OdinError("the time limit of the call has passed", details={"reason": "timeout"}))


def _refused() -> OdinError:
    return OdinError("the token is not valid", code="invalid_token", status=401)


def _decode(text: str) -> bytes:
    data = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    if base64.urlsafe_b64encode(data).rstrip(b"=").decode() != text:
        raise ValueError("another text for the same bytes")
    return data


def _published(answer: Any) -> dict[str, Any] | None:
    """The keys that sign tokens, by their id. One of another kind is left out. None when there is none: Heimdall
    always has a key, so such an answer says nothing about a token."""
    from cryptography.hazmat.primitives.asymmetric import ec

    listed = answer.get("keys") if isinstance(answer, dict) else None
    if not isinstance(listed, list):
        return None
    keys: dict[str, Any] = {}
    for one in listed:
        if not isinstance(one, dict) or not isinstance(one.get("kid"), str):
            continue
        kind = (one.get("kty"), one.get("crv"), one.get("use", "sig"), one.get("alg", ALGORITHM))
        if kind != ("EC", "P-256", "sig", ALGORITHM):
            continue
        try:
            x, y = _decode(one["x"]), _decode(one["y"])
            if len(x) == len(y) == 32:
                # It refuses a point that is not on the curve.
                keys[one["kid"]] = ec.EllipticCurvePublicNumbers(
                    int.from_bytes(x, "big"), int.from_bytes(y, "big"), ec.SECP256R1()
                ).public_key()
        except (KeyError, TypeError, ValueError):
            continue
    return keys or None


def _parts(token: Hidden) -> _Token | None:
    """The parts of the token, not yet checked. None when it cannot be one of ours."""
    text = token.value
    form = FORM.fullmatch(text) if isinstance(text, str) and len(text) <= LONGEST_TOKEN else None
    if form is None:
        return None
    try:
        header, claims = json.loads(_decode(form[1])), json.loads(_decode(form[2]))
        signature = _decode(form[3])
    except (ValueError, RecursionError):
        return None
    if not isinstance(header, dict) or not isinstance(claims, dict):
        return None
    kid = header.get("kid")
    if header.get("alg") != ALGORITHM or not isinstance(kid, str) or any(name in header for name in FOREIGN):
        return None
    return _Token(text.rpartition(".")[0].encode(), signature, kid, claims)


def _signed(token: _Token, key: Any) -> bool:
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature

    r, s = (int.from_bytes(half, "big") for half in (token.signature[:32], token.signature[32:]))
    try:
        key.verify(encode_dss_signature(r, s), token.signed, ec.ECDSA(hashes.SHA256()))
    except InvalidSignature:
        return False
    return True


def _seconds(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _texts(values: Collection[Any]) -> bool:
    return all(isinstance(value, str) for value in values)


def _user(claims: dict[str, Any], issuer: str, applications: frozenset[str]) -> User | None:
    """The user, when every claim is right. The signature was checked before."""
    if claims.get("iss") != issuer:
        return None
    # An identity token has the same issuer and the same key, but not the platform in its audience.
    aud = claims.get("aud")
    if not isinstance(aud, list) or not _texts(aud) or PLATFORM not in aud or applications.isdisjoint(aud):
        return None
    now = _http._clock()
    exp, iat, nbf = claims.get("exp"), claims.get("iat"), claims.get("nbf", 0)
    if not _seconds(exp) or not _seconds(iat) or not _seconds(nbf):
        return None
    if now >= exp + LEEWAY or iat > now + LEEWAY or nbf > now + LEEWAY:
        return None
    sub, sid, cid = claims.get("sub"), claims.get("sid"), claims.get("cid")
    if not isinstance(sub, str) or not isinstance(sid, str) or not isinstance(cid, str):
        return None
    if not USER.fullmatch(sub) or not SESSION.fullmatch(sid) or not cid:
        return None
    scope, groups, attributes = claims.get("scope", ""), claims.get("groups", []), claims.get("attrs", {})
    if not isinstance(scope, str) or not isinstance(groups, list) or not isinstance(attributes, dict):
        return None
    scopes = scope.split(" ") if scope else []
    if len(scopes) > MOST_SCOPES or not all(SCOPE.fullmatch(one) for one in scopes):
        return None
    if not _texts(groups) or not _texts(attributes.values()):
        return None
    return User(sub, cid, sid, exp, tuple(scopes), tuple(groups), attributes)


def _applications(audience: str | Collection[str]) -> frozenset[str]:
    names = [audience] if isinstance(audience, str) else audience
    if not isinstance(names, Collection) or not names or not _texts(names) or "" in names or PLATFORM in names:
        raise ValueError(
            'audience must be the client id of your application, or several; "odin" is in the token of every application'
        )
    return frozenset(names)


def _ready() -> None:
    """Says what to install when the optional package is not there."""
    try:
        import cryptography.hazmat.primitives.asymmetric.ec  # noqa: F401
    except ImportError:
        missing = True
    else:
        missing = False
    if missing:
        raise ImportError("odin.auth.verify needs the package cryptography: pip install 'iraven-odin[verify]'")


class _Check:
    """One check of a token. The blocking and the async form share it; between its parts they get the key."""

    def __init__(self, token: Hidden, audience: str | Collection[str], settings: _http.Settings) -> None:
        self.applications = _applications(audience)
        _ready()
        parts = _parts(token)
        if parts is None:
            raise _refused()
        self.token = parts
        self.issuer = f"{settings.base}/heimdall"
        self.timeout = settings.timeout
        self.began = _http._now()

    def left(self) -> float | None:
        return None if self.timeout is None else max(0.0, self.began + self.timeout - _http._now())

    def user(self, key: Any) -> User:
        good = key is not None and _signed(self.token, key)
        user = _user(self.token.claims, self.issuer, self.applications) if good else None
        if user is None:
            raise _refused()
        return user


def _open(settings: _http.Settings) -> _http.Settings:
    """How the keys are read. They are public, so neither the client's key nor its user goes along. One
    reading serves every caller that waits, so it has its own time limit and not that of one of them."""
    return dataclasses.replace(settings, key=None, user=None, timeout=LONGEST_READING)


class _Reader(Known):
    """Reads the keys in a thread of its own, so that no caller's end is the end of the reading."""

    def __init__(self, http: _http.Transport) -> None:
        self.http = http
        self.forked()
        known(self)

    def forked(self) -> None:
        """Begin with nothing: no key, no reading on its way and a lock that nobody holds."""
        self.keys = _Keys()
        self.lock = threading.Lock()  # guards the keys and `reading`
        self.reading: threading.Event | None = None

    def key(self, check: _Check) -> Any:
        usable(self, self.http._transport)
        while True:
            with self.lock:
                must, key = self.keys.find(check.token.kid, check.began, self.reading is not None)
                if not must:
                    return key
                done = self.reading
                if done is None:
                    done = threading.Event()
                    threading.Thread(target=self.read, args=(done,), name="odin-keys", daemon=True).start()
                    self.reading = done
            if not done.wait(check.left()):
                raise _late()

    def read(self, done: threading.Event) -> None:
        began, answer, failure = _http._now(), None, None
        try:
            answer = heimdall.getJwks(self.http)
        except OdinError as error:
            failure = error
        except Exception:  # the client was closed, for example
            failure = OdinError("the reading was broken off")
        with self.lock:
            if failure is None:
                self.keys.take(began, answer)
            else:
                self.keys.fail(failure)
            self.reading = None
        done.set()


class _AsyncReader(Known):
    """The same in a task of its own."""

    def __init__(self, http: _http.AsyncTransport) -> None:
        self.http = http
        self.forked()
        known(self)

    def forked(self) -> None:
        self.keys = _Keys()
        self.reading: asyncio.Task[None] | None = None

    async def key(self, check: _Check) -> Any:
        usable(self, self.http._transport)
        while True:
            must, key = self.keys.find(check.token.kid, check.began, self.reading is not None)
            if not must:
                return key
            if self.reading is None:
                self.reading = asyncio.create_task(self.read())
                self.reading.add_done_callback(self.over)
            # Not wait_for: a caller that goes must not take the reading with it.
            done, _ = await asyncio.wait([self.reading], timeout=check.left())
            if not done:
                raise _late()

    def over(self, task: asyncio.Task[None]) -> None:
        if self.reading is task:
            self.reading = None

    async def read(self) -> None:
        began = _http._now()
        try:
            self.keys.take(began, await heimdall.getJwks_async(self.http))
        except OdinError as error:
            self.keys.fail(error)
        except Exception:  # the client was closed, for example
            self.keys.fail(OdinError("the reading was broken off"))


class Auth:
    """`odin.auth` of a blocking client."""

    def __init__(self, settings: _http.Settings, transport: httpx.BaseTransport) -> None:
        self._settings = settings
        self._reader = _Reader(_http.Transport(_open(settings), transport))

    def _with(self, settings: _http.Settings) -> Auth:
        other = object.__new__(Auth)
        other._settings, other._reader = settings, self._reader
        return other

    def verify(self, token: str, *, audience: str | Collection[str]) -> User:
        """Check a user's access token, given without the word Bearer, and give its user.

        `audience` is the client id of your application, or several: a token of another one is refused.
        Raises `OdinError`: `invalid_token` (401) for a token that is not valid, with no word on why, and
        `store_unavailable` (503) when the published keys could not be read and the token was not judged.
        The end of a session is not known here: its token passes until it expires, within minutes.
        """
        hidden = Hidden(token)
        del token
        check = _Check(hidden, audience, self._settings)
        return check.user(self._reader.key(check))


class AsyncAuth:
    """`odin.auth` of an async client."""

    def __init__(self, settings: _http.Settings, transport: httpx.AsyncBaseTransport) -> None:
        self._settings = settings
        self._reader = _AsyncReader(_http.AsyncTransport(_open(settings), transport))

    def _with(self, settings: _http.Settings) -> AsyncAuth:
        other = object.__new__(AsyncAuth)
        other._settings, other._reader = settings, self._reader
        return other

    async def verify(self, token: str, *, audience: str | Collection[str]) -> User:
        """The async form of `Auth.verify`."""
        hidden = Hidden(token)
        del token
        check = _Check(hidden, audience, self._settings)
        return check.user(await self._reader.key(check))
