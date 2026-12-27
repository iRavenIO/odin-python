"""Sends spans, scores and files in a thread of its own, so that the program never waits for the network.

The program puts an item into a bounded queue and goes on. What does not fit, and what the server does not take
after its tries, is dropped and counted; nothing here raises into the program. The thread begins with the first
item and ends when nothing has waited for a while, so a client that is left leaves none behind.
"""

from __future__ import annotations

import asyncio
import atexit
import base64
import contextvars
import dataclasses
import hashlib
import json
import logging
import threading
import time
import weakref
from collections import Counter, deque
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, cast

import httpx

from .. import _http
from .._errors import OdinError
from .._fork import Known, dead, known, usable
from .._net import limited
from .._quiet import quiet
from .._secret import Hidden, bare
from ..raw import saga
from . import _record

EVERY = 2.0  # seconds
BATCH = 50  # spans, or scores; the server takes 100 and 50
MOST_WAITING = 2000
MOST_BYTES = 64 << 20  # of content and files that wait
MOST_BODY = 4_000_000  # bytes of one request; the server takes 4 MiB
MOST_FILES = 100  # in one request
WAITS = (0.5, 1.0)  # before the second and the third try
LONGEST_TRY = 10.0
LONGEST_UPLOAD = 60.0
LONGEST_REST = 60.0  # after failures, when the server names no time
LONGEST_WAIT = 3600.0  # of the thread at once; a longer time is waited for in parts
MOST_REFUSED = 5  # spans taken out of one batch, one by one
SCORE_LATER = 3.0  # a user's score counts only when its trace is stored, a second or two after the spans came
AT_EXIT = 5.0  # seconds for what waits, when the program or the client ends
TELL_AGAIN = 60.0

log = logging.getLogger("iraven_odin.trace")
_now = time.monotonic


@dataclass(frozen=True)
class Stats:
    """What became of the spans, scores and files of a client in this process.

    `accepted` means that the server took them, not that they are stored: it may still drop a user's span or score
    that belongs to the trace of somebody else.
    """

    spans_waiting: int = 0
    spans_accepted: int = 0
    spans_dropped: int = 0
    #: Spans that went without their input and output, because too much content waited.
    contents_dropped: int = 0
    files_dropped: int = 0
    #: Scores the server answered with 201: they are stored.
    scores_stored: int = 0
    #: Scores the server answered with 202: kept only on a stored trace of the same user.
    scores_accepted: int = 0
    scores_dropped: int = 0
    #: Why spans, scores and files were dropped: how many for each reason.
    reasons: Mapping[str, int] = field(default_factory=dict)


class Item:
    """A span or a score on its way. Its print shows nothing of it."""

    __slots__ = ("back", "body", "done", "due", "files", "kind", "seq", "settings", "since", "sides", "size")

    def __init__(self, kind: str, settings: _http.Settings, body: dict[str, Any], sides: dict[str, str] | None = None,
                 files: list[tuple[bytes, str]] | None = None) -> None:
        self.kind = kind  # "spans" or "scores", as the server names them
        self.settings = settings
        self.body = body
        self.sides = sides or {}
        self.files = files or []
        # A character is counted with the four bytes it has at most.
        self.size = sum(4 * len(text) if not text.isascii() else len(text) for text in self.sides.values())
        self.size += sum(len(data) for data, _ in self.files)
        self.seq = 0
        self.since = self.due = 0.0  # `due` is for a score that was held
        self.back = False  # it was in hand, and waits again
        self.done = False  # sent or lost, and counted


@dataclass
class Asked:
    """What came of a request with its tries."""

    answer: Any = field(default=None, repr=False)
    error: OdinError | None = None
    heard: _http.Heard = field(default_factory=_http.Heard)


_senders: weakref.WeakSet[Sender] = weakref.WeakSet()


class Sender(Known):
    """The queue of one client and of the clients made from it."""

    def __init__(self, connections: httpx.BaseTransport) -> None:
        self._connections = connections
        self._closed = False
        self.forked()
        known(self)
        _senders.add(self)

    def forked(self) -> None:
        """Begin with nothing: what waited in the parent is sent by the parent."""
        # Reentrant, because the collector may end a generator, and with it a block, while this thread holds it.
        self._lock = threading.RLock()
        self._changed = threading.Condition(self._lock)
        self._queue: deque[Item] = deque()
        self._hand: list[Item] = []  # being sent now
        self._held: list[Item] = []  # scores that wait for their trace to be stored
        self._bytes = 0
        self._seq = 0
        self._flush_to = 0
        self._waiters: list[tuple[int, Callable[[], object]]] = []
        self._thread: threading.Thread | None = None
        self._end: float | None = None  # when closing: the time after which nothing is sent
        self._until = 0.0  # nothing is sent before this, because the server said so
        self._rest = 0.0  # or because the last tries failed
        self._failures = 0
        self._hopeless = False  # when closing: a batch failed, so the rest is not tried
        self._count: Counter[str] = Counter()
        self._reasons: Counter[str] = Counter()
        self._untold: Counter[str] = Counter()
        self._told = float("-inf")

    # In the thread of the program

    def put(self, item: Item) -> None:
        if dead(self):
            return
        with self._lock:
            if self._closed:
                return self._lose([item], "closed")
            if self._waiting() >= MOST_WAITING:
                return self._lose([item], "queue_full")
            if item.size and self._bytes + item.size > MOST_BYTES:
                self._count["contents"] += bool(item.sides)
                self.lose_files(len(item.files), "queue_full")
                item.sides, item.files, item.size = {}, [], 0
            self._seq += 1
            item.seq, item.since = self._seq, _now()
            self._bytes += item.size
            self._queue.append(item)
            self._start()
            if len(self._queue) >= BATCH:
                self._changed.notify_all()

    def lose(self, kind: str, reason: str) -> None:
        """Counts one that could not even be written down."""
        if not dead(self):
            with self._lock:
                self._count[kind] += 1
                self._because(1, reason)

    def lose_files(self, number: int, reason: str) -> None:
        if number and not dead(self):
            with self._lock:
                self._count["files"] += number
                self._because(number, reason)

    def stats(self) -> Stats:
        usable(self)
        with self._lock:
            count = self._count
            waiting = sum(item.kind == "spans" for items in (self._queue, self._hand) for item in items)
            return Stats(waiting, count["spans accepted"], count["spans"], count["contents"], count["files"],
                         count["scores stored"], count["scores accepted"], count["scores"], dict(self._reasons))

    def flush(self, timeout: float | None) -> bool:
        done = threading.Event()
        return self._when_sent(done.set) or done.wait(timeout)

    async def flush_async(self, timeout: float | None) -> bool:
        loop = asyncio.get_running_loop()
        done: asyncio.Future[None] = loop.create_future()

        def finish() -> None:
            if not done.done():
                done.set_result(None)

        if self._when_sent(lambda: loop.call_soon_threadsafe(finish)):
            return True
        await asyncio.wait([done], timeout=timeout)
        return done.done()

    def ending(self, limit: float) -> None:
        """From here on nothing more is taken, and what waits has this long."""
        with self._lock:
            if not self._closed:
                self._closed, self._end = True, _now() + limit
                self._changed.notify_all()

    def ended(self) -> None:
        """Forget what was not sent in time."""
        with self._lock:
            self._lose_all("closed")
        self._tell_log(at_end=True)

    def close(self) -> None:
        if not dead(self):
            self.ending(AT_EXIT)
            self.flush(AT_EXIT)
            self.ended()

    async def aclose(self) -> None:
        if not dead(self):
            self.ending(AT_EXIT)
            await self.flush_async(AT_EXIT)
            self.ended()

    def _when_sent(self, tell: Callable[[], object]) -> bool:
        """Whether all that was put until now is done with. If not, `tell` is called when it is."""
        usable(self)
        with self._lock:
            if self._lowest() > self._seq:
                return True
            self._flush_to = self._seq
            self._waiters.append((self._seq, tell))
            self._start()
            self._changed.notify_all()
            return False

    # Under the lock

    def _start(self) -> None:
        if self._thread is None:
            # In an empty context: the thread is no part of the block that happened to be the first.
            thread = threading.Thread(target=contextvars.Context().run, args=(self._run,), name="odin-traces", daemon=True)
            self._thread = thread
            try:
                thread.start()
            except Exception:  # no more threads, or the interpreter ends; the next item tries again
                self._thread = None

    def _waiting(self) -> int:
        return len(self._queue) + len(self._hand) + len(self._held)

    def _lowest(self) -> int:
        """The number of the oldest item that is not done with, or one that no item has."""
        items = [*self._hand, *self._held, *([self._queue[0]] if self._queue else [])]
        return min((item.seq for item in items), default=self._seq + 1)

    def _because(self, number: int, reason: str) -> None:
        self._reasons[reason] += number
        self._untold[reason] += number

    def _lose(self, items: list[Item], reason: str) -> None:
        with self._lock:
            items = [item for item in items if not item.done]
            for item in items:
                item.done = True
                self._count[item.kind] += 1
                if item.files:
                    self.lose_files(len(item.files), reason)
            if items:
                self._because(len(items), reason)

    def _lose_all(self, reason: str) -> None:
        items = [*self._queue, *self._held]
        self._queue.clear()
        self._held.clear()
        self._bytes -= sum(item.size for item in items)
        self._lose(items, reason)

    def _wait(self, now: float) -> float | None:
        """The seconds until something is to be sent, or None when nothing waits."""
        times = [item.due for item in self._held]
        flushing = False
        if self._queue:
            first = self._queue[0]
            flushing = self._closed or first.seq <= self._flush_to
            times.append(now if flushing or len(self._queue) >= BATCH else first.since + EVERY)
        if not times:
            return None
        return max(0.0, min(times) - now, self._until - now, 0.0 if flushing else self._rest - now)

    # In the thread of the sender

    def _run(self) -> None:
        try:
            while self._take():
                try:
                    self._send(self._hand)
                except BaseException:  # nothing ends this thread but the end of its work
                    self._lose([item for item in self._hand if not item.back], "failed")
                self._tell_log()
                with self._lock:
                    self._bytes -= sum(item.size for item in self._hand if not item.back)
                    back = sorted((item for item in self._hand if item.back and not item.due), key=lambda item: item.seq)
                    self._queue.extendleft(reversed(back))
                    self._held += [item for item in self._hand if item.back and item.due]
                    self._hand = []
                    self._tell()
        except BaseException:
            pass  # a mistake in the lines above; what waits is not lost
        finally:
            with self._lock:
                if self._thread is threading.current_thread():
                    self._thread = None  # so that the next item begins another

    def _take(self) -> bool:
        """Waits for the next batch and takes it into `_hand`. False ends the thread."""
        with self._lock:
            idle: float | None = None
            while True:
                now = _now()
                wait = self._wait(now)
                if wait is not None and self._end is not None and now + wait > self._end:
                    self._lose_all("closed")  # its time comes after the end
                    self._tell()
                    wait = None
                if wait is None:
                    idle = now if idle is None else idle
                    if self._closed or now - idle >= EVERY:
                        self._thread = None
                        return False
                    wait = EVERY - (now - idle)
                elif wait <= 0:
                    self._hand = [item for item in self._held if item.due <= now]
                    self._held = [item for item in self._held if item.due > now]
                    while self._queue and len(self._hand) < BATCH:
                        self._hand.append(self._queue.popleft())
                    for item in self._hand:
                        item.back = False
                    return True
                else:
                    idle = None
                self._changed.wait(min(wait, LONGEST_WAIT))

    def _tell(self) -> None:
        lowest = self._lowest()
        done = [tell for number, tell in self._waiters if number < lowest]
        self._waiters = [one for one in self._waiters if one[0] >= lowest]
        for tell in done:
            try:
                tell()
            except Exception:  # its event loop has gone
                pass

    def _tell_log(self, at_end: bool = False) -> None:
        """Says in the log what was dropped, at most once a minute: numbers and reasons, nothing of a trace. What a
        handler of the program raises stays here."""
        with self._lock:
            if not self._untold or (not at_end and _now() - self._told < TELL_AGAIN):
                return
            reasons, self._untold, self._told = self._untold, Counter(), _now()
        words = ", ".join(f"{reason}: {number}" for reason, number in sorted(reasons.items()))
        more = ". The key or the user has no right to send traces (the scope saga.ingest)" if reasons["forbidden"] else ""
        try:
            log.warning("traces: spans, scores or files were dropped (%s)%s", words, more)
        except BaseException as error:
            if at_end and isinstance(error, KeyboardInterrupt):
                raise  # in the thread of the program: somebody pressed the keys

    def _send(self, items: list[Item]) -> None:
        groups: dict[tuple[str, str | None], deque[Item]] = {}
        # Spans first: a score is dropped when its trace is not known.
        for item in sorted(items, key=lambda item: item.kind != "spans"):
            groups.setdefault((item.kind, item.settings.user), deque()).append(item)
        for (kind, user), group in groups.items():
            if kind == "scores" and user is not None:
                self._hold([item for item in group if not item.due])
                group = deque(item for item in group if not item.back)
            while group:
                if self._pausing(group[0]):
                    self._put_back(group)
                    break
                batch = self._batch(group)
                if batch and self._pausing(batch[0]):  # a file was refused meanwhile
                    self._put_back([*batch, *group])
                    break
                if self._hopeless:
                    self._lose([*batch, *group], "closed")
                    break
                try:
                    self._deliver(kind, batch)
                except Exception:  # a mistake of this library costs these items and nothing else
                    self._lose(batch, "failed")

    def _pausing(self, item: Item) -> bool:
        """Whether nothing may be sent now. The time a server named holds for every request, also for a flush."""
        now = _now()
        flushing = self._closed or item.seq <= self._flush_to
        return now < self._until or (now < self._rest and not flushing)

    def _put_back(self, items: Iterable[Item]) -> None:
        for item in items:
            item.back = True

    def _hold(self, items: list[Item]) -> None:
        """A user's scores wait until their trace can be stored."""
        for item in items:
            item.due, item.back = _now() + SCORE_LATER, True

    def _batch(self, group: deque[Item]) -> list[Item]:
        """Takes as many items as one request may hold, and makes them ready."""
        batch: list[Item] = []
        size = files = 0
        while group and len(batch) < BATCH and _now() >= self._until:
            try:
                size += self._ready(group[0])
            except Exception:
                self._lose([group.popleft()], "failed")
                continue
            files += len(group[0].body.get("media", ()))
            if batch and (size > MOST_BODY or files > MOST_FILES):
                break
            batch.append(group.popleft())
        return batch

    def _ready(self, item: Item) -> int:
        """Uploads the files of a span and puts its content in place. Gives the size of its record."""
        references = [reference for data, kind in item.files if (reference := self._upload(item.settings, data, kind))]
        item.files = []
        if references:
            item.body["media"] = references
        key = item.settings.key
        most = _record.MOST_SIDE
        while True:
            sides = {side: _record.cut(text, most) for side, text in item.sides.items()}
            body = {**item.body, **sides}
            body = body if key is None else key.clean(body)
            length = len(json.dumps(body, ensure_ascii=False).encode()) + 2
            if length <= MOST_BODY:
                item.body, item.sides = body, {}
                return length
            most = most * 3 // 4  # many characters that JSON writes with six

    def _deliver(self, kind: str, items: list[Item]) -> None:
        call: Any = saga.createSpan if kind == "spans" else saga.createScore
        refused = 0
        while items:
            asked = self._ask(items[0].settings, LONGEST_TRY, lambda http: call(http, body={kind: [i.body for i in items]}))
            index = self._refused(asked, len(items))
            if index is not None and refused < MOST_REFUSED:
                refused += 1
                self._lose([items.pop(index)], "refused")
                if _now() < self._until:
                    return self._put_back(items)
                continue
            if asked.error is not None:
                self._lose(items, self._reason(asked))
                return self._back_off()
            for item in items:
                item.done = True
            self._good()
            if kind == "spans":
                answer = asked.answer.get("accepted") if isinstance(asked.answer, dict) else None
                taken = min(max(answer, 0), len(items)) if type(answer) is int else 0
                with self._lock:
                    self._count["spans accepted"] += taken
                    self._count["spans"] += len(items) - taken
                    if taken < len(items):
                        self._because(len(items) - taken, "refused")
            else:
                with self._lock:
                    self._count["scores stored" if asked.heard.status == 201 else "scores accepted"] += len(items)
            return

    def _refused(self, asked: Asked, number: int) -> int | None:
        """The place of the one item for which the server refused the whole batch."""
        if asked.error is None or asked.heard.status != 400:
            return None
        index = asked.error.details.get("index")
        return index if type(index) is int and 0 <= index < number else None

    def _transport(self, settings: _http.Settings, longest: float, heard: _http.Heard) -> _http.Transport:
        left = longest if self._end is None else max(0.001, min(longest, self._end - _now()))
        settings = dataclasses.replace(settings, timeout=left, again=0, heard=heard, max_answer_bytes=1 << 20)
        return _http.Transport(settings, self._connections)

    def _ask(self, settings: _http.Settings, longest: float, call: Callable[[_http.Transport], Any]) -> Asked:
        """A request with its tries. A `Retry-After` holds back all that follows, whatever the status it came with."""
        asked = self._tried(settings, longest, call)
        if asked.heard.retry_after is not None:
            with self._lock:
                self._until = _now() + asked.heard.retry_after
        return asked

    def _tried(self, settings: _http.Settings, longest: float, call: Callable[[_http.Transport], Any]) -> Asked:
        """One request with at most two more tries. To send a batch again is safe: the ids and the times are the
        same, so each span and each score is there once."""
        tried = 0
        while True:
            asked = Asked()
            if self._end is not None and _now() >= self._end:
                asked.error = OdinError("the client was closed")
                return asked
            try:
                asked.answer = call(self._transport(settings, longest, asked.heard))
                return asked
            except OdinError as error:
                asked.error = cast(OdinError, bare(error))
            except Exception:  # the client was closed, for example
                asked.error = OdinError("the request could not be made")
            wait = self._again(asked.heard, tried)
            if wait is None or not self._sleep(wait):
                return asked
            tried += 1

    def _again(self, heard: _http.Heard, tried: int) -> float | None:
        """The seconds before the next try, or None when there is none. The bounds are those of every call."""
        named = heard.retry_after
        if tried == len(WAITS) or (named is not None and named > _http.LONGEST_RETRY_AFTER):
            return None
        if heard.status == 429:
            return named
        if heard.status in (0, 502, 503, 504):
            return named if named is not None else WAITS[tried] * (1 + 0.25 * _http._random())
        return None

    def _sleep(self, seconds: float) -> bool:
        """Waits; False at once when the client is closing and has less time than that."""
        until = _now() + seconds
        with self._lock:
            while (left := until - _now()) > 0:
                if self._end is not None and until > self._end:
                    return False
                self._changed.wait(left)
        return True

    def _reason(self, asked: Asked) -> str:
        status = asked.heard.status
        if self._end is not None and _now() >= self._end:
            return "closed"
        return {0: "unreachable", 401: "forbidden", 403: "forbidden", 429: "rate_limited"}.get(
            status, "unavailable" if status >= 500 else "refused")

    def _good(self) -> None:
        with self._lock:
            self._failures, self._rest = 0, 0.0

    def _back_off(self) -> None:
        """After a failure the next batch waits, so that a full queue is not poured out against a server that says no."""
        with self._lock:
            self._failures = min(self._failures + 1, 30)
            self._rest = _now() + min(2.0 ** self._failures, LONGEST_REST)
            if self._end is not None:
                self._hopeless = True  # the program ends, and one more try would only hold it up
                self._lose_all("closed")

    # Files

    def _upload(self, settings: _http.Settings, data: bytes, kind: str) -> str | None:
        """Brings a file to the object store. Gives its reference, or None when it is not there."""
        if _now() < self._until:  # the server refused the file before this one and named a time
            self.lose_files(1, "rate_limited")
            return None
        sha = hashlib.sha256(data)
        reference = f"odin-media://{sha.hexdigest()}/{kind}"
        body = cast(saga.NewMedia, {"sha256": sha.hexdigest(), "type": kind, "bytes": len(data)})
        asked = self._ask(settings, LONGEST_TRY, lambda http: saga.media(http, body=body))
        if asked.error is not None:
            if asked.heard.status not in (400, 409, 413, 415):  # those say something of this file only
                self._back_off()
            self.lose_files(1, self._reason(asked))
            return None
        answer = asked.answer if isinstance(asked.answer, dict) else {}
        if answer.get("reference") == reference:
            if answer.get("upload", 0) is None:
                return reference  # the store has it already
            if _now() < self._until:  # a yes with a time: the store is not asked before it either
                self.lose_files(1, "rate_limited")
                return None
            checksum = base64.b64encode(sha.digest()).decode()
            request = self._signed(answer.get("upload"), settings, data, kind, checksum)
            if request is not None:
                asked = self._ask(settings, LONGEST_UPLOAD, lambda http: self._put(http, request))
                if asked.error is None:
                    return reference
        self.lose_files(1, self._reason(asked))
        return None

    def _signed(self, upload: Any, settings: _http.Settings, data: bytes, kind: str, checksum: str) -> Hidden | None:
        """The address and the headers of an upload, when they are what was asked for. The address is signed for
        exactly these headers and this size. Nothing of the client goes along, and no upload leaves TLS."""
        if not isinstance(upload, dict) or upload.get("method") != "PUT":
            return None
        address, headers = upload.get("url"), upload.get("headers")
        if headers != {"content-type": kind, "x-amz-checksum-sha256": checksum}:
            return None
        if not isinstance(address, str) or not _http.VISIBLE.fullmatch(address):
            return None
        try:
            url = httpx.URL(address)
        except (httpx.InvalidURL, ValueError):
            return None
        schemes = ("https",) if settings.base.startswith("https:") else ("http", "https")
        if url.scheme not in schemes or not url.host or url.userinfo:
            return None
        return Hidden((url, headers, data))

    def _put(self, http: _http.Transport, request: Hidden) -> None:
        end = _now() + (http._settings.timeout or LONGEST_UPLOAD)

        def left() -> float:
            return max(0.0, end - _now())

        heard, failure = http._settings.heard, ""
        assert heard is not None
        try:
            with quiet(), limited(left):
                url, headers, data = request.value
                sent = httpx.Request("PUT", url, headers=headers, content=data, extensions={"timeout": {
                    "connect": min(_http.LONGEST_CONNECT, left()), "read": left(), "write": left(), "pool": left()}})
                del url, headers, data
                answer = self._connections.handle_request(sent)
                try:
                    heard.status = answer.status_code
                    heard.retry_after = _http._asked_wait(answer.headers.get("retry-after"))
                    _http._drain(answer, 1 << 16)
                finally:
                    answer.close()
        except httpx.RequestError:
            failure = "the upload broke off"
        if failure or not 200 <= heard.status < 300:
            raise OdinError(failure or "the store refused the file", status=heard.status)


@atexit.register
def _at_exit() -> None:
    """Before the interpreter ends: all senders share one time limit. A process that is killed does not come here."""
    senders = [sender for sender in list(_senders) if not dead(sender)]
    end = time.monotonic() + AT_EXIT
    for sender in senders:
        sender.ending(AT_EXIT)
    for sender in senders:
        sender.flush(max(0.0, end - time.monotonic()))
        sender.ended()
