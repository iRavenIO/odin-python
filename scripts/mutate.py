"""Takes one check at a time out of src/iraven_odin and shows that a test fails without it.

It works on a copy in a temporary folder. A run that does not end in time is not a catch: it is named and counted by
itself, and the tests need a bound of their own there. It ends with 1 when the tests miss a change or hang.

With arguments it takes only some changes: those of a file (`_net.py`), or those whose names begin so (`"closed:"`). What
stands behind `--` goes to pytest: `python scripts/mutate.py "closed:" -- -k closed`.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
AUTH, NET, STREAM, FORK = (Path("src/iraven_odin") / name for name in ("auth.py", "_net.py", "_stream.py", "_fork.py"))
SEND, SPAN, RECORD, DECORATE = (Path("src/iraven_odin/trace") / name for name in ("_send.py", "_span.py", "_record.py", "_decorate.py"))
CONTEXT, HUGINN, CLIENT = (Path("src/iraven_odin") / name for name in ("_context.py", "huginn.py", "client.py"))
HTTP, LIST, SAGA, ADMIN = (Path("src/iraven_odin") / name for name in ("_http.py", "_list.py", "saga.py", "admin.py"))
WIRE, SECRET = (Path("src/iraven_odin") / name for name in ("_wire.py", "_secret.py"))
FILES, LOCAL, TABLE, COLLECTION, SPACE = (
    Path("src/iraven_odin/space") / name for name in ("_files.py", "_local.py", "_table.py", "_collection.py", "_space.py"))
TRACES = (SEND, SPAN, RECORD, DECORATE, CONTEXT, HUGINN, CLIENT)
DATA = (SAGA, ADMIN, SECRET, FILES, LOCAL, TABLE, COLLECTION, SPACE)
TESTS = ("tests/test_auth.py", "tests/test_fork.py")
TESTS_OF_DATA = ("tests/test_admin.py", "tests/test_space.py")
TYPED = "--deselect=tests/test_client.py::test_the_library_is_strictly_typed"  # the types take longer than all others
TESTS_OF_CALLS = (*TESTS_OF_DATA, "tests/test_client.py", "tests/test_connection.py", TYPED)
TESTS_OF_CONNECTIONS = ("tests/test_connection.py", "tests/test_early.py", "tests/test_fork.py", "tests/test_client.py", TYPED)
TESTS_OF_TRACES = ("tests/test_traced.py", "tests/test_capture.py", "tests/test_trace.py", "tests/test_huginn.py", "tests/test_fork.py")
LIMIT = 300  # seconds for one run; the tests take up to 60 on a busy machine

# What it takes out, the file, the text, and what stands there instead.
CHANGES = [
    ("the platform in the audience", AUTH, "PLATFORM not in aud or ", ""),
    ("the application in the audience", AUTH, " or applications.isdisjoint(aud)", ""),
    ("the issuer", AUTH, 'if claims.get("iss") != issuer:', "if False:"),
    ("the algorithm", AUTH, 'header.get("alg") != ALGORITHM or ', ""),
    ("a header that brings a key", AUTH, " or any(name in header for name in FOREIGN)", ""),
    ("the last second of the leeway", AUTH, "now >= exp + LEEWAY", "now > exp + LEEWAY"),
    ("not before", AUTH, " or nbf > now + LEEWAY", ""),
    ("issued in the future", AUTH, " or iat > now + LEEWAY", ""),
    ("the signature", AUTH, "key is not None and _signed(self.token, key)", "key is not None"),
    ("one way to write a token", AUTH, "if base64.urlsafe_b64encode(data).rstrip(b\"=\").decode() != text:", "if False:"),
    ("odin alone as the audience", AUTH, " or PLATFORM in names", ""),
    ("an empty audience", AUTH, ' or "" in names', ""),
    ("one reading for all", AUTH, "        if reading:\n            return True, None\n", ""),
    ("the minute for an unknown key id", AUTH, "now - self.asked < UNKNOWN_AGAIN", "False"),
    ("a set read for this very call", AUTH, "self.read >= began or ", ""),
    ("the pause after a failure", AUTH, " or now - self.failed < FAILED_AGAIN", ""),
    ("a failure during this very check", AUTH, "self.failed >= began or ", ""),
    ("the failure for an unknown key id", AUTH, "(known or failed)", "failed"),
    ("a set without a usable key", AUTH, "return keys or None", "return keys"),
    ("the limit of a reading", AUTH, "timeout=LONGEST_READING", "timeout=settings.timeout"),
    ("no credential for public keys", AUTH, "key=None, user=None, ", ""),
    ("attributes that cannot be changed", AUTH, "_Attributes(self.attributes))", "self.attributes)"),
    ("the token out of a traceback", AUTH, "        del token\n", ""),
    ("a fork: anything at all", FORK, "one.forked()", "pass"),
    ("a fork: off the old connections", FORK, "os.dup2(nothing, descriptor, inheritable=False)", "pass"),
    ("a fork: the new pool", NET, "            cut(stream.descriptor())\n        self._begin(self._streams.closed)\n",
     "            cut(stream.descriptor())\n"),
    ("a fork: a closed client stays closed", NET, "self._begin(self._streams.closed)", "self._begin()"),
    ("a fork: off a blocking connection", NET, "class AsyncStream(httpcore.AsyncNetworkStream, Part):",
     "Stream.descriptor = lambda self: -1  # type: ignore\n\n\nclass AsyncStream(httpcore.AsyncNetworkStream, Part):"),
    ("a fork: off an async connection", NET, "class AsyncBackend(httpcore.AsyncNetworkBackend):",
     "AsyncStream.descriptor = lambda self: -1  # type: ignore\n\n\nclass AsyncBackend(httpcore.AsyncNetworkBackend):"),
    ("a fork: an open answer is broken", STREAM, 'self._state, self._reason = "broken", "incomplete"\n        self._ready', "pass\n        self._ready"),
    ("a failed fork: the object is dead", FORK, "    _dead.append(one)\n", ""),
    ("a failed fork: its connections are cut", FORK, "parts.extend(one.parts())", "pass"),
    ("a failed fork: a connection without the null device", FORK, "os.close(part.descriptor())", "pass"),
    ("a failed fork: a call raises", NET, "        usable(self)\n        return ", "        return "),
    ("a failed fork: closing does nothing", NET, "        if not dead(self):\n            self._streams.closed = True\n            super().close()",
     "        self._streams.closed = True\n        super().close()"),
    ("a failed fork: a stream raises", STREAM, "        usable(self)\n", ""),
    ("a failed fork: the check of a token raises", AUTH, "        usable(self, self.http._transport)\n", ""),
    ("a fork: no thread that reads the keys", AUTH, "class _AsyncReader(Known):", "_Reader.forked = (lambda old: lambda self: None "
     "if hasattr(self, 'keys') else old(self))(_Reader.forked)  # type: ignore\n\n\nclass _AsyncReader(Known):"),
    ("a fork: no task that reads the keys", AUTH, "class Auth:", "_AsyncReader.forked = (lambda old: lambda self: None "
     "if hasattr(self, 'keys') else old(self))(_AsyncReader.forked)  # type: ignore\n\n\nclass Auth:"),
    ("traces: the bound of the queue", SEND, "if self._waiting() >= MOST_WAITING:", "if False:"),
    ("traces: the bound of waiting content", SEND, "if item.size and self._bytes + item.size > MOST_BYTES:", "if False:"),
    ("traces: content that was sent is not counted any more", SEND,
     "self._bytes -= sum(item.size for item in self._hand if not item.back)", "pass"),
    ("traces: the bound of one request", SEND, "size > MOST_BODY or ", ""),
    ("traces: the bound of files in one request", SEND, " or files > MOST_FILES", ""),
    ("traces: the time the server named", SEND, "return now < self._until or (", "return ("),
    ("traces: the time the server named, for the thread", SEND, "self._until - now, 0.0 if", "0.0 if"),
    ("traces: the time the server named, for a file", SEND, "if _now() < self._until:  #", "if False:  #"),
    ("traces: the time named with any status", SEND, "if asked.heard.retry_after is not None:",
     "if asked.heard.retry_after is not None and asked.heard.status in (429, 503):"),
    ("traces: the time named, for the rest of a batch", SEND,
     "                if _now() < self._until:\n                    return self._put_back(items)\n", ""),
    ("traces: the time named with a yes, for the store", SEND, "if _now() < self._until:  # a yes", "if False:  # a yes"),
    ("traces: at the end one failure is enough", SEND, "self._hopeless = True", "pass"),
    ("traces: a mistake in one batch", SEND, "except Exception:  # a mistake of this library costs these items",
     "except ZeroDivisionError:  # a mistake of this library costs these items"),
    ("traces: a mistake of the sender", SEND, "except BaseException:  # nothing ends", "except ZeroDivisionError:  # nothing ends"),
    ("traces: an item is counted once", SEND, "items = [item for item in items if not item.done]", "pass"),
    ("traces: another thread for one that ended", SEND, "self._thread = None  # so that", "pass  # so that"),
    ("traces: a log handler that raises", SEND, "        except BaseException as error:\n            if at_end",
     "        except ZeroDivisionError as error:\n            if at_end"),
    ("traces: a wait between two tries ends with the client", SEND, "if self._end is not None and until > self._end:", "if False:"),
    ("traces: a rest after a failure", SEND, "self._rest = _now() + min(2.0 ** self._failures, LONGEST_REST)", "pass"),
    ("traces: an end to the tries", SEND, "if tried == len(WAITS) or (", "if ("),
    ("traces: a wait that is too long for a try", SEND, "named is not None and named > _http.LONGEST_RETRY_AFTER", "False"),
    ("traces: one refused span is taken out", SEND, "if index is not None and refused < MOST_REFUSED:", "if False:"),
    ("traces: an end to taking out", SEND, " and refused < MOST_REFUSED", ""),
    ("traces: 202 is not stored", SEND, 'if asked.heard.status == 201 else "scores accepted"', 'if True else ""'),
    ("traces: a user's score waits", SEND, 'if kind == "scores" and user is not None:', "if False:"),
    ("traces: each user apart", SEND, "(item.kind, item.settings.user), deque()", "(item.kind, None), deque()"),
    ("traces: a daemon thread", SEND, ", daemon=True)", ", daemon=False)"),
    ("traces: what waits is sent at the end", SEND, "        sender.flush(max(0.0, end - time.monotonic()))\n", ""),
    ("traces: the upload is a PUT", SEND, 'or upload.get("method") != "PUT"', ""),
    ("traces: the signed headers", SEND, 'if headers != {"content-type": kind, "x-amz-checksum-sha256": checksum}:', "if False:"),
    ("traces: an upload stays in TLS", SEND, '("https",) if settings.base.startswith("https:") else ("http", "https")',
     '("http", "https")'),
    ("traces: no password in the address of an upload", SEND, " or url.userinfo:", ":"),
    ("traces: the key out of a record", SEND, "body = body if key is None else key.clean(body)", "pass"),
    ("traces: facts, the content", SPAN, "    def _keep(self, side: str, value: Any) -> None:\n        if self.facts:",
     "    def _keep(self, side: str, value: Any) -> None:\n        if False:"),
    ("traces: facts, the files", SPAN, "        if self.facts:\n            return\n        good", "        good"),
    ("traces: facts, the comment", SPAN, "None if self.facts or lowered() else hide(comment)", "hide(comment)"),
    ("traces: facts, the comment on a block around", SPAN, "if self.facts or lowered() else", "if self.facts else"),
    ("traces: facts, the comment by an id", CLIENT, "None if self._settings.facts or lowered() else comment",
     "None if self._settings.facts else comment"),
    ("traces: facts, the children by name", SPAN, " or (parent is not None and parent.facts)", ""),
    ("traces: facts, all that begins inside", SPAN, "settings.facts or lowered() or (", "settings.facts or ("),
    ("traces: facts, a block that was made before", SPAN, "if lowered():  #", "if False:  #"),
    ("traces: facts, a step of a generator", DECORATE, "if lowered():  # this step", "if False:  # this step"),
    ("traces: facts, what a generator holds open", DECORATE, "                block.lower()\n", ""),
    ("traces: facts, a comment that waits with the trace", SPAN, ' or score.body.get("span") == self.span_id', ""),
    ("traces: facts, the comment of another block", SPAN, 'if top is self or score.body.get("span") == self.span_id:', "if True:"),
    ("a client of facts: the blocks", SPAN, "settings.facts or lowered() or (", "lowered() or ("),
    ("a client of facts: the model calls", CONTEXT, "(settings.facts or lowered())", "lowered()"),
    ("a client of facts: the comment by an id", CLIENT, "None if self._settings.facts or lowered() else comment",
     "None if lowered() else comment"),
    ("a client of facts: a word that is neither", CLIENT, 'if capture not in ("content", "facts"):', "if False:"),
    ("traces: the message of a failure stays here", SPAN, "failure.__name__", "str(failure)"),
    ("traces: a steady clock", SPAN, "_tick = time.perf_counter", "_tick = time.time"),
    ("traces: the place of a block by the steady clock", SPAN, "if isinstance(outer, Span) and outer._at:", "if False:"),
    ("traces: a mistake at the end", SPAN, '        except Exception:\n            self._sender.lose("spans", "failed")',
     '        except ZeroDivisionError:\n            self._sender.lose("spans", "failed")'),
    ("traces: a block that a fork copied", SPAN, "if self.ended or self.process != os.getpid():", "if self.ended:"),
    ("traces: the names of secrets", RECORD, "    return secret(name) and not (", "    return False and not ("),
    ("traces: a count of tokens", RECORD, ' and not (name.lower().endswith("tokens") and issubclass(type(value), (int, float)))', ""),
    ("traces: a name that is too long to be read", RECORD, "    if len(name) > LONGEST_NAME:\n", "    if False:\n"),
    ("traces: the names of secrets in tags", RECORD, "HIDDEN if _hides(name, value) else text", "text"),
    ("traces: a secret as a pair", RECORD, "text.lower() in VALUES and (", "False and ("),
    ("traces: a pair in capital letters", RECORD, '(_name(name) or "").lower() in NAMES', '(_name(name) or "") in NAMES'),
    ("traces: a pair that is longer than what is read", RECORD, "(unread or any(", "(any("),
    ("traces: names as bytes", RECORD, "issubclass(kind, (bytes, bytearray))", "False"),
    ("traces: a name in a list with a colon", RECORD, r"{1,64}\s*[:=]?\s*", "{1,64}"),
    ("traces: a long name in a list", RECORD, "{1,64}", "{1,20}"),
    ("traces: a secret in a list of names and values", RECORD, "HIDDEN if named else self.of(item, depth + 1)", "self.of(item, depth + 1)"),
    ("traces: a sentence is no name", RECORD, " and IN_LIST.fullmatch(word) is not None", ""),
    ("the wait: a time that is too long to wait", HTTP, "        if named is not None and named > LONGEST_RETRY_AFTER:\n            return None\n", ""),
    ("the wait: the time that the server named after a 503", HTTP, "max(named or 0.0, ", "max(0.0, "),
    ("the wait: the caller learns of the time", HTTP, 'error.details["retry_after"] = named', "pass"),
    ("the wait: a strange time stays with the server", HTTP, 'error.details.pop("retry_after", None)', "pass"),
    ("the wait: the time in the answer", HTTP, "asked.append(_seconds(value))", "pass"),
    ("the wait: the longer of two", HTTP, "return max((one for", "return min((one for"),
    ("the wait: from 0 to a day", HTTP, " and 0 <= value <= MOST_RETRY_AFTER", ""),
    ("the wait: true is no number", HTTP, " and not isinstance(value, bool)", ""),
    ("the wait: a number with many zeros", HTTP, '"0*([0-9]{1,9})"', '"([0-9]{1,9})"'),
    ("early: the answer ends the sending", NET, "self._heads.answered or not data or ", "not data or "),
    ("early: an answer beside the last piece", NET, "self._heard() and not sending.done()", "self._heard()"),
    ("early: an answer between two pieces", NET, "if self._early.over or self._heard() or self._closed:", "if False:"),
    ("early: a head without an end", NET, " or len(self._kept) > MOST_EARLY", ""),
    ("early: what came is kept", NET, "        kept = bytes(self._kept)\n", '        kept = b""\n'),
    ("early: interim answers of one request", NET, "        if self.whole:\n            self._begun", "        if True:\n            self._begun"),
    ("early: what TLS still holds", WIRE, "(self._tls is not None and self._tls.left()) or ", ""),
    ("early: the blocking form listens", WIRE, "if any(map(heard, self._came())):", "if False:"),
    ("again: a part that is being sent, or failed", NET, "self._owed == 0 and not self._writing", "self._owed == 0"),
    ("again: the final chunk", NET, "elif data == FINAL:", "else:"),
    ("again: the length of a body", NET, "self._owed -= len(data)", "self._owed = 0"),
    ("again: the request, for a connection that is asked", NET, '(self.whole and self._part == "done" and not self._more)',
     '(self._part == "done" and not self._more)'),
    ("again: the answer, for a connection that is asked", NET, '(self.whole and self._part == "done" and not self._more)',
     "(self.whole and not self._more)"),
    ("again: what came after the answer", NET, ' and not self._more)', ")"),
    ("again: a bad connection refuses by itself", NET, "if self._writing or (self.whole and not self.clean):", "if False:"),
    ("again: after a request that was cut", NET, "if self._writing or (self.whole and not self.clean):", "if self.whole and not self.clean:"),
    ("again: after an answer with a rest", NET, "if self._writing or (self.whole and not self.clean):", "if self._writing:"),
    ("a yes before the whole request", NET, 'if self._status[:1] == b"2" and not self.whole:', "if False:"),
    ("a refusal before the whole request", NET, 'if self._status[:1] == b"2" and not self.whole:', "if self.answered and not self.whole:"),
    ("a yes before the whole request is not asked for again", HTTP, "        if known := why(error):\n            return Outcome(known)\n", ""),
    ("the status of an answer that did not end", HTTP, "if call.begun is not None and not call.begun.is_success:", "if False:"),
    ("closed: the calls that wait", NET, "            except (httpcore.NetworkError, httpcore.ProtocolError, httpcore.TimeoutException):\n"
     "                if not self.closed:\n                    raise\n",
     "            except (httpcore.NetworkError, httpcore.ProtocolError, httpcore.TimeoutException):\n                raise\n"),
    ("closed: a new call", NET, "        if not self.closed:\n            try:\n", "        if True:\n            try:\n"),
    ("closed: a connection that is being made", NET, "        for task in list(self._steps):\n            await _wire.end(task)\n", ""),
    ("closed: a connection that is there too late", NET, "                await task.result().aclose()\n", "                pass\n"),
    ("closed: no cancellation for a task that reads", NET,
     '                if reading.cancelled():\n                    raise httpcore.ReadError("the connection was closed")\n', ""),
    ("closed: no cancellation for a task that writes", NET, "if sending.cancelled() or sending.exception()", "if sending.exception()"),
    ("closed: what is being sent", NET, "for task in (self._sending, self._reading):", "for task in (self._reading,):"),
    ("closed: a stream says so", STREAM, "why(error) or (", "("),
    ("closed: a stream that another task closed", STREAM, '        if self._state == "closed":\n            return  # by another',
     "        if False:\n            return  # by another"),
    ("closed: a thread that waits closes the socket itself", WIRE, "            if not self._used:\n                self._socket.close()\n",
     "            self._socket.close()\n"),
    ("closed: a thread that waits is woken", WIRE, "                self._socket.shutdown(socket.SHUT_RDWR)\n", "                pass\n"),
    ("closed: the woken thread closes the socket", WIRE, "                if self._ended:\n                    self._socket.close()\n", ""),
    ("TLS: what it says while the line reads", WIRE, "                data = self._tls.read(max_bytes)\n                self._push()\n",
     "                data = self._tls.read(max_bytes)\n"),
    ("TLS: another handshake while the line sends", WIRE, "            return self.inside.write(data)\n        except ssl.SSLWantReadError:\n",
     "            return self.inside.write(data)\n        except ZeroDivisionError:\n"),
    ("TLS: what the socket did not take", WIRE, "        if self._unsent and not self._cut:\n", "        if False:\n"),
    ("TLS: why a server is not trusted", WIRE, "                self._socket.send(self._tls.out())\n", "                pass\n"),
    ("TLS: the rest of a record", WIRE, "self.inside.pending() or self._in.pending", "self._in.pending"),
    ("TLS: a record that was not opened", WIRE, "self.inside.pending() or self._in.pending", "self.inside.pending()"),
    ("a cut write, blocking", WIRE, "        self._cut = True  # until all of it is out\n", ""),
    ("a cut write, async", WIRE, "        except BaseException:\n            self._cut = True\n            raise\n        raise httpcore.WriteError",
     "        raise httpcore.WriteError"),
    ("a cut write, async: the next one", WIRE, "            if self._cut:\n                raise ConnectionResetError\n", ""),
    ("no socket stays: a failed handshake", WIRE, '        self._socket.close()\n        raise failure("no TLS', '        raise failure("no TLS'),
    ("no socket stays: a handshake that is cancelled", WIRE, "        except BaseException:\n            self._socket.close()\n            raise\n", ""),
    ("no socket stays: a refused address", WIRE, "                        return Line(connection)\n                    connection.close()\n",
     "                        return Line(connection)\n"),
    ("no socket stays: an address that did not answer", WIRE, "                key.fileobj.close()\n", "                pass\n"),
    ("no socket stays: an address that did not answer, async", WIRE, "    except BaseException:\n        connection.close()\n        raise\n    return connection\n",
     "    except ZeroDivisionError:\n        raise\n    return connection\n"),
    ("no socket stays: two addresses that answered", WIRE, "                one.result().close()", "                pass"),
    ("a name with several addresses", WIRE, "HEAD_START if left is None else min(left, HEAD_START)", "left"),
    ("no wait for small pieces", WIRE, "        connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)\n", ""),
    ("files: a part is not the whole", FILES, "    whole(heard.status)\n", ""),
    ("files: a read agrees with its checksum", FILES, "    _agree(found, hashlib.sha256(data.value).hexdigest())\n", ""),
    ("files: a download agrees with its checksum", FILES, "                _agree(found, target.checksum())\n", ""),
    ("export: a part is not the whole", SPACE, "    whole(heard.status)\n", ""),
    ("files: a pipe is not replaced", LOCAL, "        self._look()\n        self._checksum", "        self._checksum"),
    ("files: a pipe that came later", LOCAL, "                self._look()  # again: the transfer may have taken an hour\n", ""),
    ("files: behind a link", LOCAL, "os.path.realpath(folder)", "os.path.abspath(folder)"),
    ("collection: the id after a delete", COLLECTION, 'Gives the number of the commit."""\n        self._id = None\n', 'Gives the number of the commit."""\n'),
    ("collection: the id after a delete, async", COLLECTION, '`Collection.delete`."""\n        self._id = None\n', '`Collection.delete`."""\n'),
    ("a secret: a print", SECRET, 'return "[secret]"', "return self._text"),
    ("a secret: written down", SECRET, 'raise TypeError("a secret is not written down: take it with reveal()")', "return (Secret, (self._text,))"),
    ("space: a path is named as a path", FILES, '"path:" + checked(path)', "checked(path)"),
    ("space: what is no path", FILES, "    if isinstance(path, str) and path:\n", "    if isinstance(path, str):\n"),
    ("space: a path that cannot be sent", FILES, "            path.encode()\n", "            pass\n"),
    ("space: the version of a file that was read", FILES, '    if not re.fullmatch(r"[0-9]{1,18}", version):\n',
     '    version = version if version.isdigit() else "0"\n    if False:\n'),
    ("space: an error that holds the content", FILES,
     '            pass  # that error holds the content\n        raise ValueError("the file is not a text in UTF-8")',
     '            raise ValueError("the file is not a text in UTF-8")'),
    ("space: a print of a file", FILES, "data: bytes = field(repr=False)", "data: bytes"),
    ("space: content in a traceback", FILES, "        hidden = Hidden(content)\n        del content\n", "        hidden = Hidden(content)\n"),
    ("space: a conflict begins an update again", FILES, 'tried == AGAIN or (error.status, error.code) != (409, "version_conflict")', "True"),
    ("space: only a conflict does", FILES, ' or (error.status, error.code) != (409, "version_conflict")', ""),
    ("space: five times", FILES, "AGAIN = 5 ", "AGAIN = 6 "),
    ("space: the base of an update", FILES, "odin_base=old.version", "odin_base=1"),
    ("space: what an update writes is a text", FILES, "    if not isinstance(new.value, str):\n", "    if False:\n"),
    ("space: a file in the trash or gone for good", FILES, '"true" if purge else None', '"true"'),
    ("space: the rest of a list", LIST, 'or page.get("next_after") ', ""),
    ("files: only a regular file is sent", LOCAL, "        if not stat.S_ISREG(found.st_mode):", "        if False:"),
    ("files: a file that became shorter", LOCAL, "        if not piece:\n", "        if False:\n"),
    ("files: a file that grew", LOCAL, "file.read(min(left, PIECE))", "file.read(PIECE)"),
    ("files: piece by piece", LOCAL, "PIECE = 1 << 18", "PIECE = 1 << 30"),
    ("files: a place that is a folder", LOCAL, "        if os.path.isdir(path):\n", "        if False:\n"),
    ("files: a folder that is not there", LOCAL, '        if not os.path.isdir(folder or "."):\n', "        if False:\n"),
    ("files: what breaks replaces nothing", LOCAL, "            if self._whole:\n", "            if True:\n"),
    ("files: what breaks leaves nothing", LOCAL, "            if not self._whole:\n", "            if False:\n"),
    ("files: others cannot read a download", LOCAL, "            self._file.close()\n", "            self._file.close()\n            os.chmod(self._beside, 0o644)\n"),
    ("files: a link is replaced and not followed", LOCAL, "os.path.join(os.path.realpath(folder), name)", "os.path.realpath(path)"),
    ("files: the disk is read in another thread", LOCAL, "await asyncio.to_thread(self._read, file, left)", "self._read(file, left)"),
    ("files: the disk is written in another thread", FILES, "await asyncio.to_thread(target.write, piece)", "target.write(piece)"),
    ("files: the length of a body", HTTP, '"content-length": str(self.body.size)', '"transfer-encoding": "chunked"'),
    ("files: the host of a request with a file", HTTP, '"host": httpx.URL(self.url).netloc.decode("ascii"), ', ""),
    ("tables: bytes on the way", TABLE, "        if isinstance(value, bytes):\n", "        if False:\n"),
    ("tables: bytes in an answer", TABLE, "if isinstance(value, dict) else value", "if False else value"),
    ("tables: a value that is not a number", TABLE, " and not math.isfinite(value)", " and False"),
    ("tables: true and false", TABLE, "int(value) if isinstance(value, bool) else value", "value"),
    ("tables: SQL in a traceback", TABLE, "        del sql, params\n", ""),
    ("tables: statements in a traceback", TABLE, "        del statements\n", ""),
    ("collections: an id that is gone", COLLECTION, '        if error.code == "file_not_found":\n', "        if False:\n"),
    ("collections: a damaged one has no id", COLLECTION, ' and "id" in one:', ":"),
    ("collections: the path is the whole path", COLLECTION, 'one["path"] == path', 'one["path"].startswith(path)'),
    ("collections: which items are deleted", COLLECTION, "    if (ids.value is None) == (filter.value is None):\n", "    if False:\n"),
    ("collections: a text for a list of ids", COLLECTION, "    if isinstance(ids.value, str):\n", "    if False:\n"),
    ("collections: content in a traceback", COLLECTION, "        del items\n", ""),
    ("collections: a query in a traceback", COLLECTION, "        del vector, filter\n", ""),
    ("changes: the waits grow", SPACE, "min(self.pause * 2, LONGEST_PAUSE)", "1.0"),
    ("changes: the longest wait", SPACE, "min(self.pause * 2, LONGEST_PAUSE)", "self.pause * 2"),
    ("changes: the wait begins anew", SPACE, "self.answered, self.pause = True, 1.0", "self.answered = True"),
    ("changes: the time that the server named", SPACE, 'max(wait, error.details.get("retry_after", 0))', "wait"),
    ("changes: an error before the first answer", SPACE, "if not self.answered or not passing:", "if not passing:"),
    ("changes: a refusal ends them", SPACE, "if not self.answered or not passing:", "if not self.answered:"),
    ("changes: the ordinary tries at the beginning alone", SPACE, '{"again": 0} if self.answered else {}', "{}"),
    ("changes: they go forward", SPACE, 'if commit["number"] <= self.after:', "if False:"),
    ("changes: an empty answer at once", SPACE, "_http._now() - self.asked >= 1 else 1.0", "True else 1.0"),
    ("changes: the time of a question", SPACE, '{"timeout": LIMIT, **', "{**"),
    ("export: the number of its commit", SPACE, '    if not re.fullmatch(r"[0-9]{1,18}", head):\n', "    if head and False:\n"),
    ("space: what is no id", SPACE, ' or id in (".", "..")', ""),
    ("otlp: a client of facts", SAGA, "settings.facts or lowered()", "lowered()"),
    ("otlp: a block of facts", SAGA, "settings.facts or lowered()", "settings.facts"),
    ("otlp: a client without a key", SAGA, "        _key(self._settings)\n", ""),
    ("otlp: the headers inside a block of facts", SAGA, "{_key(self._settings)._value}", "{self._settings.key._value}"),
    ("otlp: a print of the headers", SAGA, "headers=[hidden])", "headers={self.headers()})"),
    ("otlp: the user", SAGA, "        if self._settings.user is not None:\n", "        if False:\n"),
    ("management: a password in a traceback", ADMIN, "        del user\n", ""),
    ("traces: a field the program does not print", RECORD, "hidden = shy or ", "hidden = "),
    ("traces: a field that the program masks", RECORD, '"repr", True) is not True', '"repr", True) is False'),
    ("traces: the names of a namedtuple", RECORD, "    if issubclass(kind, tuple):\n", "    if False:\n"),
    ("traces: a namedtuple without its names", RECORD, ' and _of_class(kind, "_fields") is None', ""),
    ("traces: objects show their type alone", RECORD, 'return f"[{kind.__name__}]"', "return str(value)"),
    ("traces: the bound of a value", RECORD, "_word(value, LONGEST_VALUE)", "_word(value, 10 ** 9)"),
    ("traces: the work on a large value", RECORD, "return self.left <= 0 or self.room <= 0", "return self.left <= 0"),
    ("traces: the work on many values", RECORD, "return self.left <= 0 or self.room <= 0", "return self.room <= 0"),
    ("traces: the work on tags", RECORD, "            if len(found) == MOST_PAIRS:\n                break\n", ""),
    ("traces: the work on a long number", RECORD, 'return value if value.bit_length() <= MOST_BITS else "[int]"', "return value"),
    ("traces: the depth of a value", RECORD, " or depth > DEEPEST", ""),
    ("traces: the bound of what a generator gives", DECORATE, " and self.size < _record.MOST_SIDE:", ":"),
    ("traces: the arguments out of a traceback", DECORATE, "            del args, kwargs\n            span.__exit__",
     "            span.__exit__"),
    ("traces: the arguments out of a traceback, for a generator", DECORATE, "        del args, kwargs\n        while", "        while"),
    ("traces: the arguments out of a traceback, for a wrong call of a generator", DECORATE,
     "            del args, kwargs\n            steps.end", "            steps.end"),
    ("traces: a wrong call of a generator", DECORATE, "            steps.end(type(error))\n            raise\n", "            raise\n"),
    ("traces: no code from text", DECORATE, "        span = self.open(self.name)\n", "        exec('span = self.open(self.name)')\n"
     "        span = self.open(self.name)\n"),
    ("traces: annotations that cannot be read yet", DECORATE, ", annotation_format=annotationlib.Format.STRING", ""),
    ("traces: a coroutine made from a generator", DECORATE, "types.coroutine(wrapped) if recorder.awaited else wrapped", "wrapped"),
    ("traces: what an awaited generator waits for", DECORATE, "and not self.awaited ", ""),
    ("traces: arguments only when asked for", DECORATE, "if self.input and not span.facts:", "if not span.facts:"),
    ("traces: the caller's place between two steps", DECORATE, "        running.set(self.outside)\n", ""),
    ("traces: a block that ended has no children", CONTEXT, "(block.ended or block.process != process)", "(block.process != process)"),
    ("traces: a block of the parent process has no children", CONTEXT, "(block.ended or block.process != process)", "block.ended"),
    ("traces: the same user", CONTEXT, " and settings.user in (None, theirs.user)", ""),
    ("traces: the same installation", CONTEXT, " and settings.base == theirs.base", ""),
    ("traces: the same key", CONTEXT, "return same and ", "return "),
    ("traces: headers to a model call alone", CONTEXT, "    if not MODEL_CALL.fullmatch(path):\n        return {}\n", ""),
    ("traces: facts for the model calls", CONTEXT, 'if (settings.facts or lowered()) and given.get("odin-trace") != "off":', "if False:"),
    ("traces: facts for the model calls that are not joined", CONTEXT, "        return headers\n", "        return {}\n"),
    ("models: nothing from the environment", HUGINN, "trust_env=False", "trust_env=True"),
    ("models: the key to the installation alone", HUGINN, 'if not address.startswith(settings.base + "/huginn/"):', "if False:"),
    ("models: the errors without the request", HUGINN, "            raise bare(error)\n        answer.stream",
     "            raise\n        answer.stream"),
    ("traces: closing sends what waits", CLIENT, "self._traces.close()", "pass"),
    ("scores: 202 is not stored", CLIENT, "heard.status == 201", "True"),
]


def chosen(words: list[str]) -> list[tuple[str, Path, str, str]]:
    """The changes of these files, or with such names; without a word all of them. A word that finds none is a mistake."""
    for word in words:
        if not any(file.name == word or name.startswith(word) for name, file, _, _ in CHANGES):
            raise SystemExit(f"no change is in such a file or has such a name: {word}")
    return [change for change in CHANGES if not words or change[1].name in words or change[0].startswith(tuple(words))]


def tests_of(file: Path) -> tuple[str, ...]:
    return (TESTS_OF_TRACES if file in TRACES else TESTS_OF_DATA if file in DATA else TESTS_OF_CALLS if file in (HTTP, LIST)
            else TESTS_OF_CONNECTIONS if file in (NET, WIRE, STREAM) else TESTS)


def run(folder: Path, files: tuple[str, ...]) -> str:
    """"passed", "failed" or "hung"."""
    command = [sys.executable, "-m", "pytest", "-q", "-x", "--tb=no", "-p", "no:cacheprovider", *files]
    environment = {**os.environ, "PYTHONPATH": str(folder / "src"), "PYTHONDONTWRITEBYTECODE": "1"}
    tests = subprocess.Popen(command, cwd=folder, env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             start_new_session=True)
    try:
        code = tests.wait(LIMIT)
    except subprocess.TimeoutExpired:
        os.killpg(tests.pid, signal.SIGKILL)  # with the processes that the tests forked
        tests.wait()
        return "hung"
    if code not in (0, 1):
        raise SystemExit(f"pytest itself failed with {code}")
    return "failed" if code else "passed"


def main() -> int:
    for name, file, old, _ in CHANGES:
        if old not in (ROOT / file).read_text(encoding="utf-8"):
            raise SystemExit(f"not in {file} any more: {name}")
    given = sys.argv[1:]
    cut = given.index("--") if "--" in given else len(given)
    changes, filters = chosen(given[:cut]), given[cut + 1:]
    missed = hung = 0
    with tempfile.TemporaryDirectory() as temporary:
        folder = Path(temporary) / "copy"
        shutil.copytree(ROOT, folder, ignore=shutil.ignore_patterns(".*", "__pycache__", "dist"))
        # A mistake that nothing can pass shows that the tests run the copy, and not the installed library.
        source = (folder / AUTH).read_text(encoding="utf-8")
        (folder / AUTH).write_text("raise SystemError\n", encoding="utf-8")
        environment = {**os.environ, "PYTHONPATH": str(folder / "src")}
        if subprocess.run([sys.executable, "-c", "import iraven_odin"], cwd=folder, env=environment, capture_output=True).returncode == 0:
            raise SystemExit("the tests would not run the copy")
        (folder / AUTH).write_text(source, encoding="utf-8")
        if any(run(folder, (*tests, *filters)) != "passed" for tests in {tests_of(file) for _, file, _, _ in changes}):
            raise SystemExit("the tests must pass before anything is taken out")
        for name, file, old, new in changes:
            source = (folder / file).read_text(encoding="utf-8")
            (folder / file).write_text(source.replace(old, new), encoding="utf-8")
            result = run(folder, (*tests_of(file), *filters))
            (folder / file).write_text(source, encoding="utf-8")
            missed += result == "passed"
            hung += result == "hung"
            word = {"failed": "caught", "hung": f"HUNG for {LIMIT} seconds", "passed": "MISSED"}[result]
            print(f"{name}: {word}", flush=True)
    print(f"{len(changes)} changes, {missed} missed, {hung} hung")
    return 1 if missed or hung else 0


if __name__ == "__main__":
    sys.exit(main())
