# odin-python

The Python library for [Odin](https://odin.iraven.io), the back end for AI agents: model calls, traces, prompts and each user's own data. For code that runs on a server.

- **Model calls** through Odin's gateway, also with the libraries of OpenAI and Anthropic.
- **Traces** of your code, joined to the model calls it makes.
- **Prompts** with versions, kept for a minute and named on the calls that use them.
- **Data**: files with versions, SQL tables, vector collections and memory in each user's own space.
- **The check** of a signed-in user's token.
- **Every route** of Odin as a typed function, under `odin.raw`.

Each client has two forms: `Odin`, and `AsyncOdin` for `asyncio`.

## Install

You need Python 3.10 or later and the address of an Odin installation, version 0.6.1 or later for all that is here. The code of Odin itself is in [iRavenIO/odin](https://github.com/iRavenIO/odin) and the repositories beside it. [Install](https://odin.iraven.io/docs/install/) says how to install it. [odin.iraven.io](https://odin.iraven.io) says what works. The package is not on PyPI yet, so take it from the release:

```sh
pip install https://github.com/iRavenIO/odin-python/releases/download/0.6.1/iraven_odin-0.6.1-py3-none-any.whl
```

A version of the library has the number of the Odin release whose routes it knows. Below 1.0 a new version may change names, so pin an exact one.

## State

| Part | State |
|---|---|
| Model calls, traces, prompts, files, tables, collections, memory, management, the check of a token | Works; the tests run against servers on the same machine |
| The options for the libraries of OpenAI and Anthropic | Tried once by hand; the tests use stand-ins |
| The options for OpenTelemetry | Not tried with the real exporter |

## Use

The address and the key come from `ODIN_BASE_URL` and `ODIN_KEY`, or from the options `base_url` and `key`.

```python
from iraven_odin import Odin, OdinError, paginate
from iraven_odin.raw import huginn, saga

with Odin() as odin:
    for trace in paginate(lambda c: saga.listTraces(odin.http, cursor=c), lambda page: page["traces"]):
        print(trace["id"])

    user = odin.for_user("usr_...")  # the key needs act_for_user
    with huginn.createChatCompletion_stream(
        user.http,
        body={"model": "chat", "stream": True, "messages": [{"role": "user", "content": "Hello"}]},
    ) as events:
        for event in events:
            print(event.data)
```

`AsyncOdin` is the same for `asyncio`: `async with`, `await`, `paginate_async`, and the functions that end in `_async`.

- **Errors.** Every failure of a call is an `OdinError` with `code`, `status`, `message`, `request_id` and `details`. A status of 0 means that no whole answer came; `details["reason"]` is then `not_connected` (nothing was sent), `timeout`, `incomplete` (the server may have done the work; also when it said yes before it had the whole request), `closed` (the client was closed, also while the call waited), `answer_too_large` or `event_too_large`.
- **Tries.** A call is sent again only when that is safe. A model call whose answer was lost is not. Nothing is sent before the time in a `Retry-After` ends; when that is more than 10 seconds away, you get the error at once, with the seconds in `details["retry_after"]`. The time may stand in the header or in the answer; the longer one counts, and anything but a number from 0 to a day counts as none.
- **Time.** A call has 60 seconds with all its tries: `Odin(timeout=...)`, or `odin.with_timeout(300)` for a slow one. **A stream has no limit in total**: the time holds until it begins, and then for each silence. End a stream yourself when it has lasted long enough.
- **Size.** An answer has at most 100 MB and one event of a stream 10 MB: `Odin(max_answer_bytes=..., max_event_bytes=...)`. Larger files come through the functions that end in `_stream`.
- **Streams.** Use them in a `with` block, or close them: that gives the connection back. A broken stream raises; it never looks like an end.
- **Processes.** A client may be made before a fork, as a server with worker processes does. The child uses no connection of its parent: it opens its own, and reads the published keys again. A stream that was open belongs to the parent; in the child it raises. Should a client not be made ready for the child, every use of it there raises a `RuntimeError`: make a new one. An event loop does not cross a fork: use an `AsyncOdin` in the child from a new loop, such as that of `asyncio.run`, and not from the loop that ran in the parent.
- **The environment.** Only `ODIN_BASE_URL` and `ODIN_KEY` are read. `HTTPS_PROXY`, `NO_PROXY` and `SSL_CERT_FILE` are not: the library connects straight to the installation.
- **Certificates.** The library trusts the authorities of the package `certifi`, not those of the system's store. For an installation with its own authority, give that one:

```py
import ssl

from iraven_odin import Odin

odin = Odin(verify=ssl.create_default_context(cafile="/etc/odin/ca.pem"))
```

### Check a user's token

For a server that receives the access token of a user who signed in to your application. It needs the package `cryptography`: `pip install cryptography`. It needs no key.

```python
from iraven_odin import Odin, OdinError

odin = Odin()


def user_id(token: str) -> str | None:
    try:
        return odin.auth.verify(token, audience="cli_...").id  # the client id of your application
    except OdinError as error:
        if error.code == "invalid_token":
            return None  # answer 401
        raise  # store_unavailable: the token could not be checked; answer 503
```

- **`audience` must be given**: one client id or several. A token of another application is refused.
- **The result** is a `User` with `id`, `client`, `session`, `scopes`, `groups`, `attributes` and `expires_at`. Look at `scopes` before you act for the user. It cannot be changed and can be a key of a `dict`; `dict(user.attributes)` gives a copy to change.
- **`base_url` must be the public address of the installation**: the issuer in a token is compared with it.
- **The end of a session is not seen.** A token that was revoked passes until it expires, 10 minutes after its issue unless the installation says otherwise, and 60 seconds for clocks that differ.
- **The published keys** are kept for 5 minutes. They are read again for an unknown key id at most once a minute, and after a failure not before 5 seconds.

`AsyncOdin` has the same with `await`. Both forms stand in [examples/verify.py](examples/verify.py).

### Trace what your program does

```python
from iraven_odin import Odin

odin = Odin()


@odin.traced(kind="tool", input=True, output=True)
def weather(city: str) -> str:
    return f"It rains in {city}."


with odin.trace("answer", session="conversation-1", tags={"feature": "chat"}) as t:
    with odin.span("search", kind="retrieval", input="Bergen") as search:
        search.output = weather("Bergen")
    t.score("helpful", 1)
```

With `AsyncOdin` it is `async with odin.trace(...)`, and `traced` takes functions, coroutines, generators and async generators. A traced generator or coroutine that is called with wrong arguments says so when it runs, not at the call. The traced function keeps its kind, type hints and `inspect.signature`; the older `inspect.getfullargspec` shows `*args, **kwargs`. A longer example, with a model call, is in [examples/trace.py](examples/trace.py).

The key needs the scope `saga.ingest`. Without it the spans get a 403, are dropped, and are counted in `odin.stats().reasons["forbidden"]`. The log says so once a minute.

**What is recorded**

- The name, kind, time, place, tags and meta of a block, and whether it failed. Of a failure only the type of the exception is recorded, never its message.
- **Content only if you give it**: `input`, `output`, `attach(...)`, or `traced(input=True, output=True)`.
- **To send no content at all, make the client with `Odin(capture="facts")`** or `AsyncOdin(capture="facts")`. Its traces and scores hold no content, and every model call of it asks the gateway to keep none, in any thread, task, coroutine or generator. The clients made from it (`for_user`, `with_timeout`) do the same, and nothing takes it back. Only the functions of `odin.raw.saga` still send what you give them.
- **`trace(..., capture="facts")` does this for one block, with a limit.** It holds for what runs inside the block: a trace of its own, another user's client, a task that is begun there and goes on after the block, `asyncio.to_thread`, a forked child. Nothing inside can take it back. A block around it keeps what you give to that block. It does **not** hold for these, and Python gives a library no way to mend that; use the client above:
  - a generator or coroutine that is only made inside, and is read or awaited after the block, traced or not. An answer that streams to a browser is the common case;
  - a new thread: `threading.Thread`, `ThreadPoolExecutor` and `loop.run_in_executor`;
  - a process that is started and not forked.
- A traced generator that takes one step inside such a block sends no content at all, wherever it began.
- **Secrets by their names.** In recorded arguments, in tags and meta, in every `dict`, in a pair such as `{"name": "authorization", "value": "..."}` or `("authorization", "...")`, and in a list where names and values take turns, also with names in capital letters, as bytes or with a colon behind them, a value shows as `[hidden]` when its name has one of the words key, token, pass, pwd, auth, authorization, cookie, bearer, jwt, pin, otp or signature, or contains passw, secret or credential. A secret under another name, or inside a text, is **not** found. The client's own key is always taken out.
- A namedtuple, a dataclass, and an object of attrs or pydantic 2 is recorded by its stored fields, with the same rule for their names. A field with `repr=False`, or in attrs with a `repr` function of its own, is hidden. Any other object, one of pydantic 1 too, shows as `[ItsType]`.
- At most about 1 MB of one input or output is read, 20,000 values and 50 levels. The rest is left out.

**Who belongs to which trace**

- The present block follows `await` and new tasks. It does not follow into a new thread: use `t.span(...)` there.
- The user of a trace is that of the client: `odin.for_user(id).trace(...)`. A client of another user begins a trace of its own, and a client without a user joins the one that is open.
- Work that goes on after its block has ended begins a new trace. `t.span(...)` still joins it to the old one.

**How it is sent**

- In the background, every 2 seconds or 50 spans. Tracing raises nothing into your program and does not make it wait for the network.
- At most 2,000 items and 64 MiB of content wait. What does not fit is dropped and counted: see `odin.stats()`, and the log `iraven_odin.trace`, which has numbers and reasons only.
- A batch gets two more tries, and is then dropped. Nothing is sent before the time in a `Retry-After`, not even by a flush.
- `odin.flush(timeout=10)` waits, and gives `False` when the time was too short. `close()` and the normal end of a program send what waits, for at most 5 seconds. A process that is killed sends nothing, and neither does one that ends with `os._exit`, as the workers of `multiprocessing` do: call `flush()` there.
- After a fork the child sends its own blocks only.

**Taken is not stored.** Saga answers spans with 202: it took them, and may still drop those of a user that name the trace of somebody else. `spans_accepted` counts them. For scores, `odin.score(trace_id, "helpful", 1)` gives an answer whose `stored` is true for a 201 only. The score of a user gets a 202, and is kept only when the trace is already stored, so `t.score(...)` is sent 3 seconds after its trace.

### Use the libraries of OpenAI and Anthropic

```py
from anthropic import Anthropic
from openai import OpenAI

openai = OpenAI(**odin.huginn.openai())
anthropic = Anthropic(**odin.huginn.anthropic())

with odin.trace("answer"):
    stream = openai.chat.completions.create(model="chat", messages=messages, stream=True)
    for chunk in stream:
        ...
```

Install these libraries yourself. A call inside a block is joined to its trace, at the time of each request, so make one client and keep it. Read a stream inside the block, or the block ends before the answer does. From an `AsyncOdin`, use `AsyncOpenAI` and `AsyncAnthropic`. `odin.huginn.headers(tags=..., no_cache=True)` gives headers for the `extra_headers` of one call.

**The versions.** The options were written from the source of openai 3.75.0 and anthropic 2.25.0, and were tried once by hand with both against a fake installation. The tests use stand-ins. The openai library declares its option `http_client` with the type of `httpx2`, and takes the `httpx` client given here at run time, so a type checker may complain. The anthropic library makes its own connections and holds the key.

### Send the spans of OpenTelemetry

```py
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

options = odin.saga.otlp()
exporter = OTLPSpanExporter(endpoint=options.endpoint, headers=options.headers())
```

`headers()` gives plain texts with your key in them, because an exporter needs them so. Only this and `odin.huginn.anthropic()` hand the key out of the library: give the result to the exporter, and do not print or keep it. A print of `options` does not show the key. The exporter belongs to your program, and this library does not see what it sends:

- **Saga keeps** the names, times, models and tokens of the spans it knows. Of the content it keeps messages, the arguments and results of tools, the questions and results of a search or a memory, the text of a database query, and the message and stack trace of an exception. The installation's level for content holds for all of it.
- **A client with `capture="facts"` gives no options**, and neither does any client inside a block of facts: that is a `ValueError`. The library could not hold the promise there. Record with `odin.trace`, or use a client without `capture="facts"` for the exporter.

These options were not tried with the real exporter.

### The data of a user

Each user has a space with files, tables and collections of vectors. `odin.space()` is the one of the key's user; with a key of the installation it is `odin.for_user("usr_...").space()`. `odin.space("spc_...")` is a shared one.

```python
from iraven_odin import Odin

odin = Odin()
space = odin.space()

# Files
space.files.update("notes/today.md", lambda text: text + "one more line\n")
for file in space.files.list(prefix="notes/"):
    print(file["path"], file["version"])

# A table
table = space.table("health/readings.db")
rows = table.query("select name from readings where value > ?", [5])
table.exec(rows["version"], [{"sql": "delete from readings where name = ?", "params": ["x"]}])

# A collection of vectors
docs = space.collection("docs")
docs.upsert([{"id": "a", "vector": [0.1, 0.2], "text": "the text", "tags": {"year": 2026}}])
nearest = docs.query([0.1, 0.2], k=5, filter={"year": 2026})
```

- **A write names the version it builds on**: `files.write(path, content, base=file.version)`, and `base=0` for a new file. When somebody else was faster, the error is a 409 with the code `version_conflict`, and nothing is written. `files.update` then reads again and runs your function again, up to five times. So the function must do nothing but give the new text.
- **Large files.** `files.upload(path, local, base=...)` and `files.download(path, local)` move a file of any size piece by piece. Give them time: `odin.with_timeout(600)`. `files.read` holds the whole file, up to `max_answer_bytes`.
- **A download goes only to the file you name.** A path from the server never chooses a place on your disk; do not build `local` from one yourself without a check. The new file takes its place when it is whole and agrees with its checksum, a link there is replaced and not followed, a device or a pipe is refused, and only the user of your program can read it.
- **Paths** are texts such as `notes/today.md`. The library sends each as one part of the address, whatever is in it. The server refuses `..` and the like.
- **Values in SQL** go into `params`, never into the text. Bytes are bytes in both directions. A question that got no answer is not sent again by itself; a change is, because it has an idempotency key.
- **Changes.** `for commit in space.changes(after=number):` gives the commits after that number and then waits for new ones. It asks again by itself after a break, and does not end: leave the loop. Keep the `number` of the last commit you dealt with. The error `changes_gone` (410) says that the server no longer has them: read the files anew.
- **Export.** `space.export("all.tar.gz")` writes the whole space into one archive. Unpack it with care, as any archive: the names in it come from the user.

An example in both forms is [examples/space.py](examples/space.py).

### Prompts and memory

```python
from iraven_odin import Odin

odin = Odin()

with odin.trace("answer"):
    prompt = odin.prompts.get("support-answer")  # or label="next", or version=3
    messages = prompt.render({"customer_name": "Ada", "question": "Where is my order?"})

memory = odin.space().memory
item = memory.remember("Prefers short answers", kind="preference")
print(memory.recall("how should I answer?", k=5))
memory.forget(item["id"])
```

- A prompt is kept for 60 seconds. When Saga is away the last version stands in, and `stale` says so.
- A variable without a value is a `ValueError` before a model call is paid for.
- Inside a traced block a model call that holds what `render` gave is named with that version. Where it cannot be known which version a call used, none is named; send `prompt.headers` yourself then.

### Usage and management

```python
from iraven_odin import Odin

odin = Odin()

for user in odin.admin.users.list(status="active"):
    print(user["id"])
print(odin.admin.usage.get(group_by="model")["totals"])

print(odin.huginn.usage.me()["today"]["credits"])  # of the caller, or of the user of odin.for_user(...)
```

`odin.admin` has `users`, `groups` and `usage`. The key needs the permission for each. Keys, ceilings and settings are not here: a key makes no key and changes no setting, so a person does that in the console. Making a user is never sent twice: after an error without an answer, look whether it is there.

## Development

`httpx` and `httpcore` are bound to the versions the tests ran against. `src/iraven_odin/_net.py` builds on the inside of both for the time limit of a call and for the rule when a connection is used again, and another version could take that away. To raise a bound, change it in `pyproject.toml` and in `_net.py`, then run all tests, the ones of the limit and of the connections above all (`uv run pytest tests/test_connection.py tests/test_early.py`, `uv run pytest -k "limit or interim or second_answer or httpx"`).

The tests make certificates with the program `openssl`, and use its server for a second handshake in TLS 1.2.

| For | Command |
|---|---|
| the tests, on the oldest and the newest Python | `uv run --python 3.10 pytest`, `uv run --python 3.15 pytest` |
| the types | `uv run mypy` |
| new descriptions | `node scripts/copy-api.mjs <folder with the repositories> <this folder>/api <release>` in `odin-js` |
| that a test notices each check of a token and each rule of the connections, the traces, the data and the management (up to an hour on a quiet machine) | `uv run python scripts/mutate.py`, or for one file `uv run python scripts/mutate.py _net.py` |
| the raw layer after that, and its check | `python scripts/gen.py`, `python scripts/gen.py --check` |

`src/iraven_odin/raw` is generated; nobody edits it. `api/names.json` names the operations whose description has no `operationId` yet.

GitHub runs the types and the tests for each pull request. A tag such as `0.6.1` runs them again and makes the release.

A change is welcome as a pull request with a test that fails without it. Report a security problem in private, under Security, Report a vulnerability.

## Licence

Apache License 2.0. See [LICENSE](LICENSE). Odin is made by [iRaven](https://iraven.io).
