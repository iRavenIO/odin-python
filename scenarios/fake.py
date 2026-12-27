"""The installation that the shared scenarios run against: enough of the routes, in memory. Standard library only.
It answers as the descriptions of the servers say; the runner checks what it answered against them.

A user signs in as on the real one: GET /heimdall/authorize, then POST /heimdall/token with the verifier. The
access token that comes of it is not the key, and the two see different spaces (by their `head`).

    python3 -I fake.py [--break <scenario>]    prints its port, and ends when its input ends

With --break it does one thing wrong, the thing that the named scenario is there to catch.
"""

import base64
import hashlib
import json
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlencode, urlsplit

KEY = "odin_test_0123456789abcdef"
BROKEN = sys.argv[2] if sys.argv[1:2] == ["--break"] else ""
FILES: dict[str, tuple[int, bytes]] = {}
TABLES: dict[str, list] = {}  # path -> [version, database]
COLLECTIONS: dict[str, dict] = {}
MEMORIES: dict[str, dict] = {}
SPANS: list[dict] = []
CALLS: list[dict] = []
ANSWERS: list[dict] = []  # what was answered, for the check against the descriptions
REPEATS: dict[tuple, tuple] = {}  # the first answer to a write, by its Idempotency-Key
CODES: dict[str, dict] = {}  # authorization code -> what was asked for
TOKENS: set[str] = set()  # access tokens of signed-in users
ARMED: dict[str, bytes] = {}  # path -> what another client writes just before the next write of it
PROMPTS = {"answer": ("Hello {{who}}", 3), "farewell": ("Goodbye {{who}}", 5)}
LOCK = threading.Lock()
AT = "2026-01-01T00:00:00Z"


class Fake(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def send(self, status, body=None, headers=None):
        raw = body if isinstance(body, bytes) else b"" if body is None else json.dumps(body).encode()
        headers = {"content-type": "application/json", **(headers or {})}
        if self.command and not self.path.startswith("/_"):
            ANSWERS.append({"method": self.command, "path": urlsplit(self.path).path, "status": status,
                            "headers": {k.lower(): v for k, v in headers.items()},
                            "body": None if isinstance(body, bytes) else body})
        if self.repeat and status < 300:
            REPEATS[self.repeat] = (status, body, headers)
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("content-length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def no(self, status, code):
        self.send(status, {"error": {"code": code, "message": code, "request_id": "req_1"}})

    def serve(self):
        url = urlsplit(self.path)
        data = self.rfile.read(int(self.headers.get("content-length") or 0))
        path, method = unquote(url.path), self.command
        self.repeat = None
        if path == "/_seen":
            return self.send(200, {"spans": SPANS, "calls": CALLS, "answers": ANSWERS})
        if path == "/_other_writes_first":
            given = json.loads(data)
            ARMED[given["path"]] = given["text"].encode()
            return self.send(204)
        if path == "/heimdall/authorize":
            return self.authorize({k: v[0] for k, v in parse_qs(url.query).items()})
        if path == "/heimdall/token":
            return self.token({k: v[0] for k, v in parse_qs(data.decode()).items()})
        bearer = self.headers.get("authorization", "").removeprefix("Bearer ")
        if bearer != KEY and bearer not in TOKENS:
            return self.no(401, "invalid_credentials")
        self.user = bearer in TOKENS
        if path == "/heimdall/userinfo":
            return self.send(200, {"sub": "usr_1", "name": "Ada"})
        key = self.headers.get("idempotency-key")
        if key and method != "GET":
            first = REPEATS.get((bearer, method, path, key))
            if first:
                return self.send(*first)
            self.repeat = (bearer, method, path, key)
        body = json.loads(data) if data and self.headers.get("content-type", "").startswith("application/json") else None
        if path == "/saga/v1/spans":
            if any(s["name"] == "slow-saga" for s in body["spans"]):
                time.sleep(30)
            if BROKEN == "trace-nested-parallel":
                for span in body["spans"]:
                    span.pop("parent", None)
                    span.pop("parent_id", None)
            SPANS.extend(body["spans"])
            return self.send(202, {"accepted": len(body["spans"])})
        if path == "/huginn/v1/chat/completions":
            seen = {k.lower(): v for k, v in self.headers.items() if k.lower().startswith("odin-")}
            if BROKEN == "trace-model-call-joined":
                seen.pop("odin-parent-id", None)
            seen["said"] = [m["content"] for m in body["messages"]]
            CALLS.append(seen)
            return self.send(200, {"id": "c", "object": "chat.completion", "choices": []})
        if path.startswith("/saga/v1/prompts/"):
            name = path.rsplit("/", 1)[1]
            if name not in PROMPTS:
                return self.no(404, "prompt_not_found")
            content, version = PROMPTS[name]
            content += " {{more}}" if BROKEN == "prompt-render" else ""
            return self.send(200, {"name": name, "kind": "chat", "version": version, "label": "production",
                                   "body": [{"role": "user", "content": content}], "variables": ["who"], "config": {}})
        if not path.startswith("/muninn/v1/spaces/me"):
            return self.no(404, "not_found")
        with LOCK:
            return self.space(method, path[len("/muninn/v1/spaces/me"):].strip("/"), body, data)

    def authorize(self, asked):
        if asked.get("response_type") != "code" or asked.get("code_challenge_method") != "S256":
            return self.no(400, "invalid_request")
        code = f"code_{len(CODES) + 1}"
        CODES[code] = asked
        back = f'{asked["redirect_uri"]}?{urlencode({"code": code, "state": asked["state"]})}'
        return self.send(302, None, {"location": back})

    def token(self, given):
        asked = CODES.pop(given.get("code", ""), None)
        digest = hashlib.sha256(given.get("code_verifier", "").encode()).digest()
        if (not asked or given.get("grant_type") != "authorization_code" or given.get("client_id") != asked["client_id"]
                or given.get("redirect_uri") != asked["redirect_uri"]
                or base64.urlsafe_b64encode(digest).decode().rstrip("=") != asked["code_challenge"]):
            return self.send(400, {"error": "invalid_grant"})
        client = asked["client_id"]
        access = jwt({"sub": "usr_1", "aud": ["odin", client], "exp": int(time.time()) + 600})
        identity = jwt({"iss": f'http://{self.headers["host"]}/heimdall', "aud": client, "sub": "usr_1",
                        "exp": int(time.time()) + 600, "nonce": asked["nonce"], "name": "Ada"})
        TOKENS.add(access)
        return self.send(200, {"access_token": access, "token_type": "Bearer", "expires_in": 600,
                               "refresh_token": "refresh_1", "id_token": identity})

    def space(self, method, rest, body, data):
        if rest == "":
            if BROKEN == "saga-down-not-slower":
                time.sleep(3)
            head = 7 if self.user and BROKEN != "user-sign-in" else 5 if BROKEN == "key-call" else 0
            return self.send(200, {"kind": "user", "files": len(FILES), "bytes": 0, "limit_bytes": 1000000, "head": head,
                                   "changed_at": None, "template": {"id": "personal", "version": 1}})
        if rest.startswith("files/path:"):
            path = rest[len("files/path:"):]
            if method == "PUT":
                if path in ARMED:
                    FILES[path] = (FILES.get(path, (0, b""))[0] + 1, ARMED.pop(path))
                version = FILES.get(path, (0, b""))[0]
                if int(self.headers["odin-base"]) != version and BROKEN != "file-conflict":
                    return self.no(409, "version_conflict")
                FILES[path] = (version + 1, data)
                return self.send(201 if version == 0 else 200, {"commit": version + 1, "file": told(path, version + 1, data)})
            if path not in FILES:
                return self.no(404, "file_not_found")
            version, content = FILES[path]
            return self.send(200, content, {"content-type": "text/plain", "odin-version": str(version), "odin-file-id": "fil_1",
                                            "etag": f'"{hashlib.sha256(content).hexdigest()}"'})
        if rest.startswith("sql/"):
            path = body.get("path") or body["file"].removeprefix("path:")
            if rest == "sql/create" and path in TABLES:
                return self.no(409, "version_conflict")
            if rest != "sql/create" and path not in TABLES:
                return self.no(404, "file_not_found")
            table = TABLES.setdefault(path, [0, sqlite3.connect(":memory:", check_same_thread=False)])
            if rest == "sql/query":
                found = table[1].execute(body["sql"], body.get("params", []))
                return self.send(200, {"columns": [c[0] for c in found.description], "rows": found.fetchall(),
                                       "truncated": False, "version": table[0]})
            if rest == "sql/exec" and body["base"] != table[0]:
                return self.no(409, "version_conflict")
            if not (rest == "sql/exec" and BROKEN == "table"):
                for one in body.get("statements", []):
                    table[1].execute(one["sql"], one.get("params", []))
            table[0] += 1
            if rest == "sql/create":
                return self.send(201, {"commit": table[0], "file": told(path, table[0], b"", "table")})
            return self.send(200, {"commit": table[0], "version": table[0], "changed": 1})
        if rest == "collections" and method == "GET":
            return self.send(200, {"collections": [c["info"] for c in COLLECTIONS.values()]})
        if rest == "collections":
            if any(c["info"]["path"] == body["path"] for c in COLLECTIONS.values()):
                return self.no(409, "version_conflict")
            info = {"id": f"col_{len(COLLECTIONS) + 1}", "path": body["path"], "dimension": body["dimension"],
                    "distance": "cosine", "embed": False, "items": 0, "segments": 0, "bytes": 0}
            COLLECTIONS[info["id"]] = {"info": info, "items": {}}
            return self.send(201, info)
        if rest.startswith("collections/"):
            _, id, what = rest.split("/")
            items = COLLECTIONS[id]["items"]
            if what == "items":
                items.update({item["id"]: item for item in body["items"]})
                return self.send(200, {"commit": 1, "items": len(items)})
            near = sorted(items.values(), key=lambda i: -sum(a * b for a, b in zip(i["vector"], body["vector"])))
            if BROKEN == "collection":
                near.reverse()
            return self.send(200, {"commit": 1, "items": [{"id": i["id"], "distance": 0, "text": None, "tags": {}}
                                                          for i in near[: body["k"]]]})
        if rest == "memory":
            item = {"id": f"mem_{len(MEMORIES) + 1}", "at": AT, "author": "usr_1", "kind": body.get("kind", "fact"),
                    "subject": None, "tags": [], "source": None, "expires": None, "version": 1, "text": body["text"]}
            MEMORIES[item["id"]] = item
            return self.send(201, item)
        if rest == "memory/recall":
            words = body["q"].lower().split()
            found = [{**m, "score": 1} for m in MEMORIES.values() if any(w in m["text"].lower() for w in words)]
            return self.send(200, {"commit": 1, "meaning": False, "items": found})
        if rest.startswith("memory/") and method == "DELETE":
            if BROKEN != "memory":
                MEMORIES.pop(rest.split("/")[1], None)
            return self.send(204)
        return self.no(404, "not_found")

    do_GET = do_POST = do_PUT = do_DELETE = serve


def jwt(claims):
    """A token of the right shape. Nothing checks its signature: a user's device does not."""
    part = lambda value: base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")
    return f'{part({"alg": "none"})}.{part(claims)}.x'


def told(path, version, content, kind="text"):
    return {"id": "fil_1", "path": path, "kind": kind, "media_type": "text/plain", "version": version,
            "size": len(content), "sha256": hashlib.sha256(content).hexdigest(), "changed_at": AT, "changed_by": "usr_1",
            "deleted_at": None, "tags": []}


def main():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Fake)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(server.server_address[1], flush=True)
    sys.stdin.read()


main()
