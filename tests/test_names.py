"""api/names.json against the rule of names."""

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NAMES = json.loads((ROOT / "api" / "names.json").read_text(encoding="utf-8"))

# The names that do not follow the rule, each with its reason.
EXCEPTIONS = {
    "POST /huginn/p/{driver}/{path}": ("callProvider", "the path has no word that says what it does"),
    "GET /huginn/v1/models": ("listUsableModels", "listModels is the list of the admin route"),
    "POST /saga/v1/media/{sha256}/ticket": ("createMediaTicket", "a ticket is a thing and not an action"),
    "GET /muninn/v1/admin/shared": ("listSharedSpaces", "the path leaves out the word spaces"),
    "POST /muninn/v1/admin/shared": ("createSharedSpace", "the path leaves out the word spaces"),
    "GET /muninn/v1/admin/shared/{id}": ("getSharedSpace", "the path leaves out the word spaces"),
    "PATCH /muninn/v1/admin/shared/{id}": ("changeSharedSpace", "the path leaves out the word spaces"),
    "DELETE /muninn/v1/admin/shared/{id}": ("deleteSharedSpace", "the path leaves out the word spaces"),
    "GET /saga/v1/admin/prompts/{name}": ("getPromptVersions", "getPrompt is the route that programs read"),
    "GET /muninn/v1/admin/views": ("listAllViews", "listViews is the list of the caller"),
    "GET /muninn/v1/spaces/{space}/memory": ("listSpaceMemories", "getSpaceMemory reads one of them"),
    "GET /muninn/v1/admin/spaces": ("listAllSpaces", "listSpaces is the list of the caller"),
    "GET /muninn/v1/admin/templates/{id}/versions/{n}/failed": ("listTemplateVersionFailures", "failed is no thing, and there are many"),
    "GET /muninn/v1/spaces/{user}/access/requests": ("getSpaceAccessRequest", "the answer is one request"),
    "GET /muninn/v1/spaces/{space}/files/{file}/facts": ("getSpaceFileFacts", "they are the facts of one file"),
    "POST /muninn/v1/spaces/{space}/memory": ("rememberSpaceMemory", "the path has no word that says what it does"),
}
VERBS = {"GET": "get", "PUT": "put", "PATCH": "change", "DELETE": "delete"}


def plural(word: str) -> bool:
    return word.endswith("s") and not word.endswith("ss")


def one(word: str) -> str:
    return word[:-1] if plural(word) else word


def derived(operation: str) -> str:
    method, path = operation.split(" ")
    # 1. The words after the product, without the version and `admin`.
    parts = [p for p in path.split("/")[2:] if p != "admin" and not re.fullmatch(r"v\d+", p)]
    words: list[str] = []
    mine = ""
    for part in parts:
        if part.startswith("{") or part == "me":
            # 2. What stands before a parameter or `me` is one of its kind.
            words[-1] = one(words[-1])
            mine = "My" if part == "me" else mine
        else:
            words.append(part)
    last = not parts[-1].startswith("{") and plural(parts[-1])
    # 3. The verb.
    if method == "GET" and last:
        verb = "list"
    elif method == "POST" and last:
        verb, words[-1] = "create", one(words[-1])
    elif method == "POST":
        verb = words.pop()
    else:
        verb = VERBS[method]
    # 4. The verb and the words together.
    first, *more = verb.split("-")
    rest = "".join(w[:1].upper() + w[1:] for word in words for w in word.split("-"))
    return first + "".join(w.capitalize() for w in more) + mine + rest


def test_every_name_follows_the_rule_or_is_a_known_exception() -> None:
    entries = {operation: name for product in NAMES.values() for operation, name in product.items()}
    wrong = {o: (n, derived(o)) for o, n in entries.items() if n != EXCEPTIONS.get(o, (derived(o),))[0]}
    assert wrong == {}
    assert EXCEPTIONS.keys() <= entries.keys(), "an exception that is no longer needed"
    assert all(name != derived(operation) and reason for operation, (name, reason) in EXCEPTIONS.items())


def test_the_rule() -> None:
    """The examples of the specification, most of them names that heimdall and odin already have."""
    for operation, name in {
        "GET /odin/v1/webhooks": "listWebhooks",
        "POST /odin/v1/webhooks": "createWebhook",
        "PATCH /odin/v1/webhooks/{id}": "changeWebhook",
        "DELETE /odin/v1/webhooks/{id}": "deleteWebhook",
        "POST /odin/v1/webhooks/{id}/test": "testWebhook",
        "GET /odin/v1/webhooks/{id}/deliveries": "listWebhookDeliveries",
        "PUT /odin/v1/settings/{name}": "putSetting",
        "GET /heimdall/v1/users/{id}/sessions": "listUserSessions",
        "GET /huginn/v1/usage/me": "getMyUsage",
        "GET /saga/v1/trace-counts": "listTraceCounts",
        "POST /muninn/v1/spaces/me/access/requests/{id}/answer": "answerMySpaceAccessRequest",
        "GET /muninn/v1/spaces/me/access": "getMySpaceAccess",
        "POST /huginn/v1/admin/rules/try-past": "tryPastRules",
        "GET /muninn/v1/spaces/{space}/sql/schema": "getSpaceSqlSchema",
    }.items():
        assert derived(operation) == name
