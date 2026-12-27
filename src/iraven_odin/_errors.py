"""The one error of the library."""

from __future__ import annotations

from typing import Any


class OdinError(Exception):
    """An answer of the installation that says no, or a call that got no whole answer.

    `code` is a code of the specification, or "" when the answer has none. `status` is the HTTP
    status, or 0 when no whole answer came; then `details["reason"]` is `not_connected` (nothing was
    sent), `timeout`, `incomplete` (the connection broke, or the server said yes before it had the whole request; it
    may have done the work), `closed` (the client was closed, also while the call waited), or
    `answer_too_large` or `event_too_large` (more than the client takes, with the setting and its number).
    `details["retry_after"]` is the seconds that the server asked to wait, when it did: a number up to a day.
    """

    def __init__(
        self,
        message: str = "",
        *,
        code: str = "",
        status: int = 0,
        request_id: str = "",
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.status = status
        self.request_id = request_id
        self.details: dict[str, Any] = {} if details is None else details


def unanswered(reason: str, timeout: float | None = None, largest: int = 0) -> OdinError:
    if reason in ("answer_too_large", "event_too_large"):
        what, setting = reason.split("_")[0], f"max_{reason.split('_')[0]}_bytes"
        return OdinError(f"an {what} is larger than {setting}, which is {largest}",
                         details={"reason": reason, setting: largest})
    message = {
        "not_connected": "no connection to the installation",
        "timeout": "no whole answer in time" if timeout is None else f"no whole answer within {timeout:g} seconds",
        "incomplete": "the connection broke before the whole answer came",
        "unfinished": "the server said yes before it had the whole request",
        "closed": "the client was closed",
    }[reason]
    return OdinError(message, details={"reason": "incomplete" if reason == "unfinished" else reason})
