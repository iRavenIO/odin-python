"""`odin.saga`: the options with which an OpenTelemetry exporter sends its spans to the installation."""

from __future__ import annotations

from ._context import lowered
from ._http import Credential, Settings


class Saga:
    """`odin.saga` of a client, blocking or async."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def otlp(self) -> ExporterOptions:
        """What the exporter of OpenTelemetry over HTTP takes: with `options = odin.saga.otlp()` it is
        `OTLPSpanExporter(endpoint=options.endpoint, headers=options.headers())`. The headers hold the key.

        The exporter belongs to your program. It sends what your instrumentation records, and this library does not see
        it. Saga keeps the names, times, models and tokens of the spans it knows. Of the content it keeps the messages,
        the arguments and results of tools, the questions and results of a search or a memory, the text of a database query, and
        the message and stack trace of an exception. It masks and keeps them by the level of the installation for content.
        Other attributes are not kept.

        So a client with `capture="facts"` gives no options, and neither does any client inside a block of facts: the
        library could not hold that promise. Record there with `odin.trace`, or use a client without it.
        """
        _key(self._settings)
        return ExporterOptions(self._settings)


def _key(settings: Settings) -> Credential:
    """The key an exporter may have, or the reason why it gets none."""
    if settings.facts or lowered():
        raise ValueError('capture="facts" does not reach an OpenTelemetry exporter: it sends what your instrumentation '
                         "records. Record with odin.trace instead, or take the options from a client, and outside a "
                         'block, without capture="facts"')
    if settings.key is None:
        raise ValueError("an exporter needs a key, and this client has none")
    return settings.key


class ExporterOptions:
    """Where an exporter sends, and with which headers. A print does not show the key."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self.endpoint = settings.base + "/saga/v1/otlp/v1/traces"

    def headers(self) -> dict[str, str]:
        """The headers as plain texts, with the key in them, because an exporter needs them so. Only this and
        `odin.huginn.anthropic()` hand the key out of the library: give the result to the exporter, and do not print
        or keep it."""
        headers = {"authorization": f"Bearer {_key(self._settings)._value}"}
        if self._settings.user is not None:
            headers["odin-user"] = self._settings.user
        return headers

    def __repr__(self) -> str:
        return f"ExporterOptions(endpoint={self.endpoint!r}, headers=[hidden])"
