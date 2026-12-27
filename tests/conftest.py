import os
import ssl
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from fake import KEY, Blocking, Later, Reply, Saga, Server

collect_ignore = [] if hasattr(os, "fork") else ["test_fork.py"]  # Windows alone has no fork


@pytest.fixture(params=[Blocking, Later], ids=lambda p: p.name)
def form(request: pytest.FixtureRequest) -> Iterator[Blocking]:
    one = request.param()
    yield one
    one.finish()


@pytest.fixture
def server() -> Iterator[Callable[..., Server]]:
    servers: list[Server] = []

    def start(*replies: Reply, tls: ssl.SSLContext | None = None) -> Server:
        servers.append(Server(*(replies or (Reply(),)), tls=tls))
        return servers[-1]

    yield start
    for one in servers:
        one.close()


@pytest.fixture
def saga() -> Iterator[Callable[..., Saga]]:
    servers: list[Saga] = []

    def start(**options: Any) -> Saga:
        servers.append(Saga(**options))
        return servers[-1]

    yield start
    for one in servers:
        one.close()


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """No test waits between tries: the waits are written down, and chance is 0."""
    seen: list[float] = []

    def now(seconds: float) -> None:
        seen.append(seconds)
        assert len(seen) < 200, "it goes on for ever"

    async def later(seconds: float) -> None:
        now(seconds)

    monkeypatch.setattr("iraven_odin._http._sleep", now)
    monkeypatch.setattr("iraven_odin._http._sleep_async", later)
    monkeypatch.setattr("iraven_odin._http._random", lambda: 0.0)
    return seen


@pytest.fixture(scope="session")
def tls(tmp_path_factory: pytest.TempPathFactory) -> tuple[ssl.SSLContext, ssl.SSLContext]:
    """The two sides of a TLS connection, with a certificate made for this run."""
    folder: Path = tmp_path_factory.mktemp("tls")
    key, certificate = str(folder / "key.pem"), str(folder / "cert.pem")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=test",
                    "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", key, "-out", certificate],
                   check=True, capture_output=True, timeout=60)
    there = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    there.load_cert_chain(certificate, key)
    return there, ssl.create_default_context(cafile=certificate)


@pytest.fixture
def client(form: Blocking) -> Callable[..., Any]:
    return lambda url, **options: form.client(**{"base_url": url, "key": KEY, **options})
