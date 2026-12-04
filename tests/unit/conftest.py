"""Shared unit-test fixtures: openssl-generated mTLS test certs and raw-socket helpers.

Certs are generated once per test session and copied into each test's `tmp_path`; nothing is
committed.
"""

from __future__ import annotations

import os
import shutil
import socket
import ssl
import subprocess
import time
from concurrent.futures import Future
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import IsolationLevel, KafkaException
from confluent_kafka.admin import OffsetSpec

_EARLIEST_SPEC = type(OffsetSpec.earliest())  # type: ignore[no-untyped-call]


def _openssl(*args: str) -> None:
    command = ["openssl", *args]
    result = subprocess.run(  # noqa: S603 - fixed args, test-only cert generation
        command, capture_output=True, text=True, check=False
    )
    if result.returncode != 0:
        raise RuntimeError(f"openssl {' '.join(args)} failed: {result.stderr}")


def make_ca(tmp_path: Path, name: str) -> tuple[Path, Path]:
    key = tmp_path / f"{name}-ca-key.pem"
    cert = tmp_path / f"{name}-ca-cert.pem"
    _openssl("genrsa", "-out", str(key), "2048")
    _openssl(
        "req",
        "-x509",
        "-new",
        "-key",
        str(key),
        "-days",
        "2",
        "-out",
        str(cert),
        "-subj",
        f"/CN={name}-ca",
    )
    return cert, key


def issue_cert(tmp_path: Path, name: str, ca_cert: Path, ca_key: Path) -> tuple[Path, Path]:
    key = tmp_path / f"{name}-key.pem"
    csr = tmp_path / f"{name}.csr"
    cert = tmp_path / f"{name}-cert.pem"
    ext = tmp_path / f"{name}-ext.cnf"
    ext.write_text("subjectAltName=DNS:localhost,IP:127.0.0.1\n")
    _openssl("genrsa", "-out", str(key), "2048")
    _openssl("req", "-new", "-key", str(key), "-out", str(csr), "-subj", f"/CN={name}")
    _openssl(
        "x509",
        "-req",
        "-in",
        str(csr),
        "-CA",
        str(ca_cert),
        "-CAkey",
        str(ca_key),
        "-CAcreateserial",
        "-days",
        "2",
        "-out",
        str(cert),
        "-extfile",
        str(ext),
    )
    return cert, key


@dataclass(frozen=True)
class OffsetInfo:
    offset: int


class BarrierAdmin:
    """Fake AdminClient for the barrier's `__consumer_offsets` `list_offsets()`, answered
    from a source with `get_watermark_offsets(tp) -> (low, LSO)`: earliest -> low, latest
    under READ_COMMITTED -> LSO, latest under READ_UNCOMMITTED -> `ends[p]` (default the LSO).
    Requests for any other topic go to `app_admin` (the watermark phase). A source exception
    fails every partition of that request; `end_failures` fail only the end-offset answers."""

    def __init__(
        self,
        source: Any,
        app_admin: Any = None,
        ends: dict[int, int] | None = None,
        end_failures: set[int] | None = None,
    ) -> None:
        self.source = source
        self.app_admin = app_admin
        self.ends = ends or {}
        self.end_failures = end_failures or set()
        self.requests: list[tuple[list[int], str, dict[str, Any]]] = []  # (partitions, kind, kw)

    def list_offsets(self, requests: dict[Any, Any], **kwargs: Any) -> dict[Any, Future[Any]]:
        if not any(tp.topic == "__consumer_offsets" for tp in requests):
            return dict(self.app_admin.list_offsets(requests, **kwargs))
        specs = set(map(type, requests.values()))
        if specs == {_EARLIEST_SPEC}:
            kind = "earliest"
        else:
            committed = kwargs.get("isolation_level") == IsolationLevel.READ_COMMITTED
            kind = "lso" if committed else "end"
        self.requests.append((sorted(tp.partition for tp in requests), kind, kwargs))
        answers: dict[Any, Future[Any]] = {}
        for tp in requests:
            future: Future[Any] = Future()
            try:
                if kind == "end" and tp.partition in self.end_failures:
                    raise KafkaException("end offset query failed")
                low, lso = self.source.get_watermark_offsets(tp, timeout=-1, cached=False)
            except Exception as exc:  # relayed to the caller through the future
                future.set_exception(exc)
            else:
                answer = {"earliest": low, "lso": lso}.get(kind, self.ends.get(tp.partition, lso))
                future.set_result(OffsetInfo(answer))
            answers[tp] = future
        return answers


def touch_forward(path: Path) -> None:
    """Bump mtime comfortably into the future so a same-instant rewrite is detected as changed."""
    stamp = time.time() + 2.0
    os.utime(path, (stamp, stamp))


@dataclass(frozen=True)
class Tls:
    server_ca_cert: Path
    server_cert: Path
    server_key: Path
    client_ca_cert: Path
    client_cert: Path
    client_key: Path
    untrusted_ca_cert: Path
    untrusted_client_cert: Path
    untrusted_client_key: Path


@pytest.fixture(scope="session")
def _tls_originals(tmp_path_factory: pytest.TempPathFactory) -> Tls:
    """Generate the RSA keys and certs once per session; `tls` hands each test its own copy."""
    out = tmp_path_factory.mktemp("tls")
    server_ca_cert, server_ca_key = make_ca(out, "server")
    server_cert, server_key = issue_cert(out, "server", server_ca_cert, server_ca_key)
    client_ca_cert, client_ca_key = make_ca(out, "client")
    client_cert, client_key = issue_cert(out, "client", client_ca_cert, client_ca_key)
    untrusted_ca_cert, untrusted_ca_key = make_ca(out, "untrusted")
    untrusted_client_cert, untrusted_client_key = issue_cert(
        out, "untrusted-client", untrusted_ca_cert, untrusted_ca_key
    )
    return Tls(
        server_ca_cert=server_ca_cert,
        server_cert=server_cert,
        server_key=server_key,
        client_ca_cert=client_ca_cert,
        client_cert=client_cert,
        client_key=client_key,
        untrusted_ca_cert=untrusted_ca_cert,
        untrusted_client_cert=untrusted_client_cert,
        untrusted_client_key=untrusted_client_key,
    )


@pytest.fixture
def tls(_tls_originals: Tls, tmp_path: Path) -> Tls:
    """Per-test copies in `tmp_path`, since rotation tests overwrite the files in place."""
    copies: dict[str, Path] = {}
    for field in fields(Tls):
        source: Path = getattr(_tls_originals, field.name)
        copies[field.name] = Path(shutil.copyfile(source, tmp_path / source.name))
    return Tls(**copies)


def client_context(
    ca_cert: Path, client_cert: Path | None = None, client_key: Path | None = None
) -> ssl.SSLContext:
    """A `PROTOCOL_TLS_CLIENT` context trusting `ca_cert`, presenting a client cert if given."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cafile=str(ca_cert))
    if client_cert is not None and client_key is not None:
        context.load_cert_chain(certfile=str(client_cert), keyfile=str(client_key))
    return context


def scrape(
    port: int, context: ssl.SSLContext, path: str = "/metrics", timeout: float = 5.0
) -> tuple[int, bytes]:
    """A minimal raw-socket HTTPS GET, for asserting on the mTLS listener's response."""
    with (
        socket.create_connection(("127.0.0.1", port), timeout=timeout) as raw,
        context.wrap_socket(raw, server_hostname="localhost") as tls_sock,
    ):
        tls_sock.sendall(f"GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
        data = b""
        while True:
            chunk = tls_sock.recv(4096)
            if not chunk:
                break
            data += chunk
    header, _, body = data.partition(b"\r\n\r\n")
    status = int(header.split(b"\r\n", 1)[0].split(b" ")[1])
    return status, body


def wait_for_port(port: int, timeout: float = 5.0) -> None:
    """Poll until something is listening on `port`, for a server started on a background thread."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"nothing listening on port {port} after {timeout}s")


def raw_exchange(
    port: int, request: bytes, context: ssl.SSLContext | None = None
) -> tuple[bytes, bytes]:
    """Send raw bytes (over TLS given `context`); return (head, body) once the server closes."""
    with socket.create_connection(("127.0.0.1", port), timeout=5.0) as raw:
        conn = raw if context is None else context.wrap_socket(raw, server_hostname="localhost")
        with conn:
            conn.sendall(request)
            data = b""
            while chunk := conn.recv(4096):
                data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    return head, body


def closed_by_server(conn: socket.socket) -> bool:
    try:
        return conn.recv(1) == b""
    except ConnectionResetError:
        return True
