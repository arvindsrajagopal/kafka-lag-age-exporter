"""Unit tests for the mTLS metrics server: valid/missing/untrusted client certs,
a stalled client not blocking others, and cert rotation. Test certs are openssl-generated
at test time into `tmp_path`; nothing is committed."""

from __future__ import annotations

import shutil
import socket
import ssl
import time
from collections.abc import Callable
from http import HTTPStatus
from pathlib import Path

import pytest
from conftest import Tls, client_context, issue_cert, make_ca, scrape, touch_forward
from prometheus_client import CollectorRegistry, Counter

from kafka_lag_age_exporter.http_server import (
    MetricsServer,
    MetricsServerHooks,
    ServerLimits,
    TlsFiles,
)

_FAST_LIMITS = ServerLimits(handshake_timeout_seconds=1.5, max_concurrent_connections=4)


def _registry() -> CollectorRegistry:
    registry = CollectorRegistry()
    Counter("probe_total", "test metric", registry=registry).inc()
    return registry


def _start_server(
    tls_obj: Tls,
    *,
    limits: ServerLimits = _FAST_LIMITS,
    reload_interval_seconds: float = 3600.0,
    on_reload_failure: Callable[[], None] | None = None,
    client_ca_file: Path | None = None,
) -> MetricsServer:
    tls_files = TlsFiles(
        cert_file=str(tls_obj.server_cert),
        key_file=str(tls_obj.server_key),
        client_ca_file=str(client_ca_file or tls_obj.client_ca_cert),
    )
    server = MetricsServer(
        bind_address=("127.0.0.1", 0),
        tls_files=tls_files,
        reload_interval_seconds=reload_interval_seconds,
        registry=_registry(),
        limits=limits,
        hooks=MetricsServerHooks(on_reload_failure=on_reload_failure),
    )
    server.start()
    return server


def test_valid_client_certificate_serves_metrics(tls: Tls) -> None:
    server = _start_server(tls)
    try:
        context = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        status, body = scrape(server.port, context)
        assert status == HTTPStatus.OK
        assert b"probe_total" in body
    finally:
        server.stop()


def test_missing_client_certificate_rejected(tls: Tls) -> None:
    server = _start_server(tls)
    try:
        context = client_context(tls.server_ca_cert)
        with pytest.raises((ssl.SSLError, OSError)):
            scrape(server.port, context)
    finally:
        server.stop()


def test_untrusted_client_certificate_rejected(tls: Tls) -> None:
    server = _start_server(tls)
    try:
        context = client_context(
            tls.server_ca_cert, tls.untrusted_client_cert, tls.untrusted_client_key
        )
        with pytest.raises((ssl.SSLError, OSError)):
            scrape(server.port, context)
    finally:
        server.stop()


def test_stalled_client_does_not_block_others(tls: Tls) -> None:
    server = _start_server(tls)
    stalled = socket.create_connection(("127.0.0.1", server.port), timeout=5.0)
    try:
        context = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        start = time.monotonic()
        status, _ = scrape(server.port, context)
        elapsed = time.monotonic() - start
        assert status == HTTPStatus.OK
        assert elapsed < _FAST_LIMITS.handshake_timeout_seconds
    finally:
        stalled.close()
        server.stop()


def test_rotation_picks_up_new_client_ca(tls: Tls, tmp_path: Path) -> None:
    combined_ca = tmp_path / "combined-client-ca.pem"
    combined_ca.write_text(tls.client_ca_cert.read_text())
    server = _start_server(tls, reload_interval_seconds=0.2, client_ca_file=combined_ca)
    try:
        trusted = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        untrusted = client_context(
            tls.server_ca_cert, tls.untrusted_client_cert, tls.untrusted_client_key
        )
        status, _ = scrape(server.port, trusted)
        assert status == HTTPStatus.OK
        with pytest.raises((ssl.SSLError, OSError)):
            scrape(server.port, untrusted)

        combined_ca.write_text(tls.client_ca_cert.read_text() + tls.untrusted_ca_cert.read_text())
        touch_forward(combined_ca)
        time.sleep(1.0)

        status, _ = scrape(server.port, untrusted)
        assert status == HTTPStatus.OK
    finally:
        server.stop()


def test_failed_reload_keeps_previous_context_and_notifies(tls: Tls) -> None:
    failures = []
    server = _start_server(
        tls, reload_interval_seconds=0.2, on_reload_failure=lambda: failures.append(1)
    )
    try:
        tls.server_cert.write_text("not a certificate")
        touch_forward(tls.server_cert)
        time.sleep(1.0)
        assert failures

        context = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        status, _ = scrape(server.port, context)
        assert status == HTTPStatus.OK
    finally:
        server.stop()


def test_server_context_requires_tls_1_2_minimum(tls: Tls) -> None:
    tls_files = TlsFiles(
        cert_file=str(tls.server_cert),
        key_file=str(tls.server_key),
        client_ca_file=str(tls.client_ca_cert),
    )
    assert tls_files.build_context().minimum_version == ssl.TLSVersion.TLSv1_2


@pytest.mark.filterwarnings("ignore:ssl.TLSVersion.TLSv1_1 is deprecated:DeprecationWarning")
def test_tls_1_1_client_fails_handshake_and_tls_1_2_client_succeeds(tls: Tls) -> None:
    if not ssl.HAS_TLSv1_1:
        pytest.skip("local OpenSSL cannot offer TLS 1.1")
    server = _start_server(tls)
    try:
        legacy = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        legacy.set_ciphers("DEFAULT:@SECLEVEL=0")
        legacy.minimum_version = ssl.TLSVersion.TLSv1_1
        legacy.maximum_version = ssl.TLSVersion.TLSv1_1
        with pytest.raises((ssl.SSLError, OSError)):
            scrape(server.port, legacy)

        modern = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        modern.maximum_version = ssl.TLSVersion.TLSv1_2
        status, _ = scrape(server.port, modern)
        assert status == HTTPStatus.OK
    finally:
        server.stop()


def _scrape_until_ok(port: int, context: ssl.SSLContext, deadline_seconds: float = 5.0) -> int:
    deadline = time.monotonic() + deadline_seconds
    while True:
        try:
            return scrape(port, context)[0]
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.1)


def test_rotation_serves_the_new_server_certificate(tls: Tls, tmp_path: Path) -> None:
    rotated_dir = tmp_path / "rotated"
    rotated_dir.mkdir()
    new_ca_cert, new_ca_key = make_ca(rotated_dir, "rotated-server")
    new_cert, new_key = issue_cert(rotated_dir, "rotated-server", new_ca_cert, new_ca_key)
    server = _start_server(tls, reload_interval_seconds=0.2)
    try:
        old_trust = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        new_trust = client_context(new_ca_cert, tls.client_cert, tls.client_key)
        assert scrape(server.port, old_trust)[0] == HTTPStatus.OK

        shutil.copyfile(new_key, tls.server_key)
        shutil.copyfile(new_cert, tls.server_cert)
        touch_forward(tls.server_key)
        touch_forward(tls.server_cert)

        assert _scrape_until_ok(server.port, new_trust) == HTTPStatus.OK
        with pytest.raises((ssl.SSLError, OSError)):
            scrape(server.port, old_trust)
    finally:
        server.stop()


def test_unknown_path_is_not_found(tls: Tls) -> None:
    server = _start_server(tls)
    try:
        context = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        status, body = scrape(server.port, context, path="/other")
        assert status == HTTPStatus.NOT_FOUND
        assert body == b""
    finally:
        server.stop()


def _raw_tls_exchange(port: int, context: ssl.SSLContext, request: bytes) -> tuple[bytes, bytes]:
    """Send raw request bytes over mTLS; return the response head and body once it closes."""
    with (
        socket.create_connection(("127.0.0.1", port), timeout=5.0) as raw,
        context.wrap_socket(raw, server_hostname="localhost") as tls_sock,
    ):
        tls_sock.sendall(request)
        data = b""
        while chunk := tls_sock.recv(4096):
            data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    return head, body


@pytest.mark.parametrize("path", ["/metrics?x=1", "/metrics?x=1#frag", "/metrics?"])
def test_query_is_ignored_when_matching(tls: Tls, path: str) -> None:
    server = _start_server(tls)
    try:
        context = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        plain_head, _ = _raw_tls_exchange(server.port, context, b"GET /metrics HTTP/1.0\r\n\r\n")
        request = f"GET {path} HTTP/1.0\r\n\r\n".encode()
        head, body = _raw_tls_exchange(server.port, context, request)
        status_line, *headers = head.split(b"\r\n")
        assert int(status_line.split(b" ")[1]) == HTTPStatus.OK
        assert _content_type(headers) == _content_type(plain_head.split(b"\r\n"))
        assert _content_type(headers).startswith(b"Content-Type: text/plain")
        assert b"probe_total" in body
    finally:
        server.stop()


def _content_type(headers: list[bytes]) -> bytes:
    return next(h for h in headers if h.startswith(b"Content-Type:"))


@pytest.mark.parametrize(
    "path", ["/other?x=1", "/metricss?x=1", "/metrics/", "/METRICS", "/metrics#frag"]
)
def test_other_paths_stay_bare_not_found_with_or_without_a_query(tls: Tls, path: str) -> None:
    server = _start_server(tls)
    try:
        context = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        assert scrape(server.port, context, path=path) == (HTTPStatus.NOT_FOUND, b"")
    finally:
        server.stop()


@pytest.mark.parametrize(
    ("request_bytes", "status"),
    [
        (b"POST /metrics HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n", 501),
        (b"garbage\r\n\r\n", 400),
        (b"GET /metrics HTTP/9.9\r\n\r\n", 505),
    ],
    ids=["post", "garbage", "http-9.9"],
)
def test_malformed_or_unsupported_request_gets_a_bare_status(
    tls: Tls, request_bytes: bytes, status: int
) -> None:
    server = _start_server(tls)
    try:
        context = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        head, body = _raw_tls_exchange(server.port, context, request_bytes)
        status_line, *headers = head.split(b"\r\n")
        assert int(status_line.split(b" ")[1]) == status
        assert b"Content-Length: 0" in headers
        assert body == b""
        assert b"garbage" not in head and b"POST" not in head
    finally:
        server.stop()


def _closed_by_server(conn: socket.socket) -> bool:
    try:
        return conn.recv(1) == b""
    except ConnectionResetError:
        return True


def test_connection_beyond_the_cap_is_closed_and_a_freed_slot_serves_a_scrape(tls: Tls) -> None:
    limits = ServerLimits(handshake_timeout_seconds=30.0, max_concurrent_connections=4)
    server = _start_server(tls, limits=limits)
    held = [
        socket.create_connection(("127.0.0.1", server.port))
        for _ in range(limits.max_concurrent_connections)
    ]
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=3.0) as extra:
            started = time.monotonic()
            assert _closed_by_server(extra)
            assert time.monotonic() - started < 2.0

        held.pop().close()
        context = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        assert _scrape_until_ok(server.port, context, deadline_seconds=3.0) == HTTPStatus.OK
    finally:
        for conn in held:
            conn.close()
        server.stop()


def test_client_that_never_sends_a_client_hello_is_closed_after_the_handshake_timeout(
    tls: Tls,
) -> None:
    server = _start_server(
        tls, limits=ServerLimits(handshake_timeout_seconds=0.3, max_concurrent_connections=4)
    )
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=3.0) as silent:
            started = time.monotonic()
            assert _closed_by_server(silent)
            elapsed = time.monotonic() - started
            assert 0.2 < elapsed < 2.0
    finally:
        server.stop()


def test_on_iteration_beats_from_the_serving_loop_regardless_of_reload_interval(tls: Tls) -> None:
    """The heartbeat follows the serving loop (~0.5 s polls), so a reload interval far above
    the heartbeat bound (here an hour) never lets it go stale."""
    beats: list[None] = []
    tls_files = TlsFiles(
        cert_file=str(tls.server_cert),
        key_file=str(tls.server_key),
        client_ca_file=str(tls.client_ca_cert),
    )
    server = MetricsServer(
        bind_address=("127.0.0.1", 0),
        tls_files=tls_files,
        reload_interval_seconds=3600,
        registry=_registry(),
        limits=_FAST_LIMITS,
        hooks=MetricsServerHooks(on_iteration=lambda: beats.append(None)),
    )
    server.start()
    try:
        assert server.is_alive() is True
        time.sleep(1.2)
        assert len(beats) >= 2
    finally:
        server.stop()
        assert server.is_alive() is False
