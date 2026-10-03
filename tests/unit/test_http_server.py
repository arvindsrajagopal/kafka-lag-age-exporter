"""Unit tests for the mTLS metrics server: valid/missing/untrusted client certs,
a stalled client not blocking others, and cert rotation. Test certs are openssl-generated
at test time into `tmp_path`; nothing is committed."""

from __future__ import annotations

import socket
import ssl
import time
from collections.abc import Callable
from http import HTTPStatus
from pathlib import Path

import pytest
from conftest import Tls, client_context, scrape, touch_forward
from prometheus_client import CollectorRegistry, Counter

from backlog_drain_exporter.http_server import (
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
