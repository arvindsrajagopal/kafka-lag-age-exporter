"""mTLS /metrics server, cert rotation."""

from __future__ import annotations

import logging
import os
import socket
import ssl
import threading
from collections.abc import Callable
from dataclasses import dataclass
from http import HTTPStatus
from typing import Any, cast

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest

from kafka_lag_age_exporter.probes import (
    MAX_CONCURRENT_CONNECTIONS,
    BareErrorHandler,
    ListenerHTTPServer,
    Request,
)

logger = logging.getLogger(__name__)

HANDSHAKE_TIMEOUT_SECONDS = 10.0


@dataclass(frozen=True, slots=True)
class TlsFiles:
    """Cert, key and client-CA paths reloaded together as one atomic `SSLContext` swap."""

    cert_file: str
    key_file: str
    client_ca_file: str

    def mtimes(self) -> tuple[float, float, float]:
        return (
            os.stat(self.cert_file).st_mtime,
            os.stat(self.key_file).st_mtime,
            os.stat(self.client_ca_file).st_mtime,
        )

    def build_context(self) -> ssl.SSLContext:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.verify_mode = ssl.CERT_REQUIRED
        context.load_cert_chain(certfile=self.cert_file, keyfile=self.key_file)
        context.load_verify_locations(cafile=self.client_ca_file)
        return context


@dataclass(frozen=True, slots=True)
class ServerLimits:
    """Per-connection handshake timeout and concurrency cap, overridable for tests."""

    handshake_timeout_seconds: float = HANDSHAKE_TIMEOUT_SECONDS
    max_concurrent_connections: int = MAX_CONCURRENT_CONNECTIONS


@dataclass(frozen=True, slots=True)
class MetricsServerHooks:
    """Callbacks `MetricsServer` invokes, bundled to keep its constructor's argument count down.

    `on_reload_failure` fires when a cert-rotation check fails; `on_iteration` fires on every
    pass of the serving loop (`serve_forever` polls about every 0.5 s), so the heartbeat tracks
    the listener that `is_alive()` reports on, independent of the reload interval.
    """

    on_reload_failure: Callable[[], None] | None = None
    on_iteration: Callable[[], None] | None = None


class _MetricsHTTPServer(ListenerHTTPServer):
    """The shared listener base on a plain socket, capped at `max_concurrent_connections`: TLS
    is applied per-connection, inside each request's own handler thread, never at `accept()`."""

    def __init__(
        self,
        bind_address: tuple[str, int],
        registry: CollectorRegistry,
        ssl_context: ssl.SSLContext,
        limits: ServerLimits,
    ) -> None:
        super().__init__(bind_address, _MetricsHandler, limits.max_concurrent_connections)
        self.registry = registry
        self.ssl_context = ssl_context
        self.limits = limits
        self.on_iteration: Callable[[], None] | None = None

    def service_actions(self) -> None:
        """Called by `serve_forever` on every poll pass: the listener's own heartbeat."""
        if self.on_iteration is not None:
            self.on_iteration()

    def handle_error(self, request: Request, client_address: Any) -> None:
        # A failed handshake (missing/untrusted client cert) is routine, not an incident;
        # never print raw socket details, and never let it crash the handler thread.
        logger.debug("metrics connection handshake or request failed", exc_info=True)


class _MetricsHandler(BareErrorHandler):
    """Wraps the raw socket with TLS inside this handler thread, so a slow handshake never
    blocks the listener, then serves `/metrics` from the server's `CollectorRegistry`."""

    def setup(self) -> None:
        server = cast(_MetricsHTTPServer, self.server)
        raw_sock = cast(socket.socket, self.request)
        raw_sock.settimeout(server.limits.handshake_timeout_seconds)
        tls_sock = server.ssl_context.wrap_socket(
            raw_sock, server_side=True, do_handshake_on_connect=False
        )
        tls_sock.settimeout(server.limits.handshake_timeout_seconds)
        tls_sock.do_handshake()
        self.request = tls_sock
        super().setup()

    def do_GET(self) -> None:
        server = cast(_MetricsHTTPServer, self.server)
        self.close_connection = True
        if self.route_path() != "/metrics":
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        body = generate_latest(server.registry)
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", CONTENT_TYPE_LATEST)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, log_format: str, *args: object) -> None:
        pass  # never log client details; handle_error covers failure visibility


class MetricsServer:
    """Owns the mTLS `/metrics` listener's lifecycle and periodic cert-rotation check."""

    def __init__(
        self,
        bind_address: tuple[str, int],
        tls_files: TlsFiles,
        reload_interval_seconds: float,
        registry: CollectorRegistry,
        limits: ServerLimits | None = None,
        hooks: MetricsServerHooks | None = None,
    ) -> None:
        self._tls_files = tls_files
        self._reload_interval_seconds = reload_interval_seconds
        self._hooks = hooks or MetricsServerHooks()
        self._mtimes: tuple[float, float, float] | None = tls_files.mtimes()

        self._httpd = _MetricsHTTPServer(
            bind_address, registry, tls_files.build_context(), limits or ServerLimits()
        )
        self._httpd.on_iteration = self._hooks.on_iteration
        self.port: int = self._httpd.server_address[1]

        self._stop = threading.Event()
        self._serve_thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._reload_thread = threading.Thread(target=self._reload_loop, daemon=True)

    def start(self) -> None:
        self._serve_thread.start()
        self._reload_thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._httpd.shutdown()
        self._serve_thread.join()
        self._reload_thread.join()
        self._httpd.server_close()

    def close(self) -> None:
        """Release the bound socket of a server that was never started."""
        self._httpd.server_close()

    def is_alive(self) -> bool:
        """Whether the listener's serving thread is still running, for `/healthz`."""
        return self._serve_thread.is_alive()

    def _reload_loop(self) -> None:
        while not self._stop.wait(self._reload_interval_seconds):
            self._maybe_reload()

    def _maybe_reload(self) -> None:
        try:
            mtimes = self._tls_files.mtimes()
        except OSError:
            mtimes = None
        if mtimes == self._mtimes:
            return
        try:
            new_context = self._tls_files.build_context()
        except OSError:  # ssl.SSLError is an OSError subclass
            logger.warning("metrics TLS reload failed; keeping previous context")
            if self._hooks.on_reload_failure is not None:
                self._hooks.on_reload_failure()
            return
        self._httpd.ssl_context = new_context
        self._mtimes = mtimes
