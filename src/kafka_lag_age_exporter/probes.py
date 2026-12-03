"""/healthz, /readyz, heartbeats, and the HTTP listener base both servers share."""

from __future__ import annotations

import socket
import socketserver
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Protocol, cast

# Matches socketserver's own `_RequestType`/`_RetAddress` (both `Any` upstream for the address)
# so overriding `process_request`/`handle_error` doesn't narrow the base signature.
_Request = socket.socket | tuple[bytes, socket.socket]

MIN_MAX_HEARTBEAT_AGE_SECONDS = 60.0
PROBE_MAX_CONCURRENT_CONNECTIONS = 16
PROBE_IDLE_TIMEOUT_SECONDS = 5.0


def max_heartbeat_age_seconds(collection_interval_seconds: float) -> float:
    """`max(60 s, 3 x COLLECTION_INTERVAL_SECONDS)`."""
    return max(MIN_MAX_HEARTBEAT_AGE_SECONDS, 3 * collection_interval_seconds)


class Heartbeat:
    """A loop's last-beat timestamp: updated every iteration regardless of Kafka success."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._last_beat: float | None = None

    def beat(self, now: float) -> None:
        with self._lock:
            self._last_beat = now

    def is_fresh(self, now: float, max_age_seconds: float) -> bool:
        """False before the first beat, and once `now` is too far past the last one."""
        with self._lock:
            last_beat = self._last_beat
        return last_beat is not None and now - last_beat <= max_age_seconds


class _AliveCheckable(Protocol):
    def is_alive(self) -> bool: ...


@dataclass(frozen=True, slots=True)
class MonitoredThread:
    """One required thread: its `Thread`-like handle plus the heartbeat it beats."""

    thread: _AliveCheckable
    heartbeat: Heartbeat

    def is_alive(self, now: float, max_age_seconds: float) -> bool:
        return self.thread.is_alive() and self.heartbeat.is_fresh(now, max_age_seconds)


def healthz_ok(
    required_threads: Iterable[MonitoredThread], now: float, max_age_seconds: float
) -> bool:
    """Liveness: every required thread running with a heartbeat updated within the bound.

    Never depends on Kafka connectivity, bootstrap state, or collection freshness.
    """
    return all(thread.is_alive(now, max_age_seconds) for thread in required_threads)


class _ListenerHTTPServer(ThreadingHTTPServer):
    """Shared base for both listeners: daemon handler threads, no reverse-DNS lookup at bind,
    and an optional cap on concurrent connections (excess ones are closed at accept)."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        bind_address: tuple[str, int],
        handler: type[BaseHTTPRequestHandler],
        max_concurrent_connections: int | None = None,
    ) -> None:
        super().__init__(bind_address, handler)
        self._connection_slots = (
            None
            if max_concurrent_connections is None
            else threading.Semaphore(max_concurrent_connections)
        )

    def server_bind(self) -> None:
        # `HTTPServer.server_bind()` does `socket.getfqdn(host)`, a reverse-DNS lookup that can
        # block for tens of seconds when reverse DNS is unavailable; skip it, keeping the literal
        # bind host as the label (`server_name` only feeds the stdlib's default error page, which
        # these handlers never send).
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = cast(str, host)
        self.server_port = port

    def process_request(self, request: _Request, client_address: Any) -> None:
        """With a cap, refuse a connection when every slot is taken; without one, stdlib path."""
        slots = self._connection_slots
        if slots is None:
            super().process_request(request, client_address)
            return
        if not slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        thread = threading.Thread(
            target=self._process_capped_request, args=(request, client_address, slots)
        )
        thread.daemon = self.daemon_threads
        thread.start()

    def _process_capped_request(
        self, request: _Request, client_address: Any, slots: threading.Semaphore
    ) -> None:
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            self.shutdown_request(request)
            slots.release()


class _BareErrorHandler(BaseHTTPRequestHandler):
    """Shared handler base: every error, ours or the stdlib's, is a bare status line."""

    def send_error(self, code: int, message: str | None = None, explain: str | None = None) -> None:
        # The stdlib's reason phrase can echo client input and its HTML body explains the error;
        # send neither. `Connection: close` keeps the stdlib's close-after-error semantics.
        self.send_response(code)
        self.send_header("Connection", "close")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def route_path(self) -> str:
        """The request path with any query string cut off, otherwise byte-for-byte as sent."""
        return self.path.partition("?")[0]


class _ProbeHTTPServer(_ListenerHTTPServer):
    """The shared listener base on a plain socket serving `/healthz` and `/readyz`, capped at
    `max_concurrent_connections`, closing a connection idle for `idle_timeout_seconds`."""

    def __init__(
        self,
        bind_address: tuple[str, int],
        healthz: Callable[[], bool],
        readyz: Callable[[], bool],
        max_concurrent_connections: int,
        idle_timeout_seconds: float,
    ) -> None:
        super().__init__(bind_address, _ProbeHandler, max_concurrent_connections)
        self.healthz = healthz
        self.readyz = readyz
        self.idle_timeout_seconds = idle_timeout_seconds


class _ProbeHandler(_BareErrorHandler):
    """Serves minimal `ok`/`not ready` bodies only: no Kafka details, state, or error text."""

    def setup(self) -> None:
        # A read that waits past the timeout raises `TimeoutError`, which the stdlib's
        # `handle_one_request` turns into closing the connection.
        cast(socket.socket, self.request).settimeout(
            cast(_ProbeHTTPServer, self.server).idle_timeout_seconds
        )
        super().setup()

    def do_GET(self) -> None:
        server = cast(_ProbeHTTPServer, self.server)
        self.close_connection = True
        path = self.route_path()
        if path == "/healthz":
            self._respond(server.healthz())
        elif path == "/readyz":
            self._respond(server.readyz())
        else:
            # Bodies are only "ok"/"not ready", never error text: an unmatched path gets a
            # bare status line with no body.
            self.send_response(HTTPStatus.NOT_FOUND)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def _respond(self, ok: bool) -> None:
        body = b"ok" if ok else b"not ready"
        self.send_response(HTTPStatus.OK if ok else HTTPStatus.SERVICE_UNAVAILABLE)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, log_format: str, *args: object) -> None:
        pass  # never log client details


class ProbeServer:
    """Owns the plain-HTTP probe listener's lifecycle."""

    def __init__(
        self,
        bind_address: tuple[str, int],
        healthz: Callable[[], bool],
        readyz: Callable[[], bool],
        max_concurrent_connections: int = PROBE_MAX_CONCURRENT_CONNECTIONS,
        idle_timeout_seconds: float = PROBE_IDLE_TIMEOUT_SECONDS,
    ) -> None:
        self._httpd = _ProbeHTTPServer(
            bind_address, healthz, readyz, max_concurrent_connections, idle_timeout_seconds
        )
        self.port: int = self._httpd.server_address[1]
        self._serve_thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def start(self) -> None:
        self._serve_thread.start()

    def stop(self) -> None:
        self._httpd.shutdown()
        self._serve_thread.join()
        self._httpd.server_close()
