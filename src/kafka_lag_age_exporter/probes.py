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
        # bind host as the label (`server_name` is only used for default error-page text, which
        # doesn't need it to be a resolved name).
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


class _ProbeHTTPServer(_ListenerHTTPServer):
    """The shared listener base on a plain socket serving `/healthz` and `/readyz`."""

    def __init__(
        self,
        bind_address: tuple[str, int],
        healthz: Callable[[], bool],
        readyz: Callable[[], bool],
    ) -> None:
        super().__init__(bind_address, _ProbeHandler)
        self.healthz = healthz
        self.readyz = readyz


class _ProbeHandler(BaseHTTPRequestHandler):
    """Serves minimal `ok`/`not ready` bodies only: no Kafka details, state, or error text."""

    def do_GET(self) -> None:
        server = cast(_ProbeHTTPServer, self.server)
        self.close_connection = True
        if self.path == "/healthz":
            self._respond(server.healthz())
        elif self.path == "/readyz":
            self._respond(server.readyz())
        else:
            # Bodies are only "ok"/"not ready", never error text — an unmatched path gets a
            # bare status line, not `send_error`'s default explanatory HTML body.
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
    ) -> None:
        self._httpd = _ProbeHTTPServer(bind_address, healthz, readyz)
        self.port: int = self._httpd.server_address[1]
        self._serve_thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def start(self) -> None:
        self._serve_thread.start()

    def stop(self) -> None:
        self._httpd.shutdown()
        self._serve_thread.join()
        self._httpd.server_close()
