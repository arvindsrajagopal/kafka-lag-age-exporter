"""/healthz, /readyz, heartbeats."""

from __future__ import annotations

import socketserver
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Protocol, cast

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


class _ProbeHTTPServer(ThreadingHTTPServer):
    """A stdlib `ThreadingHTTPServer` on a plain socket serving `/healthz` and `/readyz`."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        bind_address: tuple[str, int],
        healthz: Callable[[], bool],
        readyz: Callable[[], bool],
    ) -> None:
        super().__init__(bind_address, _ProbeHandler)
        self.healthz = healthz
        self.readyz = readyz

    def server_bind(self) -> None:
        # Same reverse-DNS-lookup avoidance as http_server.py's `_MetricsHTTPServer`: nothing
        # needs a resolved `server_name`, and `socket.getfqdn()` can block for tens of seconds.
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = cast(str, host)
        self.server_port = port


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
