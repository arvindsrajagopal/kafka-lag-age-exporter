"""Unit tests for the probe listener: heartbeat freshness, liveness composition,
and the plain-HTTP `/healthz`/`/readyz` endpoints."""

from __future__ import annotations

import http.client
import inspect
import socket
import time
from dataclasses import dataclass

import pytest

from kafka_lag_age_exporter.probes import (
    Heartbeat,
    MonitoredThread,
    ProbeServer,
    healthz_ok,
    max_heartbeat_age_seconds,
)


@dataclass
class _FakeThread:
    alive: bool = True

    def is_alive(self) -> bool:
        return self.alive


def test_max_heartbeat_age_seconds_uses_the_larger_bound() -> None:
    assert max_heartbeat_age_seconds(15) == 60.0
    assert max_heartbeat_age_seconds(30) == 90.0


def test_heartbeat_is_not_fresh_before_first_beat() -> None:
    heartbeat = Heartbeat()
    assert heartbeat.is_fresh(now=100.0, max_age_seconds=60.0) is False


def test_heartbeat_fresh_right_after_a_beat_and_stale_once_too_old() -> None:
    heartbeat = Heartbeat()
    heartbeat.beat(now=100.0)
    assert heartbeat.is_fresh(now=100.0, max_age_seconds=60.0) is True
    assert heartbeat.is_fresh(now=159.0, max_age_seconds=60.0) is True
    assert heartbeat.is_fresh(now=161.0, max_age_seconds=60.0) is False


def test_heartbeat_updates_whether_or_not_kafka_calls_succeed() -> None:
    # Heartbeats update on every loop iteration: the caller beats unconditionally, so a
    # heartbeat's own freshness check has no notion of Kafka success at all.
    heartbeat = Heartbeat()
    heartbeat.beat(now=10.0)
    heartbeat.beat(now=20.0)
    assert heartbeat.is_fresh(now=20.0, max_age_seconds=5.0) is True


def test_monitored_thread_needs_both_running_and_fresh() -> None:
    heartbeat = Heartbeat()
    heartbeat.beat(now=0.0)
    running_and_fresh = MonitoredThread(_FakeThread(alive=True), heartbeat)
    assert running_and_fresh.is_alive(now=0.0, max_age_seconds=60.0) is True

    dead = MonitoredThread(_FakeThread(alive=False), heartbeat)
    assert dead.is_alive(now=0.0, max_age_seconds=60.0) is False

    stale_heartbeat = Heartbeat()
    stale_heartbeat.beat(now=0.0)
    stale = MonitoredThread(_FakeThread(alive=True), stale_heartbeat)
    assert stale.is_alive(now=1000.0, max_age_seconds=60.0) is False


def test_healthz_ok_requires_every_required_thread_alive() -> None:
    fresh = Heartbeat()
    fresh.beat(now=0.0)
    all_alive = [
        MonitoredThread(_FakeThread(alive=True), fresh),
        MonitoredThread(_FakeThread(alive=True), fresh),
    ]
    assert healthz_ok(all_alive, now=0.0, max_age_seconds=60.0) is True

    one_dead = [
        MonitoredThread(_FakeThread(alive=True), fresh),
        MonitoredThread(_FakeThread(alive=False), fresh),
    ]
    assert healthz_ok(one_dead, now=0.0, max_age_seconds=60.0) is False


def test_healthz_ok_ignores_kafka_availability_by_construction() -> None:
    # healthz_ok only ever sees thread/heartbeat state; there is no Kafka-derived input it could
    # depend on, so liveness never fails just because Kafka is unavailable.
    fresh = Heartbeat()
    fresh.beat(now=0.0)
    threads = [MonitoredThread(_FakeThread(alive=True), fresh)]
    assert healthz_ok(threads, now=0.0, max_age_seconds=60.0)


def _get(port: int, path: str) -> tuple[int, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def test_healthz_stays_200_with_kafka_down() -> None:
    # readyz is false (simulating Kafka down / not ready) while healthz reports the threads alive.
    server = ProbeServer(("127.0.0.1", 0), healthz=lambda: True, readyz=lambda: False)
    server.start()
    try:
        status, body = _get(server.port, "/healthz")
        assert status == 200
        assert body == b"ok"
    finally:
        server.stop()


def test_readyz_reflects_not_ready() -> None:
    server = ProbeServer(("127.0.0.1", 0), healthz=lambda: True, readyz=lambda: False)
    server.start()
    try:
        status, body = _get(server.port, "/readyz")
        assert status == 503
        assert body == b"not ready"
    finally:
        server.stop()


def test_readyz_reports_200_ok_when_ready() -> None:
    server = ProbeServer(("127.0.0.1", 0), healthz=lambda: True, readyz=lambda: True)
    server.start()
    try:
        status, body = _get(server.port, "/readyz")
        assert status == 200
        assert body == b"ok"
    finally:
        server.stop()


def test_healthz_reports_503_when_a_required_thread_is_down() -> None:
    server = ProbeServer(("127.0.0.1", 0), healthz=lambda: False, readyz=lambda: True)
    server.start()
    try:
        status, body = _get(server.port, "/healthz")
        assert status == 503
        assert body == b"not ready"
    finally:
        server.stop()


def test_unknown_path_is_not_found() -> None:
    server = ProbeServer(("127.0.0.1", 0), healthz=lambda: True, readyz=lambda: True)
    server.start()
    try:
        status, body = _get(server.port, "/other")
        assert status == 404
        assert body == b""
    finally:
        server.stop()


@pytest.mark.parametrize("ready", [True, False], ids=["ready", "not-ready"])
@pytest.mark.parametrize("path", ["/healthz", "/readyz"])
@pytest.mark.parametrize("suffix", ["?x=1", "?x=1#frag", "?"])
def test_query_is_ignored_when_matching(path: str, suffix: str, ready: bool) -> None:
    server = ProbeServer(("127.0.0.1", 0), healthz=lambda: ready, readyz=lambda: ready)
    server.start()
    try:
        assert _get(server.port, path + suffix) == _get(server.port, path)
    finally:
        server.stop()


@pytest.mark.parametrize(
    "path",
    [
        "/unknown?x=1",
        "/healthzz?x=1",
        "/readyz/?x=1",
        "/healthz/",
        "/HEALTHZ",
        "/%68ealthz",
        "/healthz#frag",
        "/readyz#frag",
    ],
)
def test_other_paths_stay_bare_not_found_with_or_without_a_query(path: str) -> None:
    server = ProbeServer(("127.0.0.1", 0), healthz=lambda: True, readyz=lambda: True)
    server.start()
    try:
        assert _get(server.port, path) == (404, b"")
    finally:
        server.stop()


def _raw_exchange(port: int, request: bytes) -> tuple[bytes, bytes]:
    """Send raw request bytes; return the response head and body once the server closes."""
    with socket.create_connection(("127.0.0.1", port), timeout=5.0) as conn:
        conn.sendall(request)
        data = b""
        while chunk := conn.recv(4096):
            data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    return head, body


@pytest.mark.parametrize(
    ("request_bytes", "status"),
    [
        (b"POST /healthz HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n", 501),
        (b"garbage\r\n\r\n", 400),
        (b"GET /healthz HTTP/9.9\r\n\r\n", 505),
    ],
    ids=["post", "garbage", "http-9.9"],
)
def test_malformed_or_unsupported_request_gets_a_bare_status(
    request_bytes: bytes, status: int
) -> None:
    server = ProbeServer(("127.0.0.1", 0), healthz=lambda: True, readyz=lambda: True)
    server.start()
    try:
        head, body = _raw_exchange(server.port, request_bytes)
        status_line, *headers = head.split(b"\r\n")
        assert int(status_line.split(b" ")[1]) == status
        assert b"Content-Length: 0" in headers
        assert body == b""
        assert b"garbage" not in head and b"POST" not in head
    finally:
        server.stop()


_CAP = 2


def _small_server(idle_timeout_seconds: float) -> ProbeServer:
    return ProbeServer(
        ("127.0.0.1", 0),
        healthz=lambda: True,
        readyz=lambda: True,
        max_concurrent_connections=_CAP,
        idle_timeout_seconds=idle_timeout_seconds,
    )


def _closed_by_server(conn: socket.socket) -> bool:
    try:
        return conn.recv(1) == b""
    except ConnectionResetError:
        return True


def test_idle_connection_is_closed_after_the_timeout() -> None:
    server = _small_server(idle_timeout_seconds=0.2)
    server.start()
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=3.0) as idle:
            started = time.monotonic()
            assert _closed_by_server(idle)
            assert time.monotonic() - started < 2.0
    finally:
        server.stop()


def test_connection_stalled_mid_request_is_closed_after_the_timeout() -> None:
    server = _small_server(idle_timeout_seconds=0.2)
    server.start()
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=3.0) as stalled:
            stalled.sendall(b"GET /healthz HTTP/1.1\r\n")
            assert _closed_by_server(stalled)
    finally:
        server.stop()


def test_connection_beyond_the_cap_is_closed_immediately() -> None:
    server = _small_server(idle_timeout_seconds=30.0)
    server.start()
    held = [socket.create_connection(("127.0.0.1", server.port)) for _ in range(_CAP)]
    try:
        with socket.create_connection(("127.0.0.1", server.port), timeout=3.0) as extra:
            started = time.monotonic()
            assert _closed_by_server(extra)
            assert time.monotonic() - started < 2.0
    finally:
        for conn in held:
            conn.close()
        server.stop()


def test_closing_a_held_connection_frees_a_slot() -> None:
    server = _small_server(idle_timeout_seconds=30.0)
    server.start()
    held = [socket.create_connection(("127.0.0.1", server.port)) for _ in range(_CAP)]
    try:
        held.pop().close()
        deadline = time.monotonic() + 3.0
        while True:
            try:
                assert _get(server.port, "/healthz") == (200, b"ok")
                break
            except http.client.RemoteDisconnected, ConnectionResetError:
                # The freed slot is released once the server thread notices the close.
                assert time.monotonic() < deadline
                time.sleep(0.02)
    finally:
        for conn in held:
            conn.close()
        server.stop()


def test_probe_limits_default_to_16_connections_and_5_second_idle_timeout() -> None:
    parameters = inspect.signature(ProbeServer).parameters
    assert parameters["max_concurrent_connections"].default == 16
    assert parameters["idle_timeout_seconds"].default == 5.0
