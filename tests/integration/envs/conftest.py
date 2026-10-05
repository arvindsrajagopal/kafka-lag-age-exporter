"""Shared exporter-harness helpers for the tests/integration/envs/* auth-matrix suites.

Each env's own test file supplies its docker-compose topology, auth setup, and test bodies;
this module holds the common "boot the real exporter as a thread, poll its probe endpoints"
machinery so it isn't reimplemented per env.
"""

from __future__ import annotations

import http.client
import socket
import subprocess
import threading
import time
from collections.abc import Callable
from pathlib import Path

import pytest
from confluent_kafka.admin import AdminClient

from backlog_drain_exporter import __main__ as main_module
from backlog_drain_exporter import offsets_stream
from backlog_drain_exporter.config import Settings, build_kafka_client_properties

WAIT_TIMEOUT_SECONDS = 30.0
STOP_JOIN_TIMEOUT_SECONDS = 10.0
COLLECTION_INTERVAL_SECONDS = 2


def run_openssl(*args: str) -> None:
    command = ["openssl", *args]
    result = subprocess.run(  # noqa: S603 - fixed args, test-only cert generation
        command, capture_output=True, text=True, check=False
    )
    if result.returncode != 0:
        raise RuntimeError(f"openssl {' '.join(args)} failed: {result.stderr}")


def _self_signed_cert(tmp_path: Path) -> tuple[Path, Path]:
    """A throwaway self-signed cert for the exporter's own metrics listener: no suite under
    tests/integration/envs scrapes `/metrics` (only `/healthz`/`/readyz`, which need no TLS)."""
    key = tmp_path / "server-key.pem"
    cert = tmp_path / "server-cert.pem"
    run_openssl("genrsa", "-out", str(key), "2048")
    run_openssl(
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
        "/CN=envs-itest",
    )
    return cert, key


@pytest.fixture(scope="module")
def metrics_cert(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    """One throwaway metrics-listener cert per test module, not per test (never scraped)."""
    return _self_signed_cert(tmp_path_factory.mktemp("metrics-cert"))


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_port(port: int, timeout: float = WAIT_TIMEOUT_SECONDS) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise AssertionError(f"nothing listening on port {port} after {timeout}s")


def build_settings(
    *,
    cluster_name: str,
    monitoring_group_id: str,
    probe_port: int,
    metrics_port: int,
    cert: Path,
    key: Path,
) -> Settings:
    return Settings(
        cluster_name=cluster_name,
        monitoring_group_id=monitoring_group_id,
        collection_interval_seconds=COLLECTION_INTERVAL_SECONDS,
        offsets_catchup_timeout_seconds=10,
        watermark_request_timeout_ms=3000,
        watermark_collection_deadline_seconds=7.5,
        watermark_batch_size=5000,
        max_watermark_batches_in_flight=4,
        max_pair_skew_seconds=30,
        allow_pair_skew_below_recommended=False,
        fail_closed=True,
        snapshot_grace_seconds=0,
        max_drain_time_seconds=2592000,
        lag_age_fine_history_seconds=3600,
        lag_age_coarse_step_seconds=900,
        lag_age_max_history_seconds=43200,
        max_group_partitions=100000,
        state_gc_cycles=20,
        group_allowlist=(),
        group_denylist=(),
        topic_allowlist=(),
        topic_denylist=(),
        diagnostic_metrics_enabled=False,
        metrics_host="127.0.0.1",
        metrics_port=metrics_port,
        metrics_tls_cert_file=str(cert),
        metrics_tls_key_file=str(key),
        metrics_client_ca_file=str(cert),
        metrics_tls_reload_interval_seconds=60,
        probe_host="127.0.0.1",
        probe_port=probe_port,
        log_level="INFO",
    )


class RunningExporter:
    def __init__(self, probe_port: int, stop: threading.Event, thread: threading.Thread) -> None:
        self.probe_port = probe_port
        self._stop = stop
        self._thread = thread

    def _probe(self, path: str) -> int:
        conn = http.client.HTTPConnection("127.0.0.1", self.probe_port, timeout=5.0)
        try:
            conn.request("GET", path)
            return conn.getresponse().status
        finally:
            conn.close()

    def healthy(self) -> bool:
        return self._probe("/healthz") == 200

    def ready(self) -> bool:
        return self._probe("/readyz") == 200

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=STOP_JOIN_TIMEOUT_SECONDS)
        assert not self._thread.is_alive()


def run_exporter(
    *,
    cluster_name: str,
    monitoring_group_id: str,
    cert: Path,
    key: Path,
    env: dict[str, str],
) -> RunningExporter:
    probe_port, metrics_port = free_port(), free_port()
    settings = build_settings(
        cluster_name=cluster_name,
        monitoring_group_id=monitoring_group_id,
        probe_port=probe_port,
        metrics_port=metrics_port,
        cert=cert,
        key=key,
    )
    consumer_properties, admin_properties = build_kafka_client_properties(
        env, settings.monitoring_group_id
    )
    consumer = offsets_stream.create_consumer(consumer_properties)
    admin = AdminClient(dict(admin_properties))
    stop = threading.Event()
    thread = threading.Thread(target=main_module.serve, args=(settings, consumer, admin, stop))
    thread.start()
    wait_for_port(probe_port)
    return RunningExporter(probe_port, stop, thread)


def wait_until(predicate: Callable[[], bool], timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.3)
    return False
