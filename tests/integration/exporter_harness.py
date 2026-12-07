"""Runs real exporters (`__main__.serve`) against the itest cluster, with throwaway mTLS
certificates, and scrapes them. Shared by the exporter-level integration tests."""

from __future__ import annotations

import http.client
import re
import socket
import ssl
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from confluent_kafka.admin import AdminClient
from conftest import bootstrap

from kafka_lag_age_exporter import __main__ as main_module
from kafka_lag_age_exporter import offsets_stream
from kafka_lag_age_exporter.config import Settings, build_kafka_client_properties

WAIT_TIMEOUT_SECONDS = 30.0
STOP_JOIN_TIMEOUT_SECONDS = 10.0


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


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def client_context(
    ca_cert: Path, client_cert: Path | None = None, client_key: Path | None = None
) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cafile=str(ca_cert))
    if client_cert is not None and client_key is not None:
        context.load_cert_chain(certfile=str(client_cert), keyfile=str(client_key))
    return context


def scrape(port: int, context: ssl.SSLContext, timeout: float = 5.0) -> tuple[int, bytes]:
    with (
        socket.create_connection(("127.0.0.1", port), timeout=timeout) as raw,
        context.wrap_socket(raw, server_hostname="localhost") as tls_sock,
    ):
        tls_sock.sendall(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        data = b""
        while True:
            chunk = tls_sock.recv(4096)
            if not chunk:
                break
            data += chunk
    header, _, body = data.partition(b"\r\n\r\n")
    status = int(header.split(b"\r\n", 1)[0].split(b" ")[1])
    return status, body


def wait_for_port(port: int, timeout: float = WAIT_TIMEOUT_SECONDS) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise AssertionError(f"nothing listening on port {port} after {timeout}s")


def settings(monitoring_group_id: str, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "cluster_name": "test-cluster",
        "monitoring_group_id": monitoring_group_id,
        "collection_interval_seconds": 2,
        "offsets_catchup_timeout_seconds": 10,
        "watermark_request_timeout_ms": 3000,
        "watermark_collection_deadline_seconds": 7.5,
        "watermark_batch_size": 5000,
        "max_watermark_batches_in_flight": 4,
        "max_pair_skew_seconds": 30,
        "allow_pair_skew_below_recommended": False,
        "fail_closed": True,
        "snapshot_grace_seconds": 0,
        "lag_age_fine_history_seconds": 3600,
        "lag_age_coarse_step_seconds": 900,
        "lag_age_max_history_seconds": 43200,
        "max_group_partitions": 100000,
        "state_gc_cycles": 20,
        "group_allowlist": (),
        "group_denylist": (),
        "topic_allowlist": (),
        "topic_denylist": (),
        "diagnostic_metrics_enabled": False,
        "metrics_host": "127.0.0.1",
        "metrics_port": 9443,
        "metrics_tls_cert_file": "cert.pem",
        "metrics_tls_key_file": "key.pem",
        "metrics_client_ca_file": "ca.pem",
        "metrics_tls_reload_interval_seconds": 1,
        "probe_host": "127.0.0.1",
        "probe_port": 8080,
        "log_level": "INFO",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


@dataclass(frozen=True)
class RunningExporter:
    metrics_port: int
    probe_port: int
    server_ca_cert: Path
    client_ca_cert: Path
    client_cert: Path
    client_key: Path

    def scrape_context(self) -> ssl.SSLContext:
        """A client context with the trusted client certificate, as Prometheus would use."""
        return client_context(self.server_ca_cert, self.client_cert, self.client_key)


_STATE_LINE = re.compile(r"^kafka_lag_age_state\{([^}]*)\} 1\.0$", re.M)


def ready(exporter: RunningExporter) -> bool:
    conn = http.client.HTTPConnection("127.0.0.1", exporter.probe_port, timeout=2.0)
    try:
        conn.request("GET", "/readyz")
        return conn.getresponse().status == 200
    except OSError:
        return False
    finally:
        conn.close()


def metrics_text(exporter: RunningExporter) -> str:
    status, body = scrape(exporter.metrics_port, exporter.scrape_context())
    assert status == 200
    return body.decode()


def metric_value(text: str, series: str) -> float:
    """The value of the exposition line starting with `series` (name plus any labels)."""
    for line in text.splitlines():
        if line.startswith(series + " "):
            return float(line.rsplit(" ", 1)[1])
    raise AssertionError(f"no {series} series in the scrape")


def state_keys(exporter: RunningExporter) -> set[tuple[str, str, str]]:
    """(group, topic, partition) of every published state series."""
    keys = set()
    for labels in _STATE_LINE.findall(metrics_text(exporter)):
        values = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        keys.add((values["consumer_group"], values["topic"], values["partition"]))
    return keys


def wait_for_groups(
    exporter: RunningExporter, groups: set[str], timeout: float = 60.0
) -> set[tuple[str, str, str]]:
    """Wait until the exporter is ready and publishes every group in `groups`."""
    deadline = time.monotonic() + timeout
    keys: set[tuple[str, str, str]] = set()
    while time.monotonic() < deadline:
        if ready(exporter):
            keys = state_keys(exporter)
            if groups <= {group for group, _, _ in keys}:
                return keys
        time.sleep(1.0)
    raise AssertionError(f"exporter never reported {sorted(groups)}; saw {sorted(keys)}")


@contextmanager
def running_exporter(
    tmp_path: Path,
    monitoring_group_id: str,
    kafka_env: dict[str, str] | None = None,
    **settings_overrides: object,
) -> Iterator[RunningExporter]:
    """Start a real exporter (`__main__.serve`) against the itest cluster on its own thread.

    Exercises the production entry point end to end, not a reimplementation of it.
    `kafka_env` adds `KAFKA_*` pass-through settings (e.g. `KAFKA_CLIENT_ID`).
    """
    tmp_path.mkdir(parents=True, exist_ok=True)
    server_ca_cert, server_ca_key = make_ca(tmp_path, "server")
    server_cert, server_key = issue_cert(tmp_path, "server", server_ca_cert, server_ca_key)
    client_ca_cert, client_ca_key = make_ca(tmp_path, "client")
    client_cert, client_key = issue_cert(tmp_path, "client", client_ca_cert, client_ca_key)

    consumer_properties, admin_properties = build_kafka_client_properties(
        {"KAFKA_BOOTSTRAP_SERVERS": bootstrap(), **(kafka_env or {})}, monitoring_group_id
    )
    consumer = offsets_stream.create_consumer(consumer_properties)
    admin = AdminClient(dict(admin_properties))
    metrics_port = free_port()
    probe_port = free_port()
    while probe_port == metrics_port:
        probe_port = free_port()
    exporter_settings = settings(
        monitoring_group_id,
        metrics_tls_cert_file=str(server_cert),
        metrics_tls_key_file=str(server_key),
        metrics_client_ca_file=str(client_ca_cert),
        metrics_port=metrics_port,
        probe_port=probe_port,
        **settings_overrides,
    )

    stop = threading.Event()
    serve_thread = threading.Thread(
        target=main_module.serve, args=(exporter_settings, consumer, admin, stop)
    )
    serve_thread.start()
    failed = False
    try:  # waits inside, so a startup timeout still stops the exporter thread
        wait_for_port(probe_port)
        wait_for_port(metrics_port)
        yield RunningExporter(
            metrics_port, probe_port, server_ca_cert, client_ca_cert, client_cert, client_key
        )
    except BaseException:
        failed = True
        raise
    finally:
        stop.set()
        serve_thread.join(timeout=STOP_JOIN_TIMEOUT_SECONDS)
        # Only when nothing else failed: an earlier error is the more useful one to report.
        if not failed:
            assert not serve_thread.is_alive(), "exporter did not stop within the join timeout"
