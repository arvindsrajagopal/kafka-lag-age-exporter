"""Authorizer-enabled cluster integration tests.

Against a real SASL/SCRAM + ACL-authorized CP 8.3 cluster (`docker-compose.yml` in this
directory): exactly the README's minimum ACLs let the exporter become ready; removing any
one of them produces a classified error and a not-ready exporter, never a crash: `auth` for the
`__consumer_offsets` Read and group Describe ACLs, `watermark` for the topic Describe ACL (the
client cannot see the topic, so it is reported as unknown).

The cluster exposes two listeners: `SASL_PLAINTEXT`/SCRAM (`SASL_BOOTSTRAP`), which the exporter
and its ACLs govern, and a second plain `PLAINTEXT` listener (`SUPER_BOOTSTRAP`) where librdkafka's
default ANONYMOUS principal is a superuser, used only by this file's own setup/teardown (creating
topics, the exporter's SCRAM credential, and ACL bindings) — never by the exporter itself.
"""

from __future__ import annotations

import http.client
import re
import socket
import ssl
import subprocess
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import (
    AclBinding,
    AclBindingFilter,
    AclOperation,
    AclPermissionType,
    AdminClient,
    NewTopic,
    ResourcePatternType,
    ResourceType,
    ScramCredentialInfo,
    ScramMechanism,
    UserScramCredentialUpsertion,
)

from kafka_lag_age_exporter import __main__ as main_module
from kafka_lag_age_exporter import offsets_stream
from kafka_lag_age_exporter.config import Settings, build_kafka_client_properties

pytestmark = pytest.mark.integration

SUPER_BOOTSTRAP = "localhost:19098"
SASL_BOOTSTRAP = "localhost:19097"
EXPORTER_USER = "exporter"
EXPORTER_PASSWORD = "exporter-secret"
EXPORTER_GROUP_ID = "authorizer-exporter"
APP_TOPIC = "authorizer-app-topic"
APP_GROUP = "authorizer-app-group"

WAIT_TIMEOUT_SECONDS = 30.0
STOP_JOIN_TIMEOUT_SECONDS = 10.0
COLLECTION_INTERVAL_SECONDS = 2
_ERRORS_SERIES = 'kafka_lag_age_exporter_collection_errors_total{{error_class="{}"}} '


def _offsets_read_acl() -> AclBinding:
    return AclBinding(
        ResourceType.TOPIC,
        "__consumer_offsets",
        ResourcePatternType.LITERAL,
        f"User:{EXPORTER_USER}",
        "*",
        AclOperation.READ,
        AclPermissionType.ALLOW,
    )


def _group_describe_acl() -> AclBinding:
    return AclBinding(
        ResourceType.GROUP,
        EXPORTER_GROUP_ID,
        ResourcePatternType.LITERAL,
        f"User:{EXPORTER_USER}",
        "*",
        AclOperation.DESCRIBE,
        AclPermissionType.ALLOW,
    )


def _topic_describe_acl() -> AclBinding:
    return AclBinding(
        ResourceType.TOPIC,
        APP_TOPIC,
        ResourcePatternType.LITERAL,
        f"User:{EXPORTER_USER}",
        "*",
        AclOperation.DESCRIBE,
        AclPermissionType.ALLOW,
    )


_REQUIRED_ACLS = (_offsets_read_acl, _group_describe_acl, _topic_describe_acl)


def _as_filter(binding: AclBinding) -> AclBindingFilter:
    return AclBindingFilter(
        binding.restype,
        binding.name,
        binding.resource_pattern_type,
        binding.principal,
        binding.host,
        binding.operation,
        binding.permission_type,
    )


def _grant_all_required_acls(admin: AdminClient) -> None:
    for future in admin.create_acls([make() for make in _REQUIRED_ACLS]).values():
        future.result(30)


def _revoke_acl(admin: AdminClient, binding: AclBinding) -> None:
    for future in admin.delete_acls([_as_filter(binding)]).values():
        future.result(30)


@pytest.fixture(scope="module")
def super_admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": SUPER_BOOTSTRAP})


@pytest.fixture(scope="module", autouse=True)
def _bootstrap_cluster(super_admin: AdminClient) -> None:
    """Once per module: the exporter's SCRAM credential, a monitored topic, and one real
    committed offset for `APP_GROUP` against it, all via the superuser listener."""
    for future in super_admin.alter_user_scram_credentials(
        [
            UserScramCredentialUpsertion(
                EXPORTER_USER,
                ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256, 4096),
                EXPORTER_PASSWORD.encode(),
            )
        ]
    ).values():
        future.result(30)

    for future in super_admin.create_topics([NewTopic(APP_TOPIC, 1, 1)]).values():
        try:
            future.result(30)
        except KafkaException as exc:
            if exc.args[0].code() != 36:  # TOPIC_ALREADY_EXISTS: reruns against a live cluster
                raise

    producer = Producer({"bootstrap.servers": SUPER_BOOTSTRAP})
    producer.produce(APP_TOPIC, key=b"k", value=b"v")
    assert producer.flush(30) == 0

    consumer = Consumer(
        {
            "bootstrap.servers": SUPER_BOOTSTRAP,
            "group.id": APP_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([APP_TOPIC])
    deadline = time.monotonic() + WAIT_TIMEOUT_SECONDS
    consumed = False
    while time.monotonic() < deadline and not consumed:
        msg = consumer.poll(1.0)
        consumed = msg is not None and msg.error() is None
    assert consumed, "setup: never consumed the seed record"
    consumer.commit(asynchronous=False)
    consumer.close()


@pytest.fixture(autouse=True)
def _acls_granted(super_admin: AdminClient) -> Iterator[None]:
    """Every test starts from exactly the minimum ACLs; a test revoking one restores it after."""
    _grant_all_required_acls(super_admin)
    yield


def _openssl(*args: str) -> None:
    command = ["openssl", *args]
    result = subprocess.run(  # noqa: S603 - fixed args, test-only cert generation
        command, capture_output=True, text=True, check=False
    )
    if result.returncode != 0:
        raise RuntimeError(f"openssl {' '.join(args)} failed: {result.stderr}")


def _self_signed_cert(tmp_path: Path) -> tuple[Path, Path]:
    """A throwaway self-signed cert the metrics listener both serves and trusts as its client."""
    key = tmp_path / "server-key.pem"
    cert = tmp_path / "server-cert.pem"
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
        "/CN=authorizer-itest",
        "-addext",
        "subjectAltName=DNS:localhost,IP:127.0.0.1",
    )
    return cert, key


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_port(port: int, timeout: float = WAIT_TIMEOUT_SECONDS) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise AssertionError(f"nothing listening on port {port} after {timeout}s")


def _settings(*, probe_port: int, metrics_port: int, cert: Path, key: Path) -> Settings:
    return Settings(
        cluster_name="authorizer-itest",
        monitoring_group_id=EXPORTER_GROUP_ID,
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
        lag_age_fine_history_seconds=3600,
        lag_age_coarse_step_seconds=900,
        lag_age_max_history_seconds=43200,
        max_group_partitions=100000,
        state_gc_cycles=20,
        group_allowlist=(re.compile(APP_GROUP),),
        group_denylist=(),
        topic_allowlist=(re.compile(APP_TOPIC),),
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


class _RunningExporter:
    def __init__(
        self,
        probe_port: int,
        metrics_port: int,
        cert: Path,
        key: Path,
        stop: threading.Event,
        thread: threading.Thread,
    ) -> None:
        self.probe_port = probe_port
        self._metrics_port = metrics_port
        self._cert = cert
        self._key = key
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

    def errors(self, error_class: str) -> float:
        """The scraped `collection_errors_total` for `error_class`."""
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.load_verify_locations(cafile=str(self._cert))
        context.load_cert_chain(certfile=str(self._cert), keyfile=str(self._key))
        with (
            socket.create_connection(("127.0.0.1", self._metrics_port), timeout=5.0) as raw,
            context.wrap_socket(raw, server_hostname="localhost") as tls_sock,
        ):
            tls_sock.sendall(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            data = b""
            while chunk := tls_sock.recv(4096):
                data += chunk
        series = _ERRORS_SERIES.format(error_class)
        for line in data.decode().splitlines():
            if line.startswith(series):
                return float(line[len(series) :])
        raise AssertionError(f"no {error_class} collection_errors_total series in the scrape")

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=STOP_JOIN_TIMEOUT_SECONDS)
        assert not self._thread.is_alive()


def _run_exporter(tmp_path: Path) -> _RunningExporter:
    cert, key = _self_signed_cert(tmp_path)
    probe_port, metrics_port = _free_port(), _free_port()
    settings = _settings(probe_port=probe_port, metrics_port=metrics_port, cert=cert, key=key)
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": SASL_BOOTSTRAP,
        "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
        "KAFKA_SASL_MECHANISM": "SCRAM-SHA-256",
        "KAFKA_SASL_USERNAME": EXPORTER_USER,
        "KAFKA_SASL_PASSWORD": EXPORTER_PASSWORD,
    }
    consumer_properties, admin_properties = build_kafka_client_properties(
        env, settings.monitoring_group_id
    )
    consumer = offsets_stream.create_consumer(consumer_properties)
    admin = AdminClient(dict(admin_properties))
    stop = threading.Event()
    thread = threading.Thread(target=main_module.serve, args=(settings, consumer, admin, stop))
    thread.start()
    _wait_for_port(probe_port)
    return _RunningExporter(probe_port, metrics_port, cert, key, stop, thread)


def _wait_until(predicate: Callable[[], bool], timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.3)
    return False


def test_exactly_the_required_acls_let_the_exporter_become_ready(tmp_path: Path) -> None:
    exporter = _run_exporter(tmp_path)
    try:
        assert _wait_until(exporter.ready, 4 * COLLECTION_INTERVAL_SECONDS + WAIT_TIMEOUT_SECONDS)
        assert exporter.healthy()
        assert exporter.errors("auth") == 0
    finally:
        exporter.stop()


def test_missing_consumer_offsets_read_acl_is_not_ready_never_crashes(
    tmp_path: Path, super_admin: AdminClient
) -> None:
    _revoke_acl(super_admin, _offsets_read_acl())
    exporter = _run_exporter(tmp_path)
    try:
        assert _wait_until(lambda: exporter.errors("auth") > 0, WAIT_TIMEOUT_SECONDS)
        assert exporter.healthy()
        assert not exporter.ready()
    finally:
        exporter.stop()


def test_missing_group_describe_acl_is_not_ready_never_crashes(
    tmp_path: Path, super_admin: AdminClient
) -> None:
    """librdkafka reports this FindCoordinator failure once, near-instantly, and the
    exporter stays not ready from then on — it never self-heals without a restart."""
    _revoke_acl(super_admin, _group_describe_acl())
    exporter = _run_exporter(tmp_path)
    try:
        assert _wait_until(lambda: exporter.errors("auth") > 0, WAIT_TIMEOUT_SECONDS)
        assert exporter.healthy()
        assert not exporter.ready()
    finally:
        exporter.stop()


def test_missing_topic_describe_acl_is_not_ready_never_crashes(
    tmp_path: Path, super_admin: AdminClient
) -> None:
    _revoke_acl(super_admin, _topic_describe_acl())
    exporter = _run_exporter(tmp_path)
    try:
        assert _wait_until(lambda: exporter.errors("watermark") > 0, WAIT_TIMEOUT_SECONDS)
        assert exporter.healthy()
        assert not exporter.ready()
    finally:
        exporter.stop()
