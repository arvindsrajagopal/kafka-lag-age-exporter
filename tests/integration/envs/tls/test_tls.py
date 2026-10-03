"""TLS/mTLS integration tests.

Against a real CP 8.3 cluster (`docker-compose.yml` in this directory) with two SSL listeners:
`TLS` (`localhost:19101`, server-auth only) and `MTLS` (`localhost:19102`,
`ssl.client.auth=required`). A throwaway `certgen` service builds a fresh self-signed CA plus
server/client certificates into `./secrets` (gitignored, never committed) on every `env-up`;
this file reads those same files from the host side, since `./secrets` is bind-mounted.
"""

from __future__ import annotations

import time
from pathlib import Path

import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from conftest import COLLECTION_INTERVAL_SECONDS, WAIT_TIMEOUT_SECONDS, run_exporter, wait_until

pytestmark = pytest.mark.integration

TLS_BOOTSTRAP = "localhost:19101"
MTLS_BOOTSTRAP = "localhost:19102"
EXPORTER_GROUP_ID = "tls-exporter"
APP_TOPIC = "tls-app-topic"
APP_GROUP = "tls-app-group"

_SECRETS = Path(__file__).parent / "secrets"
_CA_CERT = _SECRETS / "ca-cert.pem"
_CLIENT_CERT = _SECRETS / "client-cert.pem"
_CLIENT_KEY = _SECRETS / "client-key.pem"


def _tls_client_properties() -> dict[str, str]:
    return {
        "bootstrap.servers": TLS_BOOTSTRAP,
        "security.protocol": "SSL",
        "ssl.ca.location": str(_CA_CERT),
    }


@pytest.fixture(scope="module", autouse=True)
def _bootstrap_cluster() -> None:
    """Once per module: a monitored topic and one real committed offset for `APP_GROUP`,
    all over the `TLS` listener (client-auth is not required there, and there is no authorizer)."""
    admin = AdminClient(_tls_client_properties())
    for future in admin.create_topics([NewTopic(APP_TOPIC, 1, 1)]).values():
        future.result(30)

    producer = Producer(_tls_client_properties())
    producer.produce(APP_TOPIC, key=b"k", value=b"v")
    assert producer.flush(30) == 0

    consumer = Consumer(
        _tls_client_properties()
        | {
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


def test_tls_listener_ready_without_client_certificate(metrics_cert: tuple[Path, Path]) -> None:
    cert, key = metrics_cert
    exporter = run_exporter(
        cluster_name="tls-itest",
        monitoring_group_id=EXPORTER_GROUP_ID,
        cert=cert,
        key=key,
        env={
            "KAFKA_BOOTSTRAP_SERVERS": TLS_BOOTSTRAP,
            "KAFKA_SECURITY_PROTOCOL": "SSL",
            "KAFKA_SSL_CA_LOCATION": str(_CA_CERT),
        },
    )
    try:
        assert wait_until(exporter.ready, 4 * COLLECTION_INTERVAL_SECONDS + WAIT_TIMEOUT_SECONDS)
        assert exporter.healthy()
    finally:
        exporter.stop()


def test_mtls_listener_ready_with_client_certificate(metrics_cert: tuple[Path, Path]) -> None:
    cert, key = metrics_cert
    exporter = run_exporter(
        cluster_name="tls-itest",
        monitoring_group_id=EXPORTER_GROUP_ID,
        cert=cert,
        key=key,
        env={
            "KAFKA_BOOTSTRAP_SERVERS": MTLS_BOOTSTRAP,
            "KAFKA_SECURITY_PROTOCOL": "SSL",
            "KAFKA_SSL_CA_LOCATION": str(_CA_CERT),
            "KAFKA_SSL_CERTIFICATE_LOCATION": str(_CLIENT_CERT),
            "KAFKA_SSL_KEY_LOCATION": str(_CLIENT_KEY),
        },
    )
    try:
        assert wait_until(exporter.ready, 4 * COLLECTION_INTERVAL_SECONDS + WAIT_TIMEOUT_SECONDS)
        assert exporter.healthy()
    finally:
        exporter.stop()


def test_mtls_listener_without_client_certificate_is_not_ready_never_crashes(
    metrics_cert: tuple[Path, Path],
) -> None:
    cert, key = metrics_cert
    exporter = run_exporter(
        cluster_name="tls-itest",
        monitoring_group_id=EXPORTER_GROUP_ID,
        cert=cert,
        key=key,
        env={
            "KAFKA_BOOTSTRAP_SERVERS": MTLS_BOOTSTRAP,
            "KAFKA_SECURITY_PROTOCOL": "SSL",
            "KAFKA_SSL_CA_LOCATION": str(_CA_CERT),
        },
    )
    try:
        time.sleep(3 * COLLECTION_INTERVAL_SECONDS)
        assert exporter.healthy()
        assert not exporter.ready()
    finally:
        exporter.stop()
