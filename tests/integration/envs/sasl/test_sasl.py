"""SASL PLAIN/SCRAM integration tests.

Against a real CP 8.3 cluster (`docker-compose.yml` in this directory) with both PLAIN and
SCRAM-SHA-256 enabled on one `SASL_PLAINTEXT` listener (`SASL_BOOTSTRAP`), and a second plain
`PLAINTEXT` listener (`SETUP_BOOTSTRAP`) used only by this file's own setup (creating the topic,
seed record, and SCRAM credential) — never by the exporter itself. No authorizer is configured,
so this suite is only about the authentication mechanism, not authorization (the authorizer
suite is `tests/integration/envs/authorizer`).
"""

from __future__ import annotations

import time
from pathlib import Path

import pytest
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import (
    AdminClient,
    NewTopic,
    ScramCredentialInfo,
    ScramMechanism,
    UserScramCredentialUpsertion,
)
from conftest import COLLECTION_INTERVAL_SECONDS, WAIT_TIMEOUT_SECONDS, run_exporter, wait_until

pytestmark = pytest.mark.integration

SETUP_BOOTSTRAP = "localhost:19106"
SASL_BOOTSTRAP = "localhost:19105"
EXPORTER_GROUP_ID = "sasl-exporter"
APP_TOPIC = "sasl-app-topic"
APP_GROUP = "sasl-app-group"
SCRAM_USER = "scram-exporter"
SCRAM_PASSWORD = "scram-exporter-secret"


@pytest.fixture(scope="module", autouse=True)
def _bootstrap_cluster() -> None:
    """Once per module: the SCRAM credential, a monitored topic, and one real committed offset
    for `APP_GROUP` against it, all via the plaintext setup listener."""
    admin = AdminClient({"bootstrap.servers": SETUP_BOOTSTRAP})
    scram_futures = admin.alter_user_scram_credentials(
        [
            UserScramCredentialUpsertion(
                SCRAM_USER,
                ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256, 4096),
                SCRAM_PASSWORD.encode(),
            )
        ]
    )
    topic_futures = admin.create_topics([NewTopic(APP_TOPIC, 1, 1)])
    for future in scram_futures.values():
        future.result(30)
    for future in topic_futures.values():
        try:
            future.result(30)
        except KafkaException as exc:
            if exc.args[0].code() != 36:  # TOPIC_ALREADY_EXISTS: reruns against a live cluster
                raise

    producer = Producer({"bootstrap.servers": SETUP_BOOTSTRAP})
    producer.produce(APP_TOPIC, key=b"k", value=b"v")
    assert producer.flush(30) == 0

    consumer = Consumer(
        {
            "bootstrap.servers": SETUP_BOOTSTRAP,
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


def test_sasl_plain_ready(metrics_cert: tuple[Path, Path]) -> None:
    cert, key = metrics_cert
    exporter = run_exporter(
        cluster_name="sasl-itest",
        monitoring_group_id=EXPORTER_GROUP_ID,
        cert=cert,
        key=key,
        env={
            "KAFKA_BOOTSTRAP_SERVERS": SASL_BOOTSTRAP,
            "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
            "KAFKA_SASL_MECHANISM": "PLAIN",
            "KAFKA_SASL_USERNAME": "exporter",
            "KAFKA_SASL_PASSWORD": "exporter-secret",
        },
    )
    try:
        assert wait_until(exporter.ready, 4 * COLLECTION_INTERVAL_SECONDS + WAIT_TIMEOUT_SECONDS)
        assert exporter.healthy()
    finally:
        exporter.stop()


def test_sasl_scram_ready(metrics_cert: tuple[Path, Path]) -> None:
    cert, key = metrics_cert
    exporter = run_exporter(
        cluster_name="sasl-itest",
        monitoring_group_id=EXPORTER_GROUP_ID,
        cert=cert,
        key=key,
        env={
            "KAFKA_BOOTSTRAP_SERVERS": SASL_BOOTSTRAP,
            "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
            "KAFKA_SASL_MECHANISM": "SCRAM-SHA-256",
            "KAFKA_SASL_USERNAME": SCRAM_USER,
            "KAFKA_SASL_PASSWORD": SCRAM_PASSWORD,
        },
    )
    try:
        assert wait_until(exporter.ready, 4 * COLLECTION_INTERVAL_SECONDS + WAIT_TIMEOUT_SECONDS)
        assert exporter.healthy()
    finally:
        exporter.stop()


def test_sasl_wrong_password_is_not_ready_never_crashes(metrics_cert: tuple[Path, Path]) -> None:
    cert, key = metrics_cert
    exporter = run_exporter(
        cluster_name="sasl-itest",
        monitoring_group_id=EXPORTER_GROUP_ID,
        cert=cert,
        key=key,
        env={
            "KAFKA_BOOTSTRAP_SERVERS": SASL_BOOTSTRAP,
            "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
            "KAFKA_SASL_MECHANISM": "PLAIN",
            "KAFKA_SASL_USERNAME": "exporter",
            "KAFKA_SASL_PASSWORD": "wrong-password",
        },
    )
    try:
        time.sleep(3 * COLLECTION_INTERVAL_SECONDS)
        assert exporter.healthy()
        assert not exporter.ready()
    finally:
        exporter.stop()
