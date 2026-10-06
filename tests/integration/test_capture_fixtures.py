"""Captures real __consumer_offsets key/value bytes for the decoder fixture suite.

Writes ``tests/fixtures/records/<profile>/<scenario>.key.bin`` (and a
matching ``.value.bin``, omitted for the tombstone scenario whose value is null) only when
``CAPTURE_FIXTURES=1``; otherwise it decodes the live records with `decoder.py` and writes
nothing (fixtures change only via `make capture-fixtures`).
"""

from __future__ import annotations

import os
import struct
import time
import uuid
from pathlib import Path

import pytest
from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from kafka_lag_age_exporter.decoder import (
    OffsetCommitKey,
    OffsetCommitValue,
    Tombstone,
    decode_key,
    decode_value,
)

pytestmark = pytest.mark.integration

OFFSETS_TOPIC = "__consumer_offsets"
FIXTURES_ROOT = Path(__file__).resolve().parents[1] / "fixtures" / "records"
JOIN_TIMEOUT_SECONDS = 20.0
CAPTURE_TIMEOUT_SECONDS = 20.0
OFFSET_COMMIT_KEY_TYPES = (0, 1)
CAPTURE_FIXTURES = os.environ.get("CAPTURE_FIXTURES") == "1"
# Value v4 requires a broker >= Kafka 4.1 (CP >= 8.1); cp79/cp80 cannot produce it under any
# client path, so their classic/transactional commits are always v3. On cp83 the broker can
# produce either version and which one a classic/transactional commit gets appears to depend
# on this cluster's group-coordinator history, not just the request itself (v4 is only
# guaranteed for the KIP-848 group.protocol=consumer path) — so only that path is asserted
# strictly there.
CLASSIC_VALUE_VERSION = 3
KIP848_V4_VALUE_VERSION = 4
LEGACY_BROKER_PROFILES = ("cp79", "cp80")


def _bootstrap() -> str:
    return os.environ["ITEST_BOOTSTRAP"]


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def _create_input_topic(admin: AdminClient) -> str:
    topic = _unique("fixture-topic")
    futures = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    for future in futures.values():
        future.result(30)
    return topic


def _produce_records(bootstrap: str, topic: str, count: int) -> None:
    producer = Producer({"bootstrap.servers": bootstrap})
    for i in range(count):
        producer.produce(topic, key=f"k{i}".encode(), value=f"v{i}".encode())
    assert producer.flush(30) == 0, "producer failed to flush fixture input records"


def _consume_one(consumer: Consumer, timeout_s: float = JOIN_TIMEOUT_SECONDS) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        message = consumer.poll(1.0)
        if message is not None and message.error() is None:
            return
    raise AssertionError("timed out waiting for the group to consume a fixture record")


def _classic_commit(bootstrap: str, topic: str) -> str:
    group_id = _unique("fixture-classic")
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    _consume_one(consumer)
    consumer.commit(asynchronous=False)
    consumer.close()
    return group_id


def _kip848_commit(bootstrap: str, topic: str) -> str:
    group_id = _unique("fixture-kip848")
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "group.protocol": "consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    _consume_one(consumer)
    consumer.commit(asynchronous=False)
    consumer.close()
    return group_id


def _transactional_commit(bootstrap: str, topic: str) -> str:
    group_id = _unique("fixture-txn")
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    _consume_one(consumer)
    positions = consumer.position(consumer.assignment())
    group_metadata = consumer.consumer_group_metadata()

    producer = Producer(
        {"bootstrap.servers": bootstrap, "transactional.id": _unique("fixture-txn-producer")}
    )
    producer.init_transactions()
    producer.begin_transaction()
    producer.send_offsets_to_transaction(positions, group_metadata)
    producer.commit_transaction()
    consumer.close()
    return group_id


def _tombstone(bootstrap: str, group_id: str) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.delete_consumer_groups([group_id])
    for future in futures.values():
        future.result(30)


def _offsets_partitions(admin: AdminClient) -> list[TopicPartition]:
    # Reads from the beginning rather than tailing from "now": assigning at OFFSET_END and
    # racing a scenario's writes against librdkafka's lazy end-offset resolution can skip
    # records written before that resolution completes. The cluster is fresh per itest run,
    # so a full replay is cheap and each scenario uses a unique group id to disambiguate.
    metadata = admin.list_topics(OFFSETS_TOPIC, timeout=30)
    partition_ids = metadata.topics[OFFSETS_TOPIC].partitions.keys()
    return [TopicPartition(OFFSETS_TOPIC, p, OFFSET_BEGINNING) for p in partition_ids]


def _open_reader(bootstrap: str, partitions: list[TopicPartition]) -> Consumer:
    reader = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": _unique("fixture-reader"),
            "enable.auto.commit": False,
        }
    )
    reader.assign(partitions)
    return reader


def _capture(reader: Consumer, group_id: str, *, tombstone: bool) -> tuple[bytes, bytes | None]:
    needle = group_id.encode()
    deadline = time.monotonic() + CAPTURE_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        message = reader.poll(1.0)
        if message is None or message.error() is not None:
            continue
        key = message.key()
        if key is None or needle not in key:
            continue
        if struct.unpack(">h", key[:2])[0] not in OFFSET_COMMIT_KEY_TYPES:
            continue
        value = message.value()
        if tombstone == (value is None):
            return key, value
    raise AssertionError(f"timed out waiting to capture a record for group {group_id!r}")


def _write_or_verify_fixture(profile_dir: Path, name: str, key: bytes, value: bytes | None) -> None:
    if CAPTURE_FIXTURES:
        profile_dir.mkdir(parents=True, exist_ok=True)
        (profile_dir / f"{name}.key.bin").write_bytes(key)
        if value is not None:
            (profile_dir / f"{name}.value.bin").write_bytes(value)
        return
    assert isinstance(decode_key(key), OffsetCommitKey), f"{name}: key did not decode"
    decoded_value = decode_value(value)
    expected_value_type = Tombstone if value is None else OffsetCommitValue
    assert isinstance(decoded_value, expected_value_type), f"{name}: value did not decode"


@pytest.mark.timeout(120)
def test_capture_offset_commit_fixtures() -> None:
    bootstrap = _bootstrap()
    profile = os.environ["ITEST_PROFILE"]
    profile_dir = FIXTURES_ROOT / profile

    admin = AdminClient({"bootstrap.servers": bootstrap})
    topic = _create_input_topic(admin)
    _produce_records(bootstrap, topic, count=3)

    # __consumer_offsets is created lazily on first group coordination, so the classic commit
    # (which triggers that) must happen before the reader is assigned to its partitions.
    #
    # Order matters beyond that too: activating the KIP-848 (group.protocol=consumer) path
    # appears to upgrade this broker's group-coordinator record format to value v4 for every
    # subsequent commit, classic ones included. Capture the classic/transactional (v3)
    # scenarios first, and run the KIP-848 scenario last so it cannot contaminate them.
    allowed_classic_path_versions = (
        (CLASSIC_VALUE_VERSION,)
        if profile in LEGACY_BROKER_PROFILES
        else (CLASSIC_VALUE_VERSION, KIP848_V4_VALUE_VERSION)
    )

    classic_group = _classic_commit(bootstrap, topic)
    reader = _open_reader(bootstrap, _offsets_partitions(admin))
    try:
        key, value = _capture(reader, classic_group, tombstone=False)
        assert value is not None
        assert struct.unpack(">h", value[:2])[0] in allowed_classic_path_versions
        _write_or_verify_fixture(profile_dir, "classic_commit", key, value)

        txn_group = _transactional_commit(bootstrap, topic)
        key, value = _capture(reader, txn_group, tombstone=False)
        assert value is not None
        assert struct.unpack(">h", value[:2])[0] in allowed_classic_path_versions
        _write_or_verify_fixture(profile_dir, "transactional_commit", key, value)

        _tombstone(bootstrap, classic_group)
        key, value = _capture(reader, classic_group, tombstone=True)
        _write_or_verify_fixture(profile_dir, "tombstone", key, value)

        if profile != "cp79":
            kip848_group = _kip848_commit(bootstrap, topic)
            key, value = _capture(reader, kip848_group, tombstone=False)
            assert value is not None
            if profile == "cp83":
                assert struct.unpack(">h", value[:2])[0] == KIP848_V4_VALUE_VERSION
            _write_or_verify_fixture(profile_dir, "kip848_commit", key, value)
    finally:
        reader.close()
        admin.delete_topics([topic])
