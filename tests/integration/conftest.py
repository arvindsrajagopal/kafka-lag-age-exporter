"""Shared cluster fixtures and helpers for integration tests."""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import Iterator

import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

JOIN_TIMEOUT_SECONDS = 20.0


def bootstrap() -> str:
    return os.environ["ITEST_BOOTSTRAP"]


def profile() -> str:
    return os.environ["ITEST_PROFILE"]


def unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


@pytest.fixture
def admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": bootstrap()})


def _fresh_topic(admin: AdminClient) -> Iterator[str]:
    name = unique("itest-topic")
    futures = admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])
    for future in futures.values():
        future.result(30)
    try:
        yield name
    finally:
        for future in admin.delete_topics([name]).values():
            future.result(30)


@pytest.fixture
def topic(admin: AdminClient) -> Iterator[str]:
    """A fresh single-partition topic, produced-to and consumed-from by test scenarios."""
    yield from _fresh_topic(admin)


@pytest.fixture
def second_topic(admin: AdminClient) -> Iterator[str]:
    """Another fresh single-partition topic, for scenarios that need two."""
    yield from _fresh_topic(admin)


def produce_records(topic: str, count: int) -> None:
    producer = Producer({"bootstrap.servers": bootstrap()})
    for i in range(count):
        producer.produce(topic, key=f"k{i}".encode(), value=f"v{i}".encode())
    assert producer.flush(30) == 0, "producer failed to flush input records"


def consume_one(consumer: Consumer, timeout_s: float = JOIN_TIMEOUT_SECONDS) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        message = consumer.poll(1.0)
        if message is not None and message.error() is None:
            return
    raise AssertionError("timed out waiting for the group to consume a record")


def commit_as(group_id: str, topic: str, group_protocol: str | None = None) -> None:
    """As `group_id`: subscribe, consume one record, and commit classically (or via KIP-848)."""
    config = {
        "bootstrap.servers": bootstrap(),
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    if group_protocol is not None:
        config["group.protocol"] = group_protocol
    consumer = Consumer(config)
    consumer.subscribe([topic])
    consume_one(consumer)
    consumer.commit(asynchronous=False)
    consumer.close()


def commit_offset(topic: str, *, prefix: str, group_protocol: str | None = None) -> str:
    """A new group that consumes one record of `topic` and commits it; returns its id."""
    group_id = unique(prefix)
    commit_as(group_id, topic, group_protocol)
    return group_id


def _transactional_producer(prefix: str) -> Producer:
    """A producer with an initialized, open transaction, ready to commit or produce into."""
    producer = Producer({"bootstrap.servers": bootstrap(), "transactional.id": unique(prefix)})
    producer.init_transactions()
    producer.begin_transaction()
    return producer


def send_offsets_to_transaction(topic: str, *, abort: bool) -> str:
    """Commit offsets inside a transaction, then commit or abort it."""
    group_id = unique("stream-txn")
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap(),
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    consume_one(consumer)
    positions = consumer.position(consumer.assignment())
    group_metadata = consumer.consumer_group_metadata()

    producer = _transactional_producer("stream-txn-producer")
    producer.send_offsets_to_transaction(positions, group_metadata)
    if abort:
        producer.abort_transaction()
    else:
        producer.commit_transaction()
    consumer.close()
    return group_id


def produce_transactional_open(topic: str, count: int) -> Producer:
    """Produce `count` records to `topic` inside an open transaction (never committed or aborted).

    The records reach the broker (flushed) but stay uncommitted, so the topic's high watermark
    advances past them while its last stable offset does not. The caller must eventually call
    `abort_transaction()` on the returned producer.
    """
    producer = _transactional_producer("open-app-txn-producer")
    for i in range(count):
        producer.produce(topic, key=f"tk{i}".encode(), value=f"tv{i}".encode())
    assert producer.flush(30) == 0, "producer failed to flush transactional input records"
    return producer


def begin_open_transaction(topic: str) -> tuple[str, Producer]:
    """Commit offsets inside a transaction and leave it open (never committed or aborted).

    The caller must eventually call `abort_transaction()` on the returned producer.
    """
    group_id = unique("open-txn")
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap(),
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    consume_one(consumer)
    positions = consumer.position(consumer.assignment())
    group_metadata = consumer.consumer_group_metadata()

    producer = _transactional_producer("open-txn-producer")
    producer.send_offsets_to_transaction(positions, group_metadata)
    consumer.close()
    return group_id, producer
