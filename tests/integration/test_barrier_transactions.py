"""Open transactions on `__consumer_offsets` against a real cluster.

A hung transaction holds the end offset above the applied position, so its partition's view
ages until its keys go `stale`, and they recover once it aborts; short overlapping transactions
never age the view past `MAX_PAIR_SKEW_SECONDS`; a healthy partition stays fresh throughout.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from conftest import bootstrap, consume_one, produce_records, unique
from scale_harness import run_until, running_pipeline, settings

from kafka_lag_age_exporter import cycle
from kafka_lag_age_exporter.engine import KeyState

pytestmark = pytest.mark.integration

INTERVAL_SECONDS = 1.0
MAX_PAIR_SKEW_SECONDS = 5.0
WAIT_TIMEOUT_SECONDS = 30.0
STOP_JOIN_TIMEOUT_SECONDS = 10.0
# Longer than any scenario, so the broker never aborts the hung transaction on its own.
TRANSACTION_TIMEOUT_MS = 120_000
TRANSACTION_HOLD_SECONDS = 0.8  # under one cycle period (the interval plus the cycle itself)
CATCHUP_TIMEOUT_SECONDS = 3.0
WATERMARK_DEADLINE_SECONDS = 7.5
# The longest one cycle can take: its sleep, the barrier budget and the watermark deadline.
CYCLE_BUDGET_SECONDS = INTERVAL_SECONDS + CATCHUP_TIMEOUT_SECONDS + WATERMARK_DEADLINE_SECONDS
# The abort marker is applied by the next cycle; one more absorbs a slow broker.
RECOVERY_DEADLINE_SECONDS = 2 * CYCLE_BUDGET_SECONDS

Key = tuple[str, str, int]


def _coordinator_partition(group_id: str, partitions: int) -> int:
    """The broker's placement: abs(Java String.hashCode(group_id)) % partitions."""
    data = group_id.encode("utf-16-be")
    h = 0
    for i in range(0, len(data), 2):
        h = (31 * h + int.from_bytes(data[i : i + 2])) & 0xFFFFFFFF
    signed = h - (1 << 32) if h >= 1 << 31 else h
    return (0 if signed == -(1 << 31) else abs(signed)) % partitions


def _offsets_partitions(admin: AdminClient) -> int:
    metadata = admin.list_topics("__consumer_offsets", timeout=30)
    return len(metadata.topics["__consumer_offsets"].partitions)


def _group_on(prefix: str, partition: int, partitions: int, *, same: bool = True) -> str:
    """A fresh group id coordinated on `partition` (or, with `same=False`, on another one)."""
    while True:
        group_id = unique(prefix)
        if (_coordinator_partition(group_id, partitions) == partition) == same:
            return group_id


def _commit(group_id: str, topic: str, offset: int) -> None:
    """A plain (non-transactional) offset commit, without joining the group."""
    committer = Consumer({"bootstrap.servers": bootstrap(), "group.id": group_id})
    committer.commit(offsets=[TopicPartition(topic, 0, offset)], asynchronous=False)
    committer.close()


def _transaction_member(group_id: str, topic: str) -> Consumer:
    """A joined member of `group_id`, whose metadata a transactional offset commit needs."""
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
    return consumer


def _offset_txn_producer() -> Producer:
    producer = Producer(
        {
            "bootstrap.servers": bootstrap(),
            "transactional.id": unique("txn-producer"),
            "transaction.timeout.ms": TRANSACTION_TIMEOUT_MS,
        }
    )
    producer.init_transactions()
    return producer


# Not conftest's `begin_open_transaction`: these scenarios need a chosen group id and many
# transactions from one kept member.
@dataclass
class _OffsetTransactions:
    """Offset-commit transactions for `member`'s group, tracking whether one is open."""

    producer: Producer
    member: Consumer
    is_open: bool = False

    def begin(self) -> None:
        """Begin a transaction holding one offset commit; leave it open."""
        self.producer.begin_transaction()
        self.is_open = True
        positions = self.member.position(self.member.assignment())
        self.producer.send_offsets_to_transaction(positions, self.member.consumer_group_metadata())

    def commit(self) -> None:
        self.producer.commit_transaction()
        self.is_open = False

    def abort_if_open(self) -> None:
        if self.is_open:
            self.is_open = False
            self.producer.abort_transaction()

    def close(self) -> None:
        """Abort any open transaction, so a failed test never holds the partition, and leave."""
        with suppress(KafkaException):  # cleanup must not hide the test's own failure
            self.abort_if_open()
        self.member.close()


def _state(result: cycle.CycleResult, key: Key) -> KeyState | None:
    key_result = result.business.keys.get(key)
    return None if key_result is None else key_result.state


def _cut(ctx: cycle.CycleContext, key: Key) -> int | None:
    with ctx.state.condition:
        gp = ctx.state.get(*key)
        return None if gp is None else gp.cut_offset


def _assert_placement(ctx: cycle.CycleContext, key: Key, partition: int) -> None:
    with ctx.state.condition:
        gp = ctx.state.get(*key)
        assert gp is not None and gp.coordinator_partition == partition


def _stamp_aged(ctx: cycle.CycleContext, partition: int) -> bool:
    """Whether this cycle's stamp is older than its own query (an open transaction held the end)."""
    barrier_state = ctx.barrier_state
    return barrier_state.offsets_valid_as_of[partition] < barrier_state.previous_ends[partition][1]


@contextmanager
def _pipeline() -> Iterator[cycle.CycleContext]:
    tx_settings = settings(
        collection_interval_seconds=INTERVAL_SECONDS,
        offsets_catchup_timeout_seconds=CATCHUP_TIMEOUT_SECONDS,
        watermark_collection_deadline_seconds=WATERMARK_DEADLINE_SECONDS,
        max_pair_skew_seconds=MAX_PAIR_SKEW_SECONDS,
        allow_pair_skew_below_recommended=True,
    )
    with running_pipeline(tx_settings, bootstrap()) as ctx:
        yield ctx


def _wait_fresh(ctx: cycle.CycleContext, *keys: Key) -> cycle.CycleResult:
    return run_until(
        ctx, lambda r: all(_state(r, k) == KeyState.OK for k in keys), WAIT_TIMEOUT_SECONDS
    )


def _run_until_stale(ctx: cycle.CycleContext, hidden: Key, healthy: Key) -> None:
    """Cycle until `hidden` goes `stale`; `healthy` stays fresh and `hidden`'s commit hidden."""
    deadline = time.monotonic() + MAX_PAIR_SKEW_SECONDS + WAIT_TIMEOUT_SECONDS
    while True:
        result = cycle.run_cycle(ctx)
        assert _state(result, healthy) == KeyState.OK
        assert _cut(ctx, hidden) == 1, "a commit behind the open transaction became visible"
        if _state(result, hidden) == KeyState.STALE:
            return
        assert time.monotonic() < deadline, "keys behind the hung transaction never went stale"
        time.sleep(INTERVAL_SECONDS)


@pytest.mark.timeout(150)
def test_hung_transaction_makes_keys_stale_until_it_aborts(admin: AdminClient, topic: str) -> None:
    produce_records(topic, count=5)
    partitions = _offsets_partitions(admin)
    txn_group = unique("hung-txn")
    p = _coordinator_partition(txn_group, partitions)
    hidden = (_group_on("hung-plain", p, partitions), topic, 0)
    healthy = (_group_on("hung-other", p, partitions, same=False), topic, 0)
    _commit(hidden[0], topic, 1)
    _commit(healthy[0], topic, 1)
    txns = _OffsetTransactions(_offset_txn_producer(), _transaction_member(txn_group, topic))
    try:
        with _pipeline() as ctx:
            _wait_fresh(ctx, hidden, healthy)
            _assert_placement(ctx, hidden, p)
            last_fresh = ctx.barrier_state.offsets_valid_as_of[p]
            txns.begin()
            _commit(hidden[0], topic, 3)  # lands after the open transaction: hidden
            first = cycle.run_cycle(ctx)
            assert _state(first, hidden) == KeyState.OK, "stale before the view aged"
            _run_until_stale(ctx, hidden, healthy)
            # The view is frozen at the last query before the transaction opened.
            assert ctx.barrier_state.offsets_valid_as_of[p] == last_fresh
            assert time.monotonic() - last_fresh > MAX_PAIR_SKEW_SECONDS
            txns.abort_if_open()
            aborted_at = time.monotonic()
            _wait_fresh(ctx, hidden, healthy)
            assert time.monotonic() - aborted_at < RECOVERY_DEADLINE_SECONDS, "no recovery"
            assert _cut(ctx, hidden) == 3
    finally:
        txns.close()


def _short_transactions(
    txns: _OffsetTransactions, stop: threading.Event, errors: list[Exception]
) -> None:
    """Back-to-back transactions, each open for most of a cycle but closing before the next
    cycle's query, until stopped. Each must outlast a barrier phase, or it closes before the
    barrier evaluates the position and the stamp is fresh anyway."""
    try:
        while not stop.is_set():
            txns.begin()
            time.sleep(TRANSACTION_HOLD_SECONDS)
            txns.commit()
    except Exception as exc:  # reported by the test after the join
        errors.append(exc)
        with suppress(KafkaException):
            txns.abort_if_open()


def _stop_load(load: threading.Thread, stop: threading.Event) -> None:
    stop.set()
    if load.ident is not None:
        load.join(timeout=STOP_JOIN_TIMEOUT_SECONDS)
    # Closing the member under a running thread would race its use of it.
    assert not load.is_alive(), "the transaction thread did not stop"


@pytest.mark.timeout(150)
def test_overlapping_short_transactions_never_make_keys_stale(
    admin: AdminClient, topic: str
) -> None:
    produce_records(topic, count=5)
    partitions = _offsets_partitions(admin)
    txn_group = unique("short-txn")
    p = _coordinator_partition(txn_group, partitions)
    plain = (_group_on("short-plain", p, partitions), topic, 0)
    healthy = (_group_on("short-other", p, partitions, same=False), topic, 0)
    _commit(plain[0], topic, 1)
    _commit(healthy[0], topic, 1)
    txns = _OffsetTransactions(_offset_txn_producer(), _transaction_member(txn_group, topic))
    stop = threading.Event()
    errors: list[Exception] = []
    load = threading.Thread(target=_short_transactions, args=(txns, stop, errors))
    aged = 0
    try:
        with _pipeline() as ctx:
            _wait_fresh(ctx, plain, healthy)
            _assert_placement(ctx, plain, p)
            load.start()
            for _ in range(10):
                time.sleep(INTERVAL_SECONDS)
                result = cycle.run_cycle(ctx)
                assert _state(result, plain) == KeyState.OK
                assert _state(result, healthy) == KeyState.OK
                aged += _stamp_aged(ctx, p)
    finally:
        try:
            _stop_load(load, stop)
        finally:
            txns.close()
    assert errors == [], f"the transaction thread failed: {errors!r}"
    # Without a transaction open at some query, this test would prove nothing.
    assert aged >= 1
