"""Catch-up barrier integration tests against a real cluster.

A `__consumer_offsets` partition ending in a transaction control marker still
passes the barrier; an open transaction does not block it; under continuous offset commits every
partition passes within the default budget.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from conftest import (
    begin_open_transaction,
    bootstrap,
    produce_records,
    send_offsets_to_transaction,
    unique,
)

from backlog_drain_exporter import barrier, offsets_stream
from backlog_drain_exporter.config import Settings, build_kafka_client_properties

pytestmark = pytest.mark.integration

WAIT_TIMEOUT_SECONDS = 30.0
BARRIER_TIMEOUT_SECONDS = 5.0
STOP_JOIN_TIMEOUT_SECONDS = 10.0


def _settings(monitoring_group_id: str) -> Settings:
    return Settings(
        cluster_name="test-cluster",
        monitoring_group_id=monitoring_group_id,
        collection_interval_seconds=15,
        offsets_catchup_timeout_seconds=3,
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
        metrics_port=9443,
        metrics_tls_cert_file="cert.pem",
        metrics_tls_key_file="key.pem",
        metrics_client_ca_file="ca.pem",
        metrics_tls_reload_interval_seconds=60,
        probe_host="127.0.0.1",
        probe_port=8080,
        log_level="INFO",
    )


@dataclass(frozen=True)
class _Stream:
    ctx: offsets_stream.PollContext
    admin: AdminClient


@contextmanager
def _running_stream() -> Iterator[_Stream]:
    """Build the real `-offsets` consumer, drive it with `offsets_stream.run` on its own thread,
    and pair it with the `-watermarks` AdminClient the barrier queries, so this proves the
    AdminClient's LSOs and the poll loop's `applied_position` agree for real.
    """
    monitor_group = unique("barrier-monitor")
    consumer_properties, admin_properties = build_kafka_client_properties(
        {"KAFKA_BOOTSTRAP_SERVERS": bootstrap()}, monitor_group
    )
    consumer = offsets_stream.create_consumer(consumer_properties)
    applied_position = offsets_stream.assign_all_partitions(consumer, timeout=30)
    ctx = offsets_stream.PollContext(
        consumer=consumer,
        state=offsets_stream.StreamState(),
        applied_position=applied_position,
        settings=_settings(monitor_group),
    )
    stop = threading.Event()
    thread = threading.Thread(
        target=offsets_stream.run, args=(ctx, stop), kwargs={"poll_timeout": 1.0}
    )
    thread.start()
    try:
        yield _Stream(ctx, AdminClient(dict(admin_properties)))
    finally:
        stop.set()
        thread.join(timeout=STOP_JOIN_TIMEOUT_SECONDS)
        consumer.close()


def _wait_for(
    ctx: offsets_stream.PollContext,
    predicate: Callable[[], bool],
    timeout_s: float = WAIT_TIMEOUT_SECONDS,
) -> None:
    """Block on the state condition the poll loop notifies after every applied batch."""
    with ctx.state.condition:
        if not ctx.state.condition.wait_for(predicate, timeout=timeout_s):
            raise AssertionError("timed out waiting for the barrier integration condition")


def test_barrier_passes_after_transaction_control_marker(topic: str) -> None:
    produce_records(topic, count=3)
    group = send_offsets_to_transaction(topic, abort=False)

    with _running_stream() as stream:
        ctx = stream.ctx
        _wait_for(ctx, lambda: ctx.state.get(group, topic, 0) is not None)

        result = barrier.run_barrier(
            stream.admin,
            ctx.state,
            ctx.applied_position,
            barrier.BarrierState(),
            timeout_seconds=BARRIER_TIMEOUT_SECONDS,
        )

        assert result.timed_out_partitions == frozenset()
        with ctx.state.condition:
            key_state = ctx.state.get(group, topic, 0)
        assert key_state is not None
        assert key_state.samples[-1][0] == 1


def test_open_transaction_does_not_block_barrier(topic: str) -> None:
    produce_records(topic, count=3)

    with _running_stream() as stream:
        ctx = stream.ctx
        _, open_producer = begin_open_transaction(topic)
        try:
            result = barrier.run_barrier(
                stream.admin,
                ctx.state,
                ctx.applied_position,
                barrier.BarrierState(),
                timeout_seconds=BARRIER_TIMEOUT_SECONDS,
            )
            # A blocked barrier would time out waiting for the open transaction's uncommitted
            # commit record, since it never resolves within the budget.
            assert result.timed_out_partitions == frozenset()
            assert result.bootstrap_complete
        finally:
            open_producer.abort_transaction()


def _commit_continuously(topic: str, stop: threading.Event) -> None:
    """Commit offsets for many groups (spread over many coordinator partitions) until stopped.

    Test-only load: these are separate client consumers; the exporter itself never commits.
    """
    committers = [
        Consumer({"bootstrap.servers": bootstrap(), "group.id": unique("barrier-load")})
        for _ in range(20)
    ]
    offset = 0
    try:
        while not stop.is_set():
            offset += 1
            for committer in committers:
                committer.commit(offsets=[TopicPartition(topic, 0, offset)], asynchronous=False)
    finally:
        for committer in committers:
            committer.close()


def test_every_partition_passes_under_continuous_commits(topic: str) -> None:
    """Regression: barrier queries through the `-offsets` consumer queued behind its long-poll
    Fetch, overran the 3 s budget, and starved the same tail partitions every cycle, so
    bootstrap never completed under steady commit traffic."""
    produce_records(topic, count=3)
    stop = threading.Event()
    load = threading.Thread(target=_commit_continuously, args=(topic, stop))
    load.start()
    try:
        with _running_stream() as stream:
            barrier_state = barrier.BarrierState()
            for _ in range(3):
                result = barrier.run_barrier(
                    stream.admin,
                    stream.ctx.state,
                    stream.ctx.applied_position,
                    barrier_state,
                    timeout_seconds=3.0,  # the default
                )
                assert result.timed_out_partitions == frozenset()
            assert result.bootstrap_complete
            assert barrier_state.last_partitions_fresh == len(stream.ctx.applied_position)
    finally:
        stop.set()
        load.join(timeout=STOP_JOIN_TIMEOUT_SECONDS)
