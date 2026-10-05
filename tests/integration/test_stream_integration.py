"""Monitoring-consumer stream integration tests against a real cluster.

Replay from the beginning, an aborted `sendOffsetsToTransaction` commit is
never applied, a tombstone deletes the key, and KIP-848 group commits are applied.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager

import pytest
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient
from conftest import (
    bootstrap,
    commit_offset,
    produce_records,
    profile,
    send_offsets_to_transaction,
    unique,
)

from backlog_drain_exporter import offsets_stream
from backlog_drain_exporter.config import Settings, build_kafka_client_properties

pytestmark = pytest.mark.integration

WAIT_TIMEOUT_SECONDS = 30.0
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


@contextmanager
def _running_stream() -> Iterator[offsets_stream.PollContext]:
    """Build a real monitoring consumer and drive it with `offsets_stream.run` on its own thread.

    Exercises the production entry point rather than reimplementing its poll loop.
    """
    monitor_group = unique("stream-monitor")
    consumer_properties, _ = build_kafka_client_properties(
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
        yield ctx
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
            raise AssertionError("timed out waiting for the stream integration condition")


def _wait_until_caught_up(
    ctx: offsets_stream.PollContext, timeout_s: float = WAIT_TIMEOUT_SECONDS
) -> None:
    """Wait until every assigned `__consumer_offsets` partition has been read to its current end.

    Proves the loop has read past a given point in the log regardless of which partition a
    particular group id happened to hash onto.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        high_watermarks = {
            partition: ctx.consumer.get_watermark_offsets(
                TopicPartition(offsets_stream.OFFSETS_TOPIC, partition), timeout=5.0, cached=False
            )[1]
            for partition in ctx.applied_position
        }
        with ctx.state.condition:
            if all(ctx.applied_position[p] >= high_watermarks[p] for p in high_watermarks):
                return
        if time.monotonic() >= deadline:
            raise AssertionError("timed out waiting for the stream to catch up")
        time.sleep(0.5)


def test_replay_from_the_beginning(topic: str) -> None:
    produce_records(topic, count=3)
    group = commit_offset(topic, prefix="stream-classic")

    with _running_stream() as ctx:
        _wait_for(ctx, lambda: ctx.state.get(group, topic, 0) is not None)
        with ctx.state.condition:
            recorded = ctx.state.get(group, topic, 0)
    assert recorded is not None
    assert recorded.latest_committed_offset == 1


def test_aborted_transaction_commit_is_never_applied(topic: str) -> None:
    produce_records(topic, count=3)
    with _running_stream() as ctx:
        aborted_group = send_offsets_to_transaction(topic, abort=True)
        _wait_until_caught_up(ctx)
        with ctx.state.condition:
            assert ctx.state.get(aborted_group, topic, 0) is None


def test_tombstone_deletes_the_key(admin: AdminClient, topic: str) -> None:
    produce_records(topic, count=3)
    group = commit_offset(topic, prefix="stream-classic")

    with _running_stream() as ctx:
        _wait_for(ctx, lambda: ctx.state.get(group, topic, 0) is not None)

        futures = admin.delete_consumer_groups([group])
        for future in futures.values():
            future.result(30)

        _wait_for(ctx, lambda: ctx.state.get(group, topic, 0) is None)


def test_kip848_group_commit_is_applied(topic: str) -> None:
    if profile() == "cp79":
        pytest.skip("KIP-848 consumer-protocol groups are not supported on cp79")
    produce_records(topic, count=3)

    with _running_stream() as ctx:
        group = commit_offset(topic, prefix="stream-kip848", group_protocol="consumer")
        _wait_for(ctx, lambda: ctx.state.get(group, topic, 0) is not None)
        with ctx.state.condition:
            recorded = ctx.state.get(group, topic, 0)
    assert recorded is not None
    assert recorded.latest_committed_offset == 1
