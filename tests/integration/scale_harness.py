"""Shared scale-test machinery: seed synthetic group-partitions, drive the real pipeline.

Used by test_scale_benchmark.py (single-broker dev profiles) and envs/bench3 (the full matrix).
Takes bootstrap servers explicitly, so it never depends on which `conftest` is importable.
"""

from __future__ import annotations

import resource
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import CollectorRegistry, generate_latest

from backlog_drain_exporter import __main__ as main_module
from backlog_drain_exporter import cycle, metrics, offsets_stream
from backlog_drain_exporter.config import Settings, build_kafka_client_properties

PARTITIONS_PER_TOPIC = 50
MAX_PARTITIONS_PER_CREATE = 5000  # per CreateTopics request; 5,000 is known to be accepted
SEED_CHUNK_SIZE = 250
SEED_RETRY_ROUNDS = 10
# Topics created just before seeding can be unknown to the group coordinator for a moment
# (UNKNOWN_TOPIC_OR_PART per partition); back-to-back retries all failed the same way.
SEED_RETRY_BACKOFF_SECONDS = 1.0


@dataclass(frozen=True)
class SeededSet:
    """The seeded groups and each group's partitions (for re-committing as commit load)."""

    group_ids: list[str]
    target: Callable[[int], list[TopicPartition]]


def unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def settings(**overrides: object) -> Settings:
    """The configuration defaults (scale results are judged at defaults); TLS/host fields
    are placeholders because the pipeline is driven without its listeners."""
    values: dict[str, object] = {
        "cluster_name": "bench-cluster",
        "monitoring_group_id": unique("bench-monitor"),
        "collection_interval_seconds": 15,
        "offsets_catchup_timeout_seconds": 3,
        "watermark_request_timeout_ms": 3000,
        "watermark_collection_deadline_seconds": 7.5,
        "watermark_batch_size": 5000,
        "max_watermark_batches_in_flight": 8,
        "max_pair_skew_seconds": 30,
        "allow_pair_skew_below_recommended": False,
        "fail_closed": True,
        "snapshot_grace_seconds": 0,
        "max_drain_time_seconds": 2592000,
        "lag_age_fine_history_seconds": 3600,
        "lag_age_coarse_step_seconds": 900,
        "lag_age_max_history_seconds": 43200,
        "max_group_partitions": 50000,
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
        "metrics_tls_reload_interval_seconds": 60,
        "probe_host": "127.0.0.1",
        "probe_port": 8080,
        "log_level": "INFO",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


def alter_offsets_once(
    admin: AdminClient,
    items: list[tuple[int, str]],
    target: Callable[[int], list[TopicPartition]],
) -> list[int]:
    """Dispatch one `alter_consumer_group_offsets` call per `(original_index, group_id)` and
    drain the results. Returns the original indices that failed or never resolved, kept stable
    across retries so a retry re-targets the same group at the same partition. Futures only
    resolve once `admin.poll()` is serviced (undocumented librdkafka behaviour).
    """
    pending: dict[int, Future[ConsumerGroupTopicPartitions]] = {}
    for original_index, group_id in items:
        cgtp = ConsumerGroupTopicPartitions(group_id, target(original_index))
        (future,) = admin.alter_consumer_group_offsets([cgtp]).values()
        pending[original_index] = future
        admin.poll(0)
    failed = []
    deadline = time.monotonic() + 30.0
    while pending and time.monotonic() < deadline:
        admin.poll(0.1)
        for original_index in [k for k, f in pending.items() if f.done()]:
            future = pending.pop(original_index)
            if future.exception(timeout=0) is not None or partition_error(future.result()):
                failed.append(original_index)
    failed.extend(pending)
    return failed


def partition_error(result: ConsumerGroupTopicPartitions) -> bool:
    """A resolved future can still carry a per-partition commit error (e.g. a topic the group
    coordinator does not know yet); counting it as success silently seeded nothing."""
    return any(tp.error is not None for tp in result.topic_partitions)


def offsets_topic_end_total(bootstrap_servers: str) -> int:
    """Sum of `__consumer_offsets` end offsets: proves the seeding actually landed."""
    consumer = Consumer({"bootstrap.servers": bootstrap_servers, "group.id": unique("bench-probe")})
    try:
        partitions = (
            consumer.list_topics("__consumer_offsets", timeout=30)
            .topics["__consumer_offsets"]
            .partitions
        )
        return sum(
            consumer.get_watermark_offsets(
                TopicPartition("__consumer_offsets", p), timeout=30, cached=False
            )[1]
            for p in partitions
        )
    finally:
        consumer.close()


def seed_offsets(
    admin: AdminClient, group_ids: list[str], target: Callable[[int], list[TopicPartition]]
) -> None:
    """Seed every group's offsets in bounded chunks, retrying failures with backoff."""
    for start in range(0, len(group_ids), SEED_CHUNK_SIZE):
        chunk = group_ids[start : start + SEED_CHUNK_SIZE]

        def chunk_target(local_i: int, _start: int = start) -> list[TopicPartition]:
            return target(_start + local_i)

        remaining = list(range(len(chunk)))
        for _round in range(SEED_RETRY_ROUNDS):
            items = [(i, chunk[i]) for i in remaining]
            remaining = alter_offsets_once(admin, items, chunk_target)
            if not remaining:
                break
            if _round < SEED_RETRY_ROUNDS - 1:
                time.sleep(SEED_RETRY_BACKOFF_SECONDS)
        else:
            raise AssertionError(f"seeding never completed for {len(remaining)} groups")


@contextmanager
def seeded_group_partitions(
    admin: AdminClient,
    bootstrap_servers: str,
    prefix: str,
    group_partition_count: int,
    topic_partition_count: int,
    partitions_per_group: int = 1,
) -> Iterator[SeededSet]:
    """Seed `group_partition_count` synthetic, already-caught-up (offset 0) commits over
    `topic_partition_count` real topic-partitions (replication factor 1), each group owning
    `partitions_per_group` of them, without any real consumer group ever joining."""
    topic_count = -(-topic_partition_count // PARTITIONS_PER_TOPIC)
    topics = [f"{prefix}-topic-{i}" for i in range(topic_count)]
    # The KRaft controller rejects one CreateTopics request with too many partitions
    # (POLICY_VIOLATION "Excessively large number of partitions per request", seen at 25,000).
    per_request = MAX_PARTITIONS_PER_CREATE // PARTITIONS_PER_TOPIC
    for start in range(0, len(topics), per_request):
        futures = admin.create_topics(
            [
                NewTopic(t, num_partitions=PARTITIONS_PER_TOPIC, replication_factor=1)
                for t in topics[start : start + per_request]
            ]
        )
        for future in futures.values():
            future.result(60)

    def target(i: int) -> list[TopicPartition]:
        indices = [
            (i * partitions_per_group + j) % topic_partition_count
            for j in range(partitions_per_group)
        ]
        return [
            TopicPartition(topics[k // PARTITIONS_PER_TOPIC], k % PARTITIONS_PER_TOPIC, 0)
            for k in indices
        ]

    group_ids = [
        f"{prefix}-group-{i}" for i in range(group_partition_count // partitions_per_group)
    ]
    before = offsets_topic_end_total(bootstrap_servers)
    seed_offsets(admin, group_ids, target)
    written = offsets_topic_end_total(bootstrap_servers) - before
    # Lower-bound check (end offsets never shrink under compaction): fail here, with the cause,
    # rather than 90 s later as "condition not met". The
    # per-partition error check in `alter_offsets_once` is the primary guard.
    assert written >= group_partition_count, (
        f"seeding reported success but only {written} of {group_partition_count} commits landed"
    )
    # Deliberately not deleted afterward: a large delete-then-recreate right after tripped
    # Kafka's default `log.segment.delete.delay.ms` (60 s), starving the next attempt's
    # watermark queries for that whole window. Tearing the cluster down wipes it instead.
    yield SeededSet(group_ids, target)


@contextmanager
def running_pipeline(
    settings_: Settings, bootstrap_servers: str, **admin_overrides: Any
) -> Iterator[cycle.CycleContext]:
    """Mirror `serve()`'s wiring so `cycle.run_cycle` can be driven directly.
    `admin_overrides` add AdminClient properties (e.g. statistics) on top of the real ones."""
    consumer_properties, admin_properties = build_kafka_client_properties(
        {"KAFKA_BOOTSTRAP_SERVERS": bootstrap_servers, "KAFKA_CLIENT_ID": unique("bench-client")},
        settings_.monitoring_group_id,
    )
    consumer = offsets_stream.create_consumer(consumer_properties)
    admin = AdminClient({**admin_properties, **admin_overrides})
    ctx = main_module.build_context(settings_, consumer, admin)
    main_module.assign_partitions(ctx)
    poll_stop = threading.Event()
    poll_thread = threading.Thread(
        target=offsets_stream.run,
        args=(
            offsets_stream.PollContext(consumer, ctx.state, ctx.applied_position, settings_),
            poll_stop,
        ),
        kwargs={"poll_timeout": 1.0},
    )
    poll_thread.start()
    try:
        yield ctx
    finally:
        poll_stop.set()
        poll_thread.join(timeout=10.0)
        consumer.close()


def peak_rss_mb() -> float:
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw / (1024 * 1024) if sys.platform == "darwin" else raw / 1024


def scrape_duration_seconds(ctx: cycle.CycleContext, publisher: cycle.Publisher) -> float:
    registry = CollectorRegistry()
    registry.register(
        metrics.BusinessCollector(
            publisher,
            ctx.settings.cluster_name,
            diagnostic_metrics_enabled=ctx.settings.diagnostic_metrics_enabled,
        )
    )
    registry.register(metrics.HealthCollector(ctx, publisher, main_module.ExporterHealth()))
    started = time.monotonic()
    generate_latest(registry)
    return time.monotonic() - started


def run_until(
    ctx: cycle.CycleContext, predicate: Callable[[cycle.CycleResult], bool], timeout_s: float
) -> cycle.CycleResult:
    deadline = time.monotonic() + timeout_s
    result = cycle.run_cycle(ctx)
    while not predicate(result):
        if time.monotonic() >= deadline:
            raise AssertionError("condition not met before timeout")
        time.sleep(1.0)
        result = cycle.run_cycle(ctx)
    return result
