"""Cycle-engine behaviour end to end against a real cluster.

Multiple groups/topics with slow, stopped, caught-up, and fast consumers; a stopped
consumer's lag age growing every cycle beyond `MAX_PAIR_SKEW_SECONDS`; a restart replaying from
the beginning into a fresh warmup and then growing "at least" values; and fail-closed/grace-mode
behaviour on complete failure.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from itertools import pairwise

import pytest
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from conftest import bootstrap, unique

from kafka_lag_age_exporter import __main__ as main_module
from kafka_lag_age_exporter import cycle, offsets_stream
from kafka_lag_age_exporter.config import Settings, build_kafka_client_properties
from kafka_lag_age_exporter.engine import KeyState

pytestmark = pytest.mark.integration

STOP_JOIN_TIMEOUT_SECONDS = 10.0
CYCLE_WAIT_TIMEOUT_SECONDS = 30.0


def _settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "cluster_name": "test-cluster",
        "monitoring_group_id": unique("engine-monitor"),
        "collection_interval_seconds": 10,
        "offsets_catchup_timeout_seconds": 5,
        "watermark_request_timeout_ms": 3000,
        "watermark_collection_deadline_seconds": 7.5,
        "watermark_batch_size": 5000,
        "max_watermark_batches_in_flight": 4,
        "max_pair_skew_seconds": 20,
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
        "metrics_tls_reload_interval_seconds": 60,
        "probe_host": "127.0.0.1",
        "probe_port": 8080,
        "log_level": "INFO",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


@contextmanager
def _topics(admin: AdminClient, count: int) -> Iterator[list[str]]:
    """`count` fresh single-partition topics, deleted on exit."""
    names = [unique("engine-topic") for _ in range(count)]
    futures = admin.create_topics(
        [NewTopic(name, num_partitions=1, replication_factor=1) for name in names]
    )
    for future in futures.values():
        future.result(30)
    try:
        yield names
    finally:
        admin.delete_topics(names)


@contextmanager
def _running_cycles(settings: Settings) -> Iterator[cycle.CycleContext]:
    """Build a real consumer/admin pair and drive the poll loop, mirroring `serve()`'s wiring
    so `cycle.run_cycle` can be called directly from the test at chosen moments."""
    consumer_properties, admin_properties = build_kafka_client_properties(
        {"KAFKA_BOOTSTRAP_SERVERS": bootstrap()}, settings.monitoring_group_id
    )
    consumer = offsets_stream.create_consumer(consumer_properties)
    admin = AdminClient(dict(admin_properties))
    ctx = main_module.build_context(settings, consumer, admin)
    main_module.assign_partitions(ctx)
    poll_stop = threading.Event()
    poll_thread = threading.Thread(
        target=offsets_stream.run,
        args=(
            offsets_stream.PollContext(consumer, ctx.state, ctx.applied_position, settings),
            poll_stop,
        ),
        kwargs={"poll_timeout": 1.0},
    )
    poll_thread.start()
    try:
        yield ctx
    finally:
        poll_stop.set()
        poll_thread.join(timeout=STOP_JOIN_TIMEOUT_SECONDS)
        consumer.close()


def _run_cycle_until(
    ctx: cycle.CycleContext,
    predicate: Callable[[cycle.CycleResult], bool],
    timeout_s: float = CYCLE_WAIT_TIMEOUT_SECONDS,
    poll_interval: float = 1.0,
) -> cycle.CycleResult:
    deadline = time.monotonic() + timeout_s
    result = cycle.run_cycle(ctx)
    while not predicate(result):
        if time.monotonic() >= deadline:
            raise AssertionError("cycle condition not met before timeout")
        time.sleep(poll_interval)
        result = cycle.run_cycle(ctx)
    return result


@dataclass
class GroupDriver:
    """A real consumer group whose committed offset the test advances at will."""

    consumer: Consumer
    group_id: str
    consumed: int = field(default=0)

    def advance(self, count: int, timeout_s: float = 30.0) -> None:
        """Consume and commit exactly `count` further records (a no-op commit if `count == 0`)."""
        if count == 0:
            return
        target = self.consumed + count
        deadline = time.monotonic() + timeout_s
        while self.consumed < target:
            message = self.consumer.poll(1.0)
            if message is not None and message.error() is None:
                self.consumed += 1
            elif time.monotonic() >= deadline:
                raise AssertionError(f"group didn't consume {count} records in time")
        self.consumer.commit(asynchronous=False)


def _group_driver(topic: str, prefix: str) -> GroupDriver:
    group_id = unique(prefix)
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap(),
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    return GroupDriver(consumer=consumer, group_id=group_id)


def _produce(producer: Producer, topic: str, count: int) -> None:
    for i in range(count):
        producer.produce(topic, key=f"k{i}".encode(), value=f"v{i}".encode())
    assert producer.flush(30) == 0, "producer failed to flush input records"


def _break_watermark_connectivity(ctx: cycle.CycleContext) -> None:
    """Simulate a broker-down complete failure by pointing `ctx`'s `AdminClient` at an
    unreachable address. Deleting the topic instead is not equivalent: the broker's group
    coordinator tombstones that group's committed offset for the deleted topic (the
    separate "group offsets deleted" case), removing the key rather than failing its watermark.
    """
    ctx.admin = AdminClient({"bootstrap.servers": "127.0.0.1:1", "socket.timeout.ms": 1000})


@dataclass
class _SpeedGroups:
    topic_a: str
    topic_b: str
    fast: GroupDriver
    stopped: GroupDriver
    slow: GroupDriver
    caught_up: GroupDriver


@dataclass
class _SpeedScenario:
    result: cycle.CycleResult
    backlog_history: dict[str, list[int]]
    stopped_ages: list[float]


def _drive_speed_scenario(
    ctx: cycle.CycleContext, producer: Producer, settings: Settings, groups: _SpeedGroups
) -> _SpeedScenario:
    """Run 8 rounds (~80 s) of production and per-group consumption, recording each round's
    fast/stopped backlog so trend assertions don't depend on a single snapshot."""
    backlog_history: dict[str, list[int]] = {"fast": [], "stopped": []}
    stopped_ages: list[float] = []
    result = None
    produced_a = 0
    for round_ in range(8):
        _produce(producer, groups.topic_a, 20)
        _produce(producer, groups.topic_b, 20)
        produced_a += 20
        if round_ == 0:
            groups.stopped.advance(10)
        if round_ >= 2:
            groups.fast.advance(min(30, produced_a - groups.fast.consumed))
        groups.slow.advance(5)
        groups.caught_up.advance(20)

        result = cycle.run_cycle(ctx)
        keys = result.business.keys
        fast_key = keys.get((groups.fast.group_id, groups.topic_a, 0))
        stopped_key = keys.get((groups.stopped.group_id, groups.topic_a, 0))
        if fast_key is not None and fast_key.raw_backlog is not None:
            backlog_history["fast"].append(fast_key.raw_backlog)
        if stopped_key is not None and stopped_key.raw_backlog is not None:
            backlog_history["stopped"].append(stopped_key.raw_backlog)
        if stopped_key is not None and stopped_key.lag_age_seconds is not None:
            stopped_ages.append(stopped_key.lag_age_seconds)

        if round_ < 7:
            time.sleep(settings.collection_interval_seconds)

    assert result is not None
    return _SpeedScenario(result, backlog_history, stopped_ages)


def _assert_stopped_grows(
    scenario: _SpeedScenario, settings: Settings, groups: _SpeedGroups
) -> None:
    """A stopped consumer's backlog only grows and its lag age rises every cycle; it fell behind
    before the first observation, so its value is "at least" that old, never `stale`."""
    key = scenario.result.business.keys[(groups.stopped.group_id, groups.topic_a, 0)]
    assert key.state == KeyState.OK
    assert key.raw_backlog is not None and key.raw_backlog > 0
    assert key.capped is True
    backlog = scenario.backlog_history["stopped"]
    assert len(backlog) >= 2 and backlog == sorted(backlog)
    ages = scenario.stopped_ages
    assert len(ages) >= 6
    assert all(b > a for a, b in pairwise(ages)), ages
    assert ages[-1] > settings.max_pair_skew_seconds
    aggregate = scenario.result.business.topics[(groups.stopped.group_id, groups.topic_a)]
    assert (aggregate.lag_age_seconds, aggregate.lag_age_capped) == (key.lag_age_seconds, True)


@pytest.mark.timeout(180)
def test_consumer_speeds_and_pair_skew(admin: AdminClient) -> None:
    """Fast, slow, caught-up, and stopped consumers across two topics; the stopped consumer's
    lag age grows every cycle, never `stale`, well beyond `MAX_PAIR_SKEW_SECONDS`, and its
    topic's aggregate is at least as old as that partition."""
    with _topics(admin, 2) as (topic_a, topic_b):
        producer = Producer({"bootstrap.servers": bootstrap()})
        fast = _group_driver(topic_a, "fast")
        stopped = _group_driver(topic_a, "stopped")
        slow = _group_driver(topic_b, "slow")
        caught_up = _group_driver(topic_b, "caught-up")
        try:
            settings = _settings(collection_interval_seconds=10, max_pair_skew_seconds=20)
            groups = _SpeedGroups(topic_a, topic_b, fast, stopped, slow, caught_up)
            with _running_cycles(settings) as ctx:
                scenario = _drive_speed_scenario(ctx, producer, settings, groups)
                backlog_history = scenario.backlog_history
                keys = scenario.result.business.keys
                slow_key = keys[(slow.group_id, topic_b, 0)]
                caught_up_key = keys[(caught_up.group_id, topic_b, 0)]
                fast_key = keys[(fast.group_id, topic_a, 0)]
                stopped_key = keys[(stopped.group_id, topic_a, 0)]

                assert caught_up_key.raw_backlog == 0
                assert caught_up_key.lag_age_seconds == 0.0

                assert slow_key.raw_backlog is not None and slow_key.raw_backlog > 0
                assert slow_key.lag_age_seconds is not None and slow_key.lag_age_seconds > 0

                # A fast consumer catches up on backlog it was already behind on.
                assert len(backlog_history["fast"]) >= 2
                assert backlog_history["fast"][-1] < backlog_history["fast"][0]

                _assert_stopped_grows(scenario, settings, groups)
                assert fast_key.lag_age_seconds is not None
                assert stopped_key.lag_age_seconds is not None
                assert fast_key.lag_age_seconds < stopped_key.lag_age_seconds
        finally:
            for driver in (fast, stopped, slow, caught_up):
                driver.consumer.close()


@pytest.mark.timeout(180)
def test_restart_replays_from_the_beginning_into_warmup(admin: AdminClient) -> None:
    """A restart loses the in-memory watermark history but not the replayed position: the same
    backlog is known immediately, the first cycle is `warmup`, and the next reads an "at least"
    value that grows from the restart."""
    with _topics(admin, 1) as (topic,):
        producer = Producer({"bootstrap.servers": bootstrap()})
        driver = _group_driver(topic, "restart")
        try:
            _produce(producer, topic, 20)
            driver.advance(20)
            settings = _settings(collection_interval_seconds=10, max_pair_skew_seconds=20)

            with _running_cycles(settings) as ctx1:
                result = None
                for _round in range(7):
                    _produce(producer, topic, 5)
                    driver.advance(5)
                    result = cycle.run_cycle(ctx1)
                    time.sleep(settings.collection_interval_seconds)
                # One more record left deliberately uncommitted, so a nonzero backlog survives
                # the restart below (backlog == 0 would stay 0 regardless of warmup/ok, masking
                # the point of this test: that warmup, not the backlog itself, resets).
                _produce(producer, topic, 1)
                result = cycle.run_cycle(ctx1)
                assert result is not None
                pre_restart_key = result.business.keys[(driver.group_id, topic, 0)]
                assert pre_restart_key.state == KeyState.OK
                assert pre_restart_key.raw_backlog == 1

            # Simulate the process restarting: a brand-new context and consumer, no persisted
            # state; the application group's own consumer/offsets are untouched.
            restart_settings = _settings(
                collection_interval_seconds=settings.collection_interval_seconds,
                max_pair_skew_seconds=settings.max_pair_skew_seconds,
            )
            with _running_cycles(restart_settings) as ctx2:
                publisher = main_module.build_publisher(restart_settings)
                result2 = _run_cycle_until(
                    ctx2,
                    lambda r: (
                        (driver.group_id, topic, 0) in r.business.keys
                        and r.business.keys[(driver.group_id, topic, 0)].raw_backlog is not None
                    ),
                )
                publisher.publish(result2)
                post_restart_key = result2.business.keys[(driver.group_id, topic, 0)]

                # Replay recovers the same position (backlog) right away...
                assert post_restart_key.raw_backlog == pre_restart_key.raw_backlog
                # ...but the history is gone: warmup on the first observation...
                assert post_restart_key.state == KeyState.WARMUP
                assert post_restart_key.lag_age_seconds is None
                # Readiness does not depend on any one key's business state.
                assert publisher.is_ready(time.monotonic())

                # ...then a lower bound that grows from the restart.
                time.sleep(settings.collection_interval_seconds)
                next_key = cycle.run_cycle(ctx2).business.keys[(driver.group_id, topic, 0)]
                assert next_key.state == KeyState.OK
                assert next_key.capped is True
                assert next_key.lag_age_seconds is not None and next_key.lag_age_seconds > 0
        finally:
            driver.consumer.close()


def _recreate_topic(admin: AdminClient, topic: str, timeout_s: float = 120.0) -> None:
    """Create `topic` again once the broker has finished deleting it."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[
                topic
            ].result(30)
            return
        except KafkaException as error:
            # The broker reports a topic still being deleted as already existing.
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)


@pytest.mark.timeout(300)
def test_a_recreated_topic_starts_a_new_history(admin: AdminClient) -> None:
    """Deleting a topic removes its groups' committed offsets, so the key and its watermark
    history go; once the topic is recreated and the group commits again, a fresh history starts
    and the caught-up group reads 0."""
    topic = unique("recreated")
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(30)
    producer = Producer({"bootstrap.servers": bootstrap()})
    driver = _group_driver(topic, "recreated")
    key = (driver.group_id, topic, 0)
    try:
        _produce(producer, topic, 20)
        driver.advance(20)
        settings = _settings(collection_interval_seconds=10, max_pair_skew_seconds=20)
        with _running_cycles(settings) as ctx:
            _run_cycle_until(ctx, lambda r: key in r.business.keys)
            first = ctx.state.watermark_history(topic, 0)
            assert first is not None

            driver.consumer.close()
            admin.delete_topics([topic])[topic].result(30)
            _run_cycle_until(ctx, lambda r: key not in r.business.keys, timeout_s=120)
            assert ctx.state.watermark_history(topic, 0) is None

            _recreate_topic(admin, topic)
            _produce(producer, topic, 5)
            driver = GroupDriver(  # the same group, whose offsets the deletion removed
                consumer=Consumer(
                    {
                        "bootstrap.servers": bootstrap(),
                        "group.id": key[0],
                        "auto.offset.reset": "earliest",
                        "enable.auto.commit": False,
                    }
                ),
                group_id=key[0],
            )
            driver.consumer.subscribe([topic])
            driver.advance(5)

            result = _run_cycle_until(
                ctx,
                lambda r: key in r.business.keys and r.business.keys[key].raw_backlog is not None,
                timeout_s=120,
            )
            again = ctx.state.watermark_history(topic, 0)
            assert again is not None and again is not first
            assert again.started_at > first.started_at
            assert again.watermarks[-1] == 5
            assert result.business.keys[key].state == KeyState.OK
            assert (
                result.business.keys[key].raw_backlog,
                result.business.keys[key].lag_age_seconds,
            ) == (0, 0.0)
    finally:
        with suppress(RuntimeError):  # already closed if the test failed mid-recreate
            driver.consumer.close()
        admin.delete_topics([topic])


@pytest.mark.timeout(90)
def test_complete_failure_is_fail_closed(admin: AdminClient) -> None:
    """A watermark failure on every monitored topic is a complete failure; fail-closed mode
    omits business values immediately while health/state stay diagnostic-only."""
    with _topics(admin, 1) as (topic,):
        producer = Producer({"bootstrap.servers": bootstrap()})
        driver = _group_driver(topic, "fail-closed")
        try:
            _produce(producer, topic, 5)
            driver.advance(5)
            settings = _settings(fail_closed=True, snapshot_grace_seconds=0)

            with _running_cycles(settings) as ctx:
                publisher = main_module.build_publisher(settings)
                key = (driver.group_id, topic, 0)
                result = _run_cycle_until(
                    ctx,
                    lambda r: key in r.business.keys and r.business.keys[key].raw_backlog == 0,
                )
                publisher.publish(result)
                assert result.outcome is not cycle.CycleOutcome.FAILURE
                assert publisher.business_metrics_available
                assert publisher.business is not None
                assert publisher.business.keys[key].raw_backlog == 0

                _break_watermark_connectivity(ctx)
                failure_result = _run_cycle_until(
                    ctx, lambda r: r.outcome is cycle.CycleOutcome.FAILURE
                )
                publisher.publish(failure_result)

                assert not publisher.business_metrics_available
                assert not publisher.business_metrics_stale
                assert publisher.business is not None
                assert all(r.raw_backlog is None for r in publisher.business.keys.values())
        finally:
            driver.consumer.close()


@pytest.mark.timeout(120)
def test_grace_mode_serves_stale_snapshot_within_grace_period(admin: AdminClient) -> None:
    """Grace mode keeps serving the last successful snapshot as stale until
    `SNAPSHOT_GRACE_SECONDS` elapses, then falls back to fail-closed."""
    grace_seconds = 6.0
    with _topics(admin, 1) as (topic,):
        producer = Producer({"bootstrap.servers": bootstrap()})
        driver = _group_driver(topic, "grace")
        try:
            _produce(producer, topic, 5)
            driver.advance(5)
            settings = _settings(fail_closed=False, snapshot_grace_seconds=grace_seconds)

            with _running_cycles(settings) as ctx:
                publisher = main_module.build_publisher(settings)
                key = (driver.group_id, topic, 0)
                result = _run_cycle_until(
                    ctx,
                    lambda r: key in r.business.keys and r.business.keys[key].raw_backlog == 0,
                )
                publisher.publish(result)
                assert publisher.business_metrics_available
                assert not publisher.business_metrics_stale

                _break_watermark_connectivity(ctx)
                failure_result = _run_cycle_until(
                    ctx, lambda r: r.outcome is cycle.CycleOutcome.FAILURE
                )
                publisher.publish(failure_result)

                # Still within the grace window: the old snapshot is served, marked stale.
                assert publisher.business_metrics_stale
                assert publisher.business is not None
                assert publisher.business.keys[key].raw_backlog == 0

                time.sleep(grace_seconds + 1.0)
                expired_result = _run_cycle_until(
                    ctx, lambda r: r.outcome is cycle.CycleOutcome.FAILURE
                )
                publisher.publish(expired_result)

                # Grace period exhausted: behaves as fail-closed.
                assert not publisher.business_metrics_stale
                assert not publisher.business_metrics_available
        finally:
            driver.consumer.close()
