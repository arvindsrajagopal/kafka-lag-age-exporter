"""Unit tests for cycle orchestration: outcome, snapshot, fail-closed/grace, scheduler."""

from __future__ import annotations

import json
import logging
import threading
from concurrent.futures import Future
from itertools import pairwise
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException
from conftest import BarrierAdmin
from cycle_fakes import (
    FakeAdminClient,
    FakeBarrierConsumer,
    bootstrapped_ctx,
    cycle_settings,
    err_future,
    make_ctx,
    ok_future,
)

from kafka_lag_age_exporter import cycle
from kafka_lag_age_exporter.clock import ClockReading
from kafka_lag_age_exporter.engine import KeyState
from kafka_lag_age_exporter.log import JsonFormatter
from kafka_lag_age_exporter.state import StreamState


def _prior_cut(state: StreamState, group: str, topic: str, partition: int) -> None:
    """Give a key the cut an earlier cycle would have taken, through the real cut."""
    key_state = state.get(group, topic, partition)
    assert key_state is not None
    state.cut_partition(key_state.coordinator_partition)


def test_empty_monitored_set_is_a_successful_ready_cycle() -> None:
    state = StreamState(max_group_partitions=10)
    ctx = bootstrapped_ctx(FakeBarrierConsumer({0: (0, 0)}), FakeAdminClient({}), state, {0: 0})

    result = cycle.run_cycle(ctx)

    assert result.outcome is cycle.CycleOutcome.SUCCESS
    assert result.business.keys == {}
    assert result.bootstrap_complete is True


def test_barrier_timeout_marks_only_its_keys_stale_others_unaffected() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g1", "t", 0, offset=5, coordinator_partition=0)
    _prior_cut(state, "g1", "t", 0)
    state.apply_commit("g2", "t", 1, offset=5, coordinator_partition=1)
    _prior_cut(state, "g2", "t", 1)
    _prior_cut(state, "g2", "t", 1)

    consumer = FakeBarrierConsumer({0: (0, 10), 1: (0, 5)}, failures={0})
    admin = FakeAdminClient({("t", 0): ok_future(10), ("t", 1): ok_future(5)})
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 0, 1: 5})

    result = cycle.run_cycle(ctx)

    assert result.outcome is cycle.CycleOutcome.PARTIAL
    assert result.business.keys[("g1", "t", 0)].state == KeyState.STALE
    assert result.business.keys[("g2", "t", 1)].state != KeyState.STALE
    assert ctx.cycle_state.collection_errors_total["offset_stream"] == 1


def test_watermark_failure_marks_only_dependent_key_unavailable() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g1", "t1", 0, offset=5, coordinator_partition=0)
    _prior_cut(state, "g1", "t1", 0)
    state.apply_commit("g2", "t2", 0, offset=5, coordinator_partition=0)
    _prior_cut(state, "g2", "t2", 0)

    consumer = FakeBarrierConsumer({0: (0, 10)})
    admin = FakeAdminClient(
        {
            ("t1", 0): err_future(KafkaException(KafkaError(KafkaError._TRANSPORT))),
            ("t2", 0): ok_future(5),
        }
    )
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 10})

    result = cycle.run_cycle(ctx)

    assert result.outcome is cycle.CycleOutcome.PARTIAL
    assert result.business.keys[("g1", "t1", 0)].state == KeyState.UNAVAILABLE
    assert result.business.keys[("g2", "t2", 0)].raw_backlog == 0


def test_complete_failure_when_barrier_fails_every_partition() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    consumer = FakeBarrierConsumer({}, failures={0})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 0})

    result = cycle.run_cycle(ctx)

    assert result.outcome is cycle.CycleOutcome.FAILURE


def test_complete_failure_when_every_watermark_fails() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    _prior_cut(state, "g", "t", 0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    admin = FakeAdminClient(
        {("t", 0): err_future(KafkaException(KafkaError(KafkaError._TRANSPORT)))}
    )
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 10})

    result = cycle.run_cycle(ctx)

    assert result.outcome is cycle.CycleOutcome.FAILURE


def test_run_cycle_computes_monitored_counts_from_its_own_locked_scan() -> None:
    """These three counts are computed once here (reusing the scan `run_cycle` already
    takes under `state.condition`), not re-scanned by the metrics collector on every scrape."""
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g1", "t1", 0, offset=5, coordinator_partition=0)
    state.apply_commit("g1", "t2", 0, offset=5, coordinator_partition=0)
    state.apply_commit("g2", "t1", 1, offset=5, coordinator_partition=1)

    consumer = FakeBarrierConsumer({0: (0, 5), 1: (0, 5)})
    admin = FakeAdminClient(
        {("t1", 0): ok_future(5), ("t2", 0): ok_future(5), ("t1", 1): ok_future(5)}
    )
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 0, 1: 0})

    cycle.run_cycle(ctx)

    assert ctx.cycle_state.groups_monitored == 2
    assert ctx.cycle_state.group_partitions_monitored == 3
    assert ctx.cycle_state.topic_partitions_monitored == 3


def test_unhandled_exception_is_a_complete_failure() -> None:
    """With no known keys; known keys become `stale` (test_cycle_resets.py)."""
    state = StreamState(max_group_partitions=10)
    consumer = FakeBarrierConsumer({}, raises=ValueError("unexpected"))
    ctx = make_ctx(consumer, FakeAdminClient({}), state, {0: 0})

    result = cycle.run_cycle(ctx)

    assert result.outcome is cycle.CycleOutcome.FAILURE
    assert result.business.keys == {}


def test_unhandled_exception_resets_the_cycle_scoped_health_fields() -> None:
    """Empty-values rule: a failed cycle must not keep exporting an earlier successful
    cycle's `max_pair_skew_seconds` or either age."""
    state = StreamState(max_group_partitions=10)
    consumer = FakeBarrierConsumer({}, raises=ValueError("unexpected"))
    ctx = make_ctx(consumer, FakeAdminClient({}), state, {0: 0})
    ctx.cycle_state.max_pair_skew_seconds = 12.0
    ctx.cycle_state.max_committed_offset_age_seconds = 4.0
    ctx.cycle_state.max_watermark_age_seconds = 3.0

    result = cycle.run_cycle(ctx)

    assert result.outcome is cycle.CycleOutcome.FAILURE
    assert ctx.cycle_state.max_pair_skew_seconds == 0.0
    assert ctx.cycle_state.max_committed_offset_age_seconds == 0.0
    assert ctx.cycle_state.max_watermark_age_seconds == 0.0


def test_unhandled_exception_counts_one_internal_error_and_logs_frames_not_message(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The message may carry anything; only the type and frames are logged."""
    state = StreamState(max_group_partitions=10)
    consumer = FakeBarrierConsumer({}, raises=ValueError("SECRET-MSG-123"))
    ctx = make_ctx(consumer, FakeAdminClient({}), state, {0: 0})

    with caplog.at_level(logging.DEBUG):
        cycle.run_cycle(ctx)

    errors = ctx.cycle_state.errors_snapshot()
    assert errors["internal"] == 1
    assert errors["calculation"] == 0  # skewed_samples_total is unaffected
    (record,) = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert record.exc_info is None
    line = JsonFormatter().format(record)
    payload = json.loads(line)
    assert payload["error_class"] == "internal"
    assert payload["exception_type"] == "ValueError"
    assert any(frame["function"] == "run_cycle" for frame in payload["frames"])
    assert all({"file", "line", "function"} == set(frame) for frame in payload["frames"])
    assert "SECRET-MSG-123" not in caplog.text + line


def test_unknown_topic_gc_advances_and_a_valid_answer_resets() -> None:
    """GC wired end to end: unknown-topic answers advance the GC count, a valid one resets it.

    A second, always-healthy key keeps the cycle `partial` rather than a `complete_failure` (which
    would never advance GC) while `t`'s watermark keeps failing as `unknown_topic`.
    """
    state = StreamState(max_group_partitions=10, state_gc_cycles=2)
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    _prior_cut(state, "g", "t", 0)
    state.apply_commit("g", "healthy", 0, offset=5, coordinator_partition=0)
    _prior_cut(state, "g", "healthy", 0)
    consumer = FakeBarrierConsumer({0: (0, 5)})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 5})

    unknown = FakeAdminClient(
        {
            ("t", 0): err_future(KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))),
            ("healthy", 0): ok_future(5),
        }
    )
    answered = FakeAdminClient({("t", 0): ok_future(5), ("healthy", 0): ok_future(5)})

    ctx.admin = BarrierAdmin(consumer, unknown)
    cycle.run_cycle(ctx)
    assert state.get("g", "t", 0) is not None  # 1 of 2 consecutive cycles: not yet deleted

    ctx.admin = BarrierAdmin(consumer, answered)
    cycle.run_cycle(ctx)  # a valid answer resets the count
    assert state.get("g", "t", 0) is not None

    ctx.admin = BarrierAdmin(consumer, unknown)
    cycle.run_cycle(ctx)
    assert state.get("g", "t", 0) is not None  # count was reset, so this is only 1 of 2 again
    result = cycle.run_cycle(ctx)
    assert state.get("g", "t", 0) is None
    assert ("g", "t") in result.emptied_group_topics


def test_history_entries_gauge_drops_in_the_cycle_gc_deletes_the_last_key() -> None:
    state = StreamState(max_group_partitions=10, state_gc_cycles=1)
    state.apply_commit("g", "gone", 0, offset=5, coordinator_partition=0)
    state.apply_commit("g", "healthy", 0, offset=5, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 5)})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 5})
    ctx.admin = BarrierAdmin(
        consumer, FakeAdminClient({("gone", 0): ok_future(9), ("healthy", 0): ok_future(5)})
    )
    cycle.run_cycle(ctx)
    assert ctx.cycle_state.watermark_history_entries == 2

    ctx.admin = BarrierAdmin(
        consumer,
        FakeAdminClient(
            {
                ("gone", 0): err_future(
                    KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
                ),
                ("healthy", 0): ok_future(5),
            }
        ),
    )
    cycle.run_cycle(ctx)  # GC deletes the "gone" key and its history in this cycle

    assert state.get("g", "gone", 0) is None
    assert ctx.cycle_state.watermark_history_entries == 1


def test_decode_error_key_is_stale_and_recovers_on_next_commit() -> None:
    """A decode error forces `stale` even with a fresh cut, until it recovers."""
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    _prior_cut(state, "g", "t", 0)
    state.record_decode_error("g", "t", 0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    admin = FakeAdminClient({("t", 0): ok_future(10)})
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 10})

    result = cycle.run_cycle(ctx)

    assert result.business.keys[("g", "t", 0)].state == KeyState.STALE
    assert result.business.keys[("g", "t", 0)].raw_backlog is None

    state.apply_commit("g", "t", 0, offset=6, coordinator_partition=0)
    result = cycle.run_cycle(ctx)

    assert result.business.keys[("g", "t", 0)].state != KeyState.STALE


def test_backward_movement_counts_one_reset_and_keeps_a_valid_lag_age() -> None:
    """A group rewound behind the topic's end is counted once and reads its age from the history."""
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=100, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    admin = FakeAdminClient({("t", 0): ok_future(200)})
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 10})
    cycle.run_cycle(ctx)
    state.apply_commit("g", "t", 0, offset=50, coordinator_partition=0)

    result = cycle.run_cycle(ctx)

    key = result.business.keys[("g", "t", 0)]
    assert (key.state, key.raw_backlog, key.capped) == (KeyState.OK, 150, True)
    assert state.offset_reset_total("g", "t") == 1
    assert result.business.topics[("g", "t")].reset_total == 1

    cycle.run_cycle(ctx)  # no further movement: not a new event
    assert state.offset_reset_total("g", "t") == 1


def test_truncation_increments_reset_counter_once_while_held() -> None:
    """Committed > high_watermark counts once, not every cycle it persists."""
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=150, coordinator_partition=0)
    _prior_cut(state, "g", "t", 0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    admin = FakeAdminClient({("t", 0): ok_future(100)})
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 10})

    first = cycle.run_cycle(ctx)
    second = cycle.run_cycle(ctx)

    assert first.business.keys[("g", "t", 0)].state == KeyState.RESET
    assert first.business.keys[("g", "t", 0)].raw_backlog is None
    assert second.business.keys[("g", "t", 0)].state == KeyState.RESET
    assert state.offset_reset_total("g", "t") == 1


def test_topic_aggregate_carries_the_reset_total() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=150, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    admin = FakeAdminClient({("t", 0): ok_future(100)})  # committed ahead: a truncation
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 10})

    result = cycle.run_cycle(ctx)

    assert result.business.topics[("g", "t")].reset_total == 1


def test_diagnostics_omitted_when_disabled() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=100, coordinator_partition=0)
    _prior_cut(state, "g", "t", 0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    admin = FakeAdminClient({("t", 0): ok_future(200)})
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 10})

    result = cycle.run_cycle(ctx)

    assert result.business.diagnostics == {}


def test_diagnostics_populated_when_enabled() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=100, coordinator_partition=0)
    _prior_cut(state, "g", "t", 0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    admin = FakeAdminClient({("t", 0): ok_future(200)})
    ctx = bootstrapped_ctx(consumer, admin, state, {0: 10})
    ctx.settings = cycle_settings(diagnostic_metrics_enabled=True)

    result = cycle.run_cycle(ctx)

    diag = result.business.diagnostics[("g", "t", 0)]
    assert diag.committed_offset == 100
    assert diag.high_watermark == 200
    assert diag.watermark_observed is not None


def test_emptied_group_topics_includes_deletes_from_outside_the_cycle() -> None:
    """A tombstone delete applied between cycles is collected too, not only GC deletions."""
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 0)})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 0})
    state.delete("g", "t", 0)

    result = cycle.run_cycle(ctx)

    assert ("g", "t") in result.emptied_group_topics


def _cycle_result(
    outcome: cycle.CycleOutcome, *, completed_at: float, bootstrap_complete: bool = True
) -> cycle.CycleResult:
    business = cycle.BusinessSnapshot(
        keys={("g", "t", 0): cycle.LagAgeResult(KeyState.OK, 5, 1.0, False)}
        if outcome != cycle.CycleOutcome.FAILURE
        else {("g", "t", 0): cycle.LagAgeResult(KeyState.STALE, None, None, False)},
        topics={},
    )
    return cycle.CycleResult(outcome, business, completed_at, bootstrap_complete, ())


def test_publisher_fail_closed_complete_failure_clears_availability_but_keeps_states() -> None:
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )
    publisher.publish(_cycle_result(cycle.CycleOutcome.SUCCESS, completed_at=100.0))
    assert publisher.business_metrics_available is True

    publisher.publish(_cycle_result(cycle.CycleOutcome.FAILURE, completed_at=115.0))

    assert publisher.business_metrics_available is False
    assert publisher.business_metrics_stale is False
    assert publisher.business is not None
    assert publisher.business.keys[("g", "t", 0)].state == KeyState.STALE


def test_publisher_grace_mode_serves_old_snapshot_then_fails_closed() -> None:
    publisher = cycle.Publisher(
        fail_closed=False, snapshot_grace_seconds=30, collection_interval_seconds=15
    )
    publisher.publish(_cycle_result(cycle.CycleOutcome.SUCCESS, completed_at=100.0))
    old = publisher.business

    publisher.publish(_cycle_result(cycle.CycleOutcome.FAILURE, completed_at=115.0))
    assert publisher.business is old
    assert publisher.business_metrics_stale is True
    assert publisher.business_metrics_available is True

    publisher.publish(_cycle_result(cycle.CycleOutcome.FAILURE, completed_at=200.0))
    assert publisher.business is not old
    assert publisher.business_metrics_stale is False
    assert publisher.business_metrics_available is False


def test_publisher_unknown_outcome_does_not_restart_the_grace_window() -> None:
    publisher = cycle.Publisher(
        fail_closed=False, snapshot_grace_seconds=30, collection_interval_seconds=15
    )
    publisher.publish(_cycle_result(cycle.CycleOutcome.SUCCESS, completed_at=100.0))
    publisher.publish(_cycle_result(cycle.CycleOutcome.UNKNOWN, completed_at=140.0))

    publisher.publish(_cycle_result(cycle.CycleOutcome.FAILURE, completed_at=150.0))

    assert publisher.business_metrics_stale is False
    assert publisher.business_metrics_available is False


def test_publisher_partial_outcome_stays_available_with_omitted_keys() -> None:
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )
    business = cycle.BusinessSnapshot(
        keys={
            ("g", "t", 0): cycle.LagAgeResult(KeyState.OK, 5, 1.0, False),
            ("g", "t", 1): cycle.LagAgeResult(KeyState.STALE, None, None, False),
        },
        topics={},
    )
    result = cycle.CycleResult(cycle.CycleOutcome.PARTIAL, business, 100.0, True, ())

    publisher.publish(result)

    assert publisher.business_metrics_available is True
    assert publisher.business_metrics_stale is False


def test_publisher_empty_set_success_is_not_available() -> None:
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )
    empty = cycle.CycleResult(
        cycle.CycleOutcome.SUCCESS, cycle.BusinessSnapshot(keys={}, topics={}), 100.0, True, ()
    )

    publisher.publish(empty)

    assert publisher.business_metrics_available is False
    assert publisher.last_outcome is cycle.CycleOutcome.SUCCESS


def test_publisher_not_ready_until_bootstrap_complete() -> None:
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )
    publisher.publish(
        _cycle_result(cycle.CycleOutcome.SUCCESS, completed_at=100.0, bootstrap_complete=False)
    )

    assert publisher.is_ready(100.0) is False


def test_publisher_ready_when_recent_and_not_ready_when_stale() -> None:
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )
    publisher.publish(_cycle_result(cycle.CycleOutcome.SUCCESS, completed_at=100.0))

    assert publisher.is_ready(115.0) is True
    assert publisher.is_ready(131.0) is False


def test_publisher_not_ready_after_failure() -> None:
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )
    publisher.publish(_cycle_result(cycle.CycleOutcome.FAILURE, completed_at=100.0))

    assert publisher.is_ready(100.0) is False


class _FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.value = start

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


def test_scheduler_never_overlaps_and_waits_for_the_next_tick() -> None:
    clock = _FakeClock(0.0)
    waited: list[float] = []

    def wait(seconds: float) -> None:
        waited.append(seconds)
        clock.advance(seconds)

    scheduler = cycle.Scheduler(interval_seconds=15, monotonic=clock, wait=wait)
    starts: list[float] = []

    def cycle_body() -> None:
        starts.append(clock.value)
        clock.advance(2.0)  # a normal, fast cycle

    scheduler.run_once(cycle_body)
    scheduler.run_once(cycle_body)
    scheduler.run_once(cycle_body)

    assert starts == [0.0, 15.0, 30.0]
    assert waited == [13.0, 13.0]


def test_scheduler_skips_missed_ticks_on_overrun() -> None:
    clock = _FakeClock(0.0)
    scheduler = cycle.Scheduler(interval_seconds=15, monotonic=clock, wait=clock.advance)
    starts: list[float] = []

    def slow_cycle() -> None:
        starts.append(clock.value)
        clock.advance(40.0)  # overruns by more than two whole intervals

    scheduler.run_once(slow_cycle)  # starts at 0, finishes at 40 -> next due was 15, now 45
    scheduler.run_once(slow_cycle)

    assert starts == [0.0, 45.0]


def test_cycle_state_record_error_is_thread_safe() -> None:
    """`metrics_endpoint` errors are recorded from the metrics-reload thread while the
    scheduler thread records other classes concurrently — no increment may be lost."""
    state = cycle.CycleState()
    per_thread = 500

    def hammer(error_class: str) -> None:
        for _ in range(per_thread):
            state.record_error(error_class)

    threads = [
        threading.Thread(target=hammer, args=("metrics_endpoint",)),
        threading.Thread(target=hammer, args=("watermark",)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert state.collection_errors_total["metrics_endpoint"] == per_thread
    assert state.collection_errors_total["watermark"] == per_thread


def _clocked(clock: _FakeClock) -> dict[str, Any]:
    """Deterministic `run_cycle` clocks driven by `clock`."""
    return {"monotonic": clock, "now": lambda: ClockReading(clock.value, 1e9 + clock.value)}


def test_stopped_group_lag_age_grows_one_interval_per_cycle_and_never_goes_stale() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    admin = FakeAdminClient({})
    ctx = bootstrapped_ctx(FakeBarrierConsumer({0: (0, 10)}), admin, state, {0: 10})
    clock = _FakeClock(1000.0)
    ages: list[float] = []

    for high_watermark in range(10, 16):
        admin.answers[("t", 0)] = ok_future(high_watermark)
        result = cycle.run_cycle(ctx, **_clocked(clock))
        key = result.business.keys[("g", "t", 0)]
        assert result.outcome is cycle.CycleOutcome.SUCCESS
        assert key.state != KeyState.STALE
        assert key.raw_backlog == high_watermark - 5
        if key.lag_age_seconds is not None:  # the first cycle is `warmup`: one history entry
            ages.append(key.lag_age_seconds)
        clock.advance(15)

    assert [later - earlier for earlier, later in pairwise(ages)] == [15.0] * 4


class _SlowAdmin(FakeAdminClient):
    """Answers like `FakeAdminClient`, but each request outlasts the collection deadline."""

    clock: _FakeClock  # set per test, before the first request

    def list_offsets(self, topic_partition_offsets: Any, **kwargs: Any) -> Any:
        self.clock.advance(60)
        return super().list_offsets(topic_partition_offsets, **kwargs)


@pytest.mark.parametrize(
    ("answered", "expected"),
    [
        ((True, True), cycle.CycleOutcome.SUCCESS),
        ((True, False), cycle.CycleOutcome.PARTIAL),
        ((False, False), cycle.CycleOutcome.FAILURE),
    ],
    ids=["all-good", "deadline-cuts-some", "deadline-cuts-all"],
)
def test_post_bootstrap_outcome_with_watermark_deadline_cuts(
    answered: tuple[bool, bool], expected: cycle.CycleOutcome
) -> None:
    """An unanswered request is cut at the deadline: some cut is partial, all cut is failure."""
    state = StreamState(max_group_partitions=10)
    for partition in (0, 1):
        state.apply_commit("g", "t", partition, offset=5, coordinator_partition=0)
    clock = _FakeClock(1000.0)
    answers = {("t", p): ok_future(10) if ok else Future() for p, ok in enumerate(answered)}
    admin = _SlowAdmin(answers)
    admin.clock = clock
    ctx = bootstrapped_ctx(FakeBarrierConsumer({0: (0, 10)}), admin, state, {0: 10})

    result = cycle.run_cycle(ctx, **_clocked(clock))

    assert result.bootstrap_complete is True
    assert result.outcome is expected
