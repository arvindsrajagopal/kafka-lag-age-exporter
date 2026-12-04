"""Unit tests for the catch-up barrier and committed-offset cut."""

from __future__ import annotations

import threading
import time
from concurrent.futures import Future
from types import SimpleNamespace
from typing import Any

from confluent_kafka import IsolationLevel, KafkaException, TopicPartition
from confluent_kafka.admin import OffsetSpec
from conftest import BarrierAdmin

from kafka_lag_age_exporter import barrier
from kafka_lag_age_exporter.state import StreamState


class _FakeConsumer:
    """Scripts each partition's `(low, LSO)`; wrapped in `BarrierAdmin` by `_run`."""

    def __init__(
        self,
        watermarks: dict[int, tuple[int, int]],
        failures: set[int] | None = None,
    ) -> None:
        self._watermarks = watermarks
        self._failures = failures or set()
        self.calls: list[tuple[int, float]] = []

    def get_watermark_offsets(
        self, tp: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        self.calls.append((tp.partition, timeout))
        if tp.partition in self._failures:
            raise KafkaException("query failed")
        return self._watermarks[tp.partition]


class _FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.value = start

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


def _run(
    source: object,
    state: StreamState,
    applied_position: dict[int, int],
    barrier_state: barrier.BarrierState,
    timeout_seconds: float,
    monotonic: object = time.monotonic,
) -> barrier.BarrierResult:
    """`source` answers per-partition `(low, high)`; a `BarrierAdmin` or other fake admin is
    used as-is."""
    admin = source if hasattr(source, "list_offsets") else BarrierAdmin(source)
    return barrier.run_barrier(
        admin,  # type: ignore[arg-type]
        state,
        applied_position,
        barrier_state,
        timeout_seconds=timeout_seconds,
        monotonic=monotonic,  # type: ignore[arg-type]
    )


def _advance_after_delay(
    applied_position: dict[int, int], state: StreamState, partition: int, target: int, delay: float
) -> threading.Thread:
    def _worker() -> None:
        time.sleep(delay)
        with state.condition:
            applied_position[partition] = target
            state.condition.notify_all()

    thread = threading.Thread(target=_worker)
    thread.start()
    return thread


def test_empty_partition_passes_immediately_and_cuts_its_keys() -> None:
    state = StreamState()
    state.apply_commit("g", "t", 0, offset=42, coordinator_partition=0)
    applied_position = {0: 5}
    consumer = _FakeConsumer(watermarks={0: (5, 5)})
    barrier_state = barrier.BarrierState()

    result = _run(consumer, state, applied_position, barrier_state, timeout_seconds=3.0)

    assert result.passed_partitions == frozenset({0})
    assert result.timed_out_partitions == frozenset()
    key_state = state.get("g", "t", 0)
    assert key_state is not None
    assert key_state.cut_offset == 42
    assert 0 in barrier_state.offsets_valid_as_of


def test_empty_partition_passes_even_with_its_position_below_the_low_watermark() -> None:
    """E.g. right after an out-of-range reset, before the replay's position lands."""
    state = StreamState()
    applied_position = {0: 0}
    barrier_state = barrier.BarrierState()

    result = _run(
        _FakeConsumer(watermarks={0: (7, 7)}),
        state,
        applied_position,
        barrier_state,
        timeout_seconds=3.0,
    )

    assert result.passed_partitions == frozenset({0})
    assert result.timed_out_partitions == frozenset()
    assert barrier_state.last_max_catchup_lag == 0.0  # nothing to catch up on


def test_a_pending_reset_is_measured_from_the_low_watermark() -> None:
    """While a reset's placeholder position 0 is pending, catch-up lag and bootstrap progress
    count from `low` (nothing below it exists), not from offset 0."""
    state = StreamState()
    applied_position = {0: 0}
    barrier_state = barrier.BarrierState()

    result = _run(
        _FakeConsumer(watermarks={0: (7, 100)}),
        state,
        applied_position,
        barrier_state,
        timeout_seconds=0.05,
    )

    assert result.timed_out_partitions == frozenset({0})
    assert barrier_state.last_max_catchup_lag == 93  # 100 - 7, not 100 - 0
    assert barrier.bootstrap_progress_ratio(barrier_state, applied_position) == 0.0


def test_waits_for_applied_position_to_catch_up_then_cuts() -> None:
    state = StreamState()
    state.apply_commit("g", "t", 0, offset=7, coordinator_partition=0)
    applied_position = {0: 0}
    consumer = _FakeConsumer(watermarks={0: (0, 10)})
    barrier_state = barrier.BarrierState()
    thread = _advance_after_delay(applied_position, state, partition=0, target=10, delay=0.05)

    result = _run(consumer, state, applied_position, barrier_state, timeout_seconds=3.0)
    thread.join()

    assert result.passed_partitions == frozenset({0})
    key_state = state.get("g", "t", 0)
    assert key_state is not None
    assert key_state.cut_offset == 7


def test_partition_that_never_catches_up_times_out_without_a_cut() -> None:
    state = StreamState()
    state.apply_commit("g", "t", 0, offset=7, coordinator_partition=0)
    applied_position = {0: 0}
    consumer = _FakeConsumer(watermarks={0: (0, 10)})
    barrier_state = barrier.BarrierState()

    result = _run(consumer, state, applied_position, barrier_state, timeout_seconds=0.05)

    assert result.timed_out_partitions == frozenset({0})
    assert result.passed_partitions == frozenset()
    assert barrier_state.collection_errors_total == 1
    key_state = state.get("g", "t", 0)
    assert key_state is not None
    assert key_state.cut_offset is None
    assert 0 not in barrier_state.offsets_valid_as_of


def test_a_slow_to_catch_up_partition_does_not_starve_a_later_partitions_query() -> None:
    """Queries are issued for every partition before any wait begins."""
    state = StreamState()
    applied_position = {0: 0, 1: 5}
    consumer = _FakeConsumer(watermarks={0: (0, 10), 1: (5, 5)})
    barrier_state = barrier.BarrierState()

    result = _run(consumer, state, applied_position, barrier_state, timeout_seconds=0.05)

    assert {call[0] for call in consumer.calls} == {0, 1}
    assert result.timed_out_partitions == frozenset({0})
    assert result.passed_partitions == frozenset({1})


class _OnlyListOffsets:
    """Wraps a fake admin and records every attribute the barrier touches on it."""

    def __init__(self, inner: BarrierAdmin) -> None:
        self._inner = inner
        self.touched: list[str] = []

    def __getattr__(self, name: str) -> Any:
        self.touched.append(name)
        return getattr(self._inner, name)


def test_every_partition_is_queried_in_three_batched_requests_end_before_lso() -> None:
    """Regression: serial per-partition queries queued behind the offsets consumer's long-poll
    Fetch overran the budget, and the sorted order starved the tail partitions forever, so
    bootstrap never completed. All 50 partitions now go in three concurrent batched requests
    (low watermark, end offset, LSO) on the AdminClient. The end-offset request goes before the
    LSO request: one connection's requests are served in order, so end <= LSO when no
    transaction is open."""
    state = StreamState()
    applied_position = dict.fromkeys(range(50), 0)
    admin = BarrierAdmin(_FakeConsumer(watermarks={p: (0, 0) for p in range(50)}))
    spy = _OnlyListOffsets(admin)
    barrier_state = barrier.BarrierState()

    result = _run(spy, state, applied_position, barrier_state, timeout_seconds=3.0)

    assert set(spy.touched) == {"list_offsets"}
    assert [partitions for partitions, _, _ in admin.requests] == [list(range(50))] * 3
    kinds = [kind for _, kind, _ in admin.requests]
    assert sorted(kinds) == ["earliest", "end", "lso"]
    assert kinds.index("end") < kinds.index("lso")
    expected_isolation = {
        "earliest": IsolationLevel.READ_COMMITTED,
        "lso": IsolationLevel.READ_COMMITTED,
        "end": IsolationLevel.READ_UNCOMMITTED,
    }
    for _, kind, kwargs in admin.requests:
        assert kwargs["isolation_level"] == expected_isolation[kind]
        assert 0 < kwargs["request_timeout"] <= 1.5  # half the 3 s budget
    assert result.passed_partitions == frozenset(range(50))
    assert result.bootstrap_complete is True


def test_each_partitions_end_offset_is_recorded_without_changing_the_outcome() -> None:
    state = StreamState()
    applied_position = {0: 10, 1: 5}
    admin = BarrierAdmin(_FakeConsumer({0: (0, 10), 1: (5, 5)}), ends={0: 12, 1: 5})
    barrier_state = barrier.BarrierState()

    result = _run(admin, state, applied_position, barrier_state, timeout_seconds=3.0)

    assert {p: end for p, (end, _) in barrier_state.previous_ends.items()} == {0: 12, 1: 5}
    assert barrier_state.latest_targets == {0: 10, 1: 5}
    assert result.passed_partitions == frozenset({0, 1})


def test_a_failed_end_offset_answer_fails_the_partition_like_a_failed_lso() -> None:
    """No cut, the previous stamp kept, one error counted, and no end offset recorded."""
    clock = _FakeClock()
    state = StreamState()
    state.apply_commit("g", "t", 0, offset=7, coordinator_partition=0)
    applied_position = {0: 10, 1: 0}
    consumer = _FakeConsumer({0: (0, 10), 1: (0, 0)})
    barrier_state = barrier.BarrierState()
    _run(BarrierAdmin(consumer), state, applied_position, barrier_state, 3.0, clock)
    state.apply_commit("g", "t", 0, offset=9, coordinator_partition=0)
    clock.advance(30.0)

    result = _run(
        BarrierAdmin(consumer, end_failures={0}), state, applied_position, barrier_state, 3.0, clock
    )

    assert result.timed_out_partitions == frozenset({0})
    assert result.passed_partitions == frozenset({1})
    assert barrier_state.collection_errors_total == 1
    key_state = state.get("g", "t", 0)
    assert key_state is not None
    assert key_state.cut_offset == 7
    assert barrier_state.offsets_valid_as_of == {0: 1000.0, 1: 1030.0}
    assert barrier_state.previous_ends == {0: (10, 1000.0), 1: (0, 1030.0)}


class _EndSubmitFailsAdmin(BarrierAdmin):
    """Raises synchronously when the end-offset request is submitted; answers the others."""

    def list_offsets(self, requests: dict[Any, Any], **kwargs: Any) -> dict[Any, Future[Any]]:
        if kwargs.get("isolation_level") == IsolationLevel.READ_UNCOMMITTED:
            raise KafkaException("end offset request failed")
        return super().list_offsets(requests, **kwargs)


def test_a_failed_end_offset_submit_fails_every_partition_once() -> None:
    state = StreamState()
    applied_position = {0: 0, 1: 0}
    barrier_state = barrier.BarrierState()
    admin = _EndSubmitFailsAdmin(_FakeConsumer({0: (0, 0), 1: (0, 0)}))

    result = _run(admin, state, applied_position, barrier_state, timeout_seconds=3.0)

    assert result.timed_out_partitions == frozenset({0, 1})
    assert result.passed_partitions == frozenset()
    assert barrier_state.collection_errors_total == 2
    assert barrier_state.previous_ends == {}
    assert barrier_state.offsets_valid_as_of == {}


class _SilentAdmin:
    """Accepts every request and never answers it."""

    def list_offsets(self, requests: dict[Any, Any], **kwargs: Any) -> dict[Any, Future[Any]]:
        return {tp: Future() for tp in requests}


def test_an_unanswered_request_fails_every_partition_within_the_budget() -> None:
    state = StreamState()
    applied_position = {0: 0, 1: 0}
    barrier_state = barrier.BarrierState()

    started = time.monotonic()
    result = _run(_SilentAdmin(), state, applied_position, barrier_state, timeout_seconds=0.1)
    elapsed = time.monotonic() - started

    assert result.timed_out_partitions == frozenset({0, 1})
    assert result.passed_partitions == frozenset()
    assert barrier_state.collection_errors_total == 2
    assert elapsed < 0.5  # the phase never exceeds its budget


def test_an_exhausted_budget_sends_no_request_and_fails_every_partition() -> None:
    clock = _FakeClock()
    admin = BarrierAdmin(_FakeConsumer(watermarks={0: (0, 0)}))
    state = StreamState()
    barrier_state = barrier.BarrierState()

    result = _run(admin, state, {0: 0}, barrier_state, timeout_seconds=0.0, monotonic=clock)

    assert admin.requests == []
    assert result.timed_out_partitions == frozenset({0})
    assert barrier_state.collection_errors_total == 1


class _ClockedOffset:
    """A future answering `offset` at an absolute fake-clock time; waiting advances the clock."""

    def __init__(self, clock: _FakeClock, answer_at: float, offset: int) -> None:
        self._clock, self._answer_at, self._offset = clock, answer_at, offset

    def result(self, timeout: float | None = None) -> Any:
        wait = max(0.0, self._answer_at - self._clock.value)
        if timeout is not None and wait > timeout:
            self._clock.advance(timeout)
            raise TimeoutError
        self._clock.advance(wait)
        return SimpleNamespace(offset=self._offset)


_EARLIEST = type(OffsetSpec.earliest())  # type: ignore[no-untyped-call]


class _StalledBrokerAdmin:
    """Batched `list_offsets()` while one broker stalls, as probed on the 3-broker bench env:
    every partition's result arrives together just after `request_timeout`, and the
    stalled broker's partitions come back as -1001. Healthy partitions have low watermark 0 and
    LSO `latest.get(partition, 0)`."""

    def __init__(
        self, clock: _FakeClock, stalled: set[int], latest: dict[int, int] | None = None
    ) -> None:
        self.clock, self.stalled, self.latest = clock, stalled, latest or {}
        self.request_timeouts: list[float] = []

    def list_offsets(self, requests: dict[Any, Any], **kwargs: Any) -> dict[Any, _ClockedOffset]:
        self.request_timeouts.append(kwargs["request_timeout"])
        answer_at = self.clock.value + kwargs["request_timeout"] + 0.01

        def offset(tp: Any, spec: Any) -> int:
            if tp.partition in self.stalled:
                return -1001
            return 0 if isinstance(spec, _EARLIEST) else self.latest.get(tp.partition, 0)

        return {
            tp: _ClockedOffset(self.clock, answer_at, offset(tp, s)) for tp, s in requests.items()
        }


def test_the_budget_left_after_a_stalled_query_is_used_for_catch_up() -> None:
    """The half of the budget that the capped request timeout leaves over is where healthy
    partitions still behind their LSO catch up; without it they would fail too."""
    clock = _FakeClock()
    admin = _StalledBrokerAdmin(clock, stalled={1}, latest={0: 10})
    state = StreamState()
    applied_position = {0: 0, 1: 0}
    thread = _advance_after_delay(applied_position, state, partition=0, target=10, delay=0.05)

    result = _run(
        admin,
        state,
        applied_position,
        barrier.BarrierState(),
        timeout_seconds=3.0,
        monotonic=clock,
    )
    thread.join()

    assert result.passed_partitions == frozenset({0})
    assert result.timed_out_partitions == frozenset({1})


def test_a_stalled_broker_fails_only_its_partitions_within_the_budget() -> None:
    """Regression: with request_timeout = the whole budget, the batched answers landed
    after the deadline and every partition failed (a complete-failure cycle); capping it at half
    the budget leaves time to take the healthy partitions' cuts, so the cycle goes partial."""
    clock = _FakeClock()
    admin = _StalledBrokerAdmin(clock, stalled={1, 4})
    state = StreamState()
    start = clock.value

    result = _run(
        admin,
        state,
        dict.fromkeys(range(6), 0),
        barrier.BarrierState(),
        timeout_seconds=3.0,
        monotonic=clock,
    )

    assert result.timed_out_partitions == frozenset({1, 4})
    assert result.passed_partitions == frozenset({0, 2, 3, 5})
    assert all(t <= 1.5 for t in admin.request_timeouts)
    assert clock.value - start <= 3.0


def test_a_negative_offset_answer_fails_that_partition_only() -> None:
    state = StreamState()
    applied_position = {0: 0, 1: 0}
    consumer = _FakeConsumer(watermarks={0: (-1, -1), 1: (0, 0)})
    barrier_state = barrier.BarrierState()

    result = _run(consumer, state, applied_position, barrier_state, timeout_seconds=1.0)

    assert result.timed_out_partitions == frozenset({0})
    assert result.passed_partitions == frozenset({1})


def test_query_error_fails_the_partition_without_a_cut() -> None:
    state = StreamState()
    state.apply_commit("g", "t", 0, offset=7, coordinator_partition=0)
    applied_position = {0: 0}
    consumer = _FakeConsumer(watermarks={0: (0, 10)}, failures={0})
    barrier_state = barrier.BarrierState()

    result = _run(consumer, state, applied_position, barrier_state, timeout_seconds=3.0)

    assert result.timed_out_partitions == frozenset({0})
    assert barrier_state.collection_errors_total == 1
    key_state = state.get("g", "t", 0)
    assert key_state is not None
    assert key_state.cut_offset is None


def test_bootstrap_complete_once_every_partition_has_passed_at_least_once() -> None:
    state = StreamState()
    applied_position = {0: 0, 1: 0}
    consumer = _FakeConsumer(watermarks={0: (0, 0), 1: (0, 0)})
    barrier_state = barrier.BarrierState()

    first = _run(consumer, state, applied_position, barrier_state, timeout_seconds=3.0)

    assert first.bootstrap_complete is True


def test_bootstrap_incomplete_while_a_partition_has_never_passed() -> None:
    state = StreamState()
    applied_position = {0: 0, 1: 0}
    consumer = _FakeConsumer(watermarks={0: (0, 0), 1: (5, 20)}, failures={1})
    barrier_state = barrier.BarrierState()

    result = _run(consumer, state, applied_position, barrier_state, timeout_seconds=3.0)

    assert result.bootstrap_complete is False


def test_bootstrap_completes_on_the_cycle_the_last_partition_first_passes() -> None:
    """A partition that passed in an earlier cycle still counts if it fails later."""
    state = StreamState()
    applied_position = {0: 0, 1: 0}
    barrier_state = barrier.BarrierState()
    watermarks = {0: (0, 0), 1: (0, 0)}

    first = _run(
        _FakeConsumer(watermarks, failures={1}), state, applied_position, barrier_state, 3.0
    )
    second = _run(
        _FakeConsumer(watermarks, failures={0}), state, applied_position, barrier_state, 3.0
    )

    assert first.bootstrap_complete is False
    assert second.passed_partitions == frozenset({1})
    assert second.bootstrap_complete is True


def test_a_caught_up_partition_is_stamped_with_its_query_time() -> None:
    """The stamp is when the watermarks were queried, not when the barrier finished."""
    clock = _FakeClock()
    admin = _StalledBrokerAdmin(clock, stalled=set(), latest={0: 10})
    barrier_state = barrier.BarrierState()

    result = _run(admin, StreamState(), {0: 10}, barrier_state, 3.0, monotonic=clock)

    assert result.passed_partitions == frozenset({0})
    assert clock.value > 1000.0  # the answers arrived later
    assert barrier_state.offsets_valid_as_of == {0: 1000.0}


def test_a_later_failed_barrier_keeps_the_previous_stamp() -> None:
    clock = _FakeClock()
    state = StreamState()
    applied_position = {0: 10}
    barrier_state = barrier.BarrierState()
    _run(_FakeConsumer({0: (0, 10)}), state, applied_position, barrier_state, 3.0, clock)

    clock.advance(30.0)
    errored = _run(
        _FakeConsumer({0: (0, 10)}, failures={0}),
        state,
        applied_position,
        barrier_state,
        3.0,
        clock,
    )
    timed_out = _run(
        _FakeConsumer({0: (0, 20)}), state, applied_position, barrier_state, 0.05, clock
    )

    assert errored.timed_out_partitions == timed_out.timed_out_partitions == frozenset({0})
    assert barrier_state.offsets_valid_as_of == {0: 1000.0}


def test_catchup_lag_is_the_max_over_all_partitions_measured_at_completion() -> None:
    state = StreamState()
    applied_position = {0: 0, 1: 2}
    consumer = _FakeConsumer(watermarks={0: (0, 0), 1: (0, 5)})
    barrier_state = barrier.BarrierState()

    result = _run(consumer, state, applied_position, barrier_state, timeout_seconds=0.05)

    assert result.passed_partitions == frozenset({0})
    assert result.timed_out_partitions == frozenset({1})
    assert result.max_catchup_lag == 3


def test_progress_ratio_is_zero_before_any_barrier_target_is_known() -> None:
    state = StreamState()
    applied_position = {0: 0, 1: 0}
    barrier_state = barrier.BarrierState()

    _run(
        _FakeConsumer({0: (0, 10), 1: (0, 10)}, failures={0, 1}),
        state,
        applied_position,
        barrier_state,
        timeout_seconds=3.0,
    )

    assert barrier_state.last_progress_ratio == 0.0


def test_progress_ratio_is_zero_while_only_empty_partitions_have_answered() -> None:
    state = StreamState()
    applied_position = {0: 5, 1: 0}
    barrier_state = barrier.BarrierState()

    result = _run(
        _FakeConsumer({0: (5, 5), 1: (0, 10)}, failures={1}),
        state,
        applied_position,
        barrier_state,
        timeout_seconds=3.0,
    )

    assert result.bootstrap_complete is False
    assert barrier_state.last_progress_ratio == 0.0


def test_progress_ratio_is_the_replayed_fraction_of_the_latest_targets() -> None:
    state = StreamState()
    applied_position = {0: 10, 1: 5}
    barrier_state = barrier.BarrierState()

    _run(
        _FakeConsumer({0: (0, 10), 1: (0, 30)}),
        state,
        applied_position,
        barrier_state,
        timeout_seconds=0.05,
    )

    assert barrier_state.last_progress_ratio == 15 / 40


def test_progress_ratio_is_one_when_every_partition_is_empty() -> None:
    state = StreamState()
    applied_position = {0: 5, 1: 0}
    barrier_state = barrier.BarrierState()

    _run(_FakeConsumer({0: (5, 5), 1: (7, 7)}), state, applied_position, barrier_state, 3.0)

    assert barrier_state.last_progress_ratio == 1.0


def test_progress_ratio_stays_one_once_bootstrap_completes() -> None:
    """Later targets moving ahead of the position do not lower it again."""
    state = StreamState()
    applied_position = {0: 10}
    barrier_state = barrier.BarrierState()
    _run(_FakeConsumer({0: (0, 10)}), state, applied_position, barrier_state, 3.0)

    later = _run(_FakeConsumer({0: (0, 20)}), state, applied_position, barrier_state, 0.05)

    assert later.timed_out_partitions == frozenset({0})
    assert barrier_state.last_progress_ratio == 1.0
