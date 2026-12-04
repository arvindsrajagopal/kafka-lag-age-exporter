"""Unit tests for the cycle outcome while bootstrap is incomplete, through `run_cycles`."""

from __future__ import annotations

import logging
import threading

import pytest
from confluent_kafka import KafkaError, KafkaException
from cycle_fakes import (
    FakeAdminClient,
    FakeBarrierConsumer,
    bootstrapped_ctx,
    err_future,
    make_ctx,
    ok_future,
)

from kafka_lag_age_exporter import __main__ as main_module
from kafka_lag_age_exporter import cycle
from kafka_lag_age_exporter.cycle import CycleContext, CycleOutcome, CycleResult
from kafka_lag_age_exporter.probes import Heartbeat
from kafka_lag_age_exporter.state import StreamState


def _two_partition_ctx(admin: FakeAdminClient, state: StreamState) -> CycleContext:
    """Partition 0 passes the barrier, partition 1 times out: bootstrap stays incomplete."""
    consumer = FakeBarrierConsumer({0: (0, 5), 1: (0, 5)}, failures={1})
    return make_ctx(consumer, admin, state, {0: 5, 1: 0})


def _keyed_state(partitions: tuple[int, ...] = (0,)) -> StreamState:
    """Keys `("g", "t", p)` on coordinator partition 0, each with an earlier cycle's cut."""
    state = StreamState(max_group_partitions=10)
    for partition in partitions:
        state.apply_commit("g", "t", partition, offset=5, coordinator_partition=0)
    state.cut_partition(0)
    return state


def _one_answered_one_failed() -> FakeAdminClient:
    failed = err_future(KafkaException(KafkaError(KafkaError._TRANSPORT)))
    return FakeAdminClient({("t", 0): ok_future(10), ("t", 1): failed})


def test_bootstrap_barrier_timeouts_everywhere_are_unknown_and_still_counted() -> None:
    consumer = FakeBarrierConsumer({}, failures={0, 1})
    state = StreamState(max_group_partitions=10)
    ctx = make_ctx(consumer, FakeAdminClient({}), state, {0: 0, 1: 0})

    result = cycle.run_cycle(ctx)

    assert result.bootstrap_complete is False
    assert result.outcome is CycleOutcome.UNKNOWN
    assert ctx.cycle_state.collection_errors_total["offset_stream"] == 2


def test_bootstrap_with_some_barrier_timeouts_is_unknown_not_partial() -> None:
    ctx = _two_partition_ctx(FakeAdminClient({}), StreamState(max_group_partitions=10))

    result = cycle.run_cycle(ctx)

    assert result.bootstrap_complete is False
    assert result.outcome is CycleOutcome.UNKNOWN
    assert ctx.cycle_state.collection_errors_total["offset_stream"] == 1


def test_bootstrap_with_some_watermarks_failed_is_unknown_not_partial() -> None:
    ctx = _two_partition_ctx(_one_answered_one_failed(), _keyed_state((0, 1)))

    result = cycle.run_cycle(ctx)

    assert result.bootstrap_complete is False
    assert result.outcome is CycleOutcome.UNKNOWN


def test_bootstrap_describe_authorization_failure_is_still_a_failure() -> None:
    state = StreamState(max_group_partitions=10)
    state.group_auth_errors_total = 1
    ctx = _two_partition_ctx(FakeAdminClient({}), state)

    result = cycle.run_cycle(ctx)

    assert result.bootstrap_complete is False
    assert result.outcome is CycleOutcome.FAILURE


def test_bootstrap_watermark_phase_with_no_success_is_still_a_failure() -> None:
    failed = err_future(KafkaException(KafkaError(KafkaError._TRANSPORT)))
    ctx = _two_partition_ctx(FakeAdminClient({("t", 0): failed}), _keyed_state())

    result = cycle.run_cycle(ctx)

    assert result.bootstrap_complete is False
    assert result.outcome is CycleOutcome.FAILURE


def test_bootstrap_unhandled_exception_is_still_a_failure() -> None:
    consumer = FakeBarrierConsumer({}, raises=ValueError("unexpected"))
    ctx = make_ctx(consumer, FakeAdminClient({}), StreamState(max_group_partitions=10), {0: 0})

    result = cycle.run_cycle(ctx)

    assert result.bootstrap_complete is False
    assert result.outcome is CycleOutcome.FAILURE


def _complete_failure_flags(ctx: CycleContext, monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    flags: list[bool] = []
    real = ctx.state.note_cycle_outcome

    def spy(*, complete_failure: bool, **kwargs: set[tuple[str, int]]) -> object:
        flags.append(complete_failure)
        return real(complete_failure=complete_failure, **kwargs)

    monkeypatch.setattr(ctx.state, "note_cycle_outcome", spy)
    return flags


def test_unknown_bootstrap_cycle_lets_an_unknown_topic_answer_count_toward_gc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ctx = _two_partition_ctx(FakeAdminClient({}), StreamState(max_group_partitions=10))
    flags = _complete_failure_flags(ctx, monkeypatch)

    assert cycle.run_cycle(ctx).outcome is CycleOutcome.UNKNOWN
    assert flags == [False]


def test_failure_during_bootstrap_never_counts_toward_gc(monkeypatch: pytest.MonkeyPatch) -> None:
    state = StreamState(max_group_partitions=10)
    state.group_auth_errors_total = 1
    ctx = _two_partition_ctx(FakeAdminClient({}), state)
    flags = _complete_failure_flags(ctx, monkeypatch)

    assert cycle.run_cycle(ctx).outcome is CycleOutcome.FAILURE
    assert flags == [True]


def _run_one_tick(
    ctx: CycleContext, monkeypatch: pytest.MonkeyPatch, fail_closed: bool = True
) -> tuple[main_module.ExporterHealth, cycle.Publisher]:
    stop = threading.Event()
    real = main_module.run_cycle

    def one_cycle(c: CycleContext) -> CycleResult:
        stop.set()
        return real(c)

    monkeypatch.setattr(main_module, "run_cycle", one_cycle)
    publisher = cycle.Publisher(
        fail_closed=fail_closed, snapshot_grace_seconds=300, collection_interval_seconds=15
    )
    health = main_module.ExporterHealth()
    main_module.run_cycles(ctx, publisher, stop, health, Heartbeat())
    return health, publisher


@pytest.mark.parametrize("fail_closed", [True, False], ids=["fail-closed", "grace"])
def test_unknown_bootstrap_cycle_is_neither_a_failure_nor_a_success(
    fail_closed: bool, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ctx = _two_partition_ctx(FakeAdminClient({}), StreamState(max_group_partitions=10))

    with caplog.at_level(logging.INFO):
        health, publisher = _run_one_tick(ctx, monkeypatch, fail_closed)

    assert publisher.last_outcome is CycleOutcome.UNKNOWN
    assert publisher.last_outcome.value == "unknown"  # the one-hot label metrics.py renders
    assert health.collection_failures_total == 0
    assert health.last_success_at is None
    assert publisher.is_ready(0.0) is False
    assert publisher.business is None
    assert publisher.business_metrics_available is False
    assert publisher.business_metrics_stale is False
    logged = {r.message for r in caplog.records}
    assert "collection degraded" not in logged
    assert "collection recovered" not in logged


def test_failure_during_bootstrap_still_counts_and_is_not_a_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = StreamState(max_group_partitions=10)
    state.group_auth_errors_total = 1
    ctx = _two_partition_ctx(FakeAdminClient({}), state)

    health, publisher = _run_one_tick(ctx, monkeypatch)

    assert publisher.last_outcome is CycleOutcome.FAILURE
    assert health.collection_failures_total == 1
    assert health.last_success_at is None


def test_unknown_then_success_logs_no_recovery(caplog: pytest.LogCaptureFixture) -> None:
    """Expected bootstrap barrier timeouts are not a degradation, so nothing recovers."""
    ctx = _two_partition_ctx(FakeAdminClient({}), StreamState(max_group_partitions=10))
    log = main_module.CollectionLog()
    unknown = cycle.run_cycle(ctx)
    success = CycleResult(CycleOutcome.SUCCESS, unknown.business, 1.0, True, ())

    with caplog.at_level(logging.INFO):
        log.observe(unknown, ctx, now=0.0)
        log.observe(success, ctx, now=1.0)

    assert unknown.outcome is CycleOutcome.UNKNOWN
    assert not [r for r in caplog.records if r.message.startswith("collection ")]


def test_partial_cycle_after_bootstrap_sets_last_success(monkeypatch: pytest.MonkeyPatch) -> None:
    consumer = FakeBarrierConsumer({0: (0, 5)})
    ctx = bootstrapped_ctx(consumer, _one_answered_one_failed(), _keyed_state((0, 1)), {0: 5})

    health, publisher = _run_one_tick(ctx, monkeypatch)

    assert publisher.last_outcome is CycleOutcome.PARTIAL
    assert health.collection_failures_total == 0
    assert health.last_success_at is not None
