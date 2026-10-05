"""Unit tests for the group-auth-error cycle path.

Split from `test_cycle.py` only to stay under its size cap; a missing Describe ACL on
`MONITORING_GROUP_ID` must fail the cycle (and so `/readyz`), even though it never touches the
barrier or watermark phases. librdkafka reports the underlying FindCoordinator failure once, not
on every retry, so this stays sticky for the rest of the process's life once seen.
"""

from __future__ import annotations

from conftest import BarrierAdmin
from cycle_fakes import FakeAdminClient, FakeBarrierConsumer, bootstrapped_ctx, ok_future
from prometheus_client import CollectorRegistry, generate_latest

from backlog_drain_exporter import cycle, metrics
from backlog_drain_exporter.barrier import BarrierState
from backlog_drain_exporter.config import Settings
from backlog_drain_exporter.engine import DrainResult, KeyState, TopicAggregate
from backlog_drain_exporter.state import StreamState
from backlog_drain_exporter.watermarks import WatermarkCollectorState


class _FakeConsumer:
    def get_watermark_offsets(
        self, tp: object, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        return (0, 0)


class _FakeAdminClient:
    def list_offsets(self, *args: object, **kwargs: object) -> dict[object, object]:
        return {}


def _settings() -> Settings:
    return Settings(
        cluster_name="test-cluster",
        monitoring_group_id="__exporter",
        collection_interval_seconds=15,
        offsets_catchup_timeout_seconds=2.0,
        watermark_request_timeout_ms=3000,
        watermark_collection_deadline_seconds=2.0,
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
        max_group_partitions=100_000,
        state_gc_cycles=2,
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


def _bootstrapped_ctx(state: StreamState, applied_position: dict[int, int]) -> cycle.CycleContext:
    barrier_state = BarrierState()
    barrier_state.bootstrapped_partitions.update(applied_position)
    consumer = _FakeConsumer()
    return cycle.CycleContext(
        consumer=consumer,  # type: ignore[arg-type]
        admin=BarrierAdmin(consumer, _FakeAdminClient()),  # type: ignore[arg-type]
        state=state,
        applied_position=applied_position,
        barrier_state=barrier_state,
        watermark_state=WatermarkCollectorState(),
        cycle_state=cycle.CycleState(),
        settings=_settings(),
    )


def test_group_auth_error_stays_sticky_and_counts_once() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    ctx = _bootstrapped_ctx(state, {0: 0})
    state.record_group_auth_error()

    assert cycle.run_cycle(ctx).outcome is cycle.CycleOutcome.FAILURE
    assert ctx.cycle_state.collection_errors_total["auth"] == 1

    # No further occurrence arrives (librdkafka reports it once), but the exporter stays not
    # ready: nothing re-triggers FindCoordinator for an assign()-only consumer to recover from.
    assert cycle.run_cycle(ctx).outcome is cycle.CycleOutcome.FAILURE
    assert ctx.cycle_state.collection_errors_total["auth"] == 1


def _evaluated_result(outcome: cycle.CycleOutcome, completed_at: float) -> cycle.CycleResult:
    """A cycle whose key evaluated cleanly, as a group-auth failure's keys still do."""
    business = cycle.BusinessSnapshot(
        keys={("g", "t", 0): DrainResult(KeyState.OK, 5, 1.0, False)},
        topics={("g", "t"): TopicAggregate(5, 1.0, False, reset_total=2)},
        diagnostics={("g", "t", 0): object()},  # type: ignore[dict-item]
    )
    return cycle.CycleResult(outcome, business, completed_at, True, ())


def _render(publisher: cycle.Publisher) -> str:
    registry = CollectorRegistry()
    registry.register(metrics.BusinessCollector(publisher, "c", diagnostic_metrics_enabled=False))
    return generate_latest(registry).decode()


def test_fail_closed_failure_publishes_states_but_no_business_values() -> None:
    """With FAIL_CLOSED=true a complete failure omits every business series, even when the
    failed cycle evaluated values (a group-auth failure); the state series stays."""
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )
    publisher.publish(_evaluated_result(cycle.CycleOutcome.FAILURE, completed_at=100.0))

    rendered = _render(publisher)
    business_series = (
        "offset_lag",
        "time_seconds",
        "time_capped",
        "topic_offset_lag",
        "topic_time_seconds",
        "topic_time_capped",
        "offset_reset_total",
    )
    for series in business_series:  # value lines only; HELP/TYPE headers are always emitted
        assert f"kafka_backlog_drain_{series}{{" not in rendered
    assert 'kafka_backlog_drain_state{cluster="c",consumer_group="g",partition="0"' in rendered
    assert publisher.business_metrics_available is False
    # Diagnostics go too: committed offset and high watermark would reveal the lag.
    assert publisher.business is not None and publisher.business.diagnostics == {}


def test_grace_mode_failure_still_serves_the_last_good_values() -> None:
    publisher = cycle.Publisher(
        fail_closed=False, snapshot_grace_seconds=30, collection_interval_seconds=15
    )
    publisher.publish(_evaluated_result(cycle.CycleOutcome.SUCCESS, completed_at=100.0))
    publisher.publish(_evaluated_result(cycle.CycleOutcome.FAILURE, completed_at=115.0))

    assert "kafka_backlog_drain_offset_lag{" in _render(publisher)
    assert publisher.business_metrics_stale is True


def test_group_auth_failure_end_to_end_keeps_states_and_withholds_every_value() -> None:
    """The state series stays present for every key during a complete failure,
    with the key's normally evaluated state (here `warmup`, backlog 0); fail-closed withholds
    all business values."""
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    ctx = bootstrapped_ctx(
        FakeBarrierConsumer({0: (0, 5)}), FakeAdminClient({("t", 0): ok_future(5)}), state, {0: 5}
    )
    state.record_group_auth_error()
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )

    result = cycle.run_cycle(ctx)
    publisher.publish(result)

    rendered = _render(publisher)
    assert result.outcome is cycle.CycleOutcome.FAILURE
    assert result.business.keys[("g", "t", 0)] == DrainResult(KeyState.WARMUP, 0, 0.0, False)
    state_lines = [line for line in rendered.splitlines() if "kafka_backlog_drain_state{" in line]
    assert len(state_lines) == 1 and 'state="warmup"' in state_lines[0]
    assert "kafka_backlog_drain_offset_lag{" not in rendered
    assert "kafka_backlog_drain_time_seconds{" not in rendered
    assert "kafka_backlog_drain_topic_offset_lag{" not in rendered


def test_no_group_auth_error_is_unaffected() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    ctx = _bootstrapped_ctx(state, {0: 0})

    assert cycle.run_cycle(ctx).outcome is cycle.CycleOutcome.SUCCESS
    assert ctx.cycle_state.collection_errors_total["auth"] == 0
