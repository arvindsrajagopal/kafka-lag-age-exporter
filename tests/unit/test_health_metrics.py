"""Unit tests for the exporter-health Prometheus collector."""

from __future__ import annotations

from typing import Any

import confluent_kafka
import pytest
from prometheus_client import CollectorRegistry, generate_latest

from kafka_lag_age_exporter import metrics as metrics_module
from kafka_lag_age_exporter.__main__ import ExporterHealth
from kafka_lag_age_exporter.barrier import BarrierState, bootstrap_progress_ratio
from kafka_lag_age_exporter.clock import ClockReading
from kafka_lag_age_exporter.config import Settings, build_kafka_client_properties
from kafka_lag_age_exporter.cycle import (
    BusinessSnapshot,
    CycleContext,
    CycleOutcome,
    CycleResult,
    CycleState,
    Publisher,
)
from kafka_lag_age_exporter.metrics import HealthCollector
from kafka_lag_age_exporter.state import StreamState
from kafka_lag_age_exporter.watermarks import WatermarkCollectorState


def _settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "cluster_name": "test-cluster",
        "monitoring_group_id": "__exporter",
        "collection_interval_seconds": 15,
        "offsets_catchup_timeout_seconds": 2.0,
        "watermark_request_timeout_ms": 3000,
        "watermark_collection_deadline_seconds": 2.0,
        "watermark_batch_size": 5000,
        "max_watermark_batches_in_flight": 4,
        "max_pair_skew_seconds": 30,
        "allow_pair_skew_below_recommended": False,
        "fail_closed": True,
        "snapshot_grace_seconds": 5,
        "lag_age_fine_history_seconds": 3600,
        "lag_age_coarse_step_seconds": 900,
        "lag_age_max_history_seconds": 43200,
        "max_group_partitions": 100_000,
        "state_gc_cycles": 2,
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
    return Settings(**values)


def _ctx(
    *,
    state: StreamState | None = None,
    applied_position: dict[int, int] | None = None,
    barrier_state: BarrierState | None = None,
    watermark_state: WatermarkCollectorState | None = None,
    cycle_state: CycleState | None = None,
    settings: Settings | None = None,
) -> CycleContext:
    return CycleContext(
        consumer=object(),
        admin=object(),
        state=state if state is not None else StreamState(),
        applied_position=applied_position if applied_position is not None else {},
        barrier_state=barrier_state if barrier_state is not None else BarrierState(),
        watermark_state=watermark_state
        if watermark_state is not None
        else WatermarkCollectorState(),
        cycle_state=cycle_state if cycle_state is not None else CycleState(),
        settings=settings if settings is not None else _settings(),
    )


def _publisher(**overrides: Any) -> Publisher:
    values: dict[str, Any] = {
        "fail_closed": True,
        "snapshot_grace_seconds": 5,
        "collection_interval_seconds": 15,
    }
    values.update(overrides)
    return Publisher(**values)


def _render(ctx: CycleContext, publisher: Publisher, health: ExporterHealth) -> str:
    registry = CollectorRegistry()
    registry.register(HealthCollector(ctx, publisher, health))
    return generate_latest(registry).decode()


def _fixed_reading(monotonic: float, wall: float, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics_module, "clock_now", lambda: ClockReading(monotonic, wall))


def test_up_and_build_info(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LAG_AGE_EXPORTER_REVISION", raising=False)  # direct install
    output = _render(_ctx(), _publisher(), ExporterHealth())

    assert "kafka_lag_age_exporter_up 1.0" in output
    label = (
        f'commit="",confluent_kafka_version="{confluent_kafka.version()[0]}",'
        f'librdkafka_version="{confluent_kafka.libversion()[0]}"'
    )
    assert label in output
    assert "kafka_lag_age_exporter_build_info{" in output


def test_build_info_commit_comes_from_the_image_build(monkeypatch: pytest.MonkeyPatch) -> None:
    """The image build stamps the git revision; the exporter never runs git itself."""
    monkeypatch.setenv("LAG_AGE_EXPORTER_REVISION", "abc1234def56")
    output = _render(_ctx(), _publisher(), ExporterHealth())

    assert 'commit="abc1234def56"' in output


def test_the_image_revision_is_never_passed_to_the_kafka_clients() -> None:
    """The image sets the revision in every container; a `KAFKA_` name would be read as a client
    property, which librdkafka rejects at start-up."""
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        metrics_module._REVISION_ENV: "abc1234def56",
    }
    consumer, admin = build_kafka_client_properties(env, "monitor-group")

    assert "abc1234def56" not in {**consumer, **admin}.values()


@pytest.mark.parametrize("value", ["abc;rm -rf x", "release/1.0", "a" * 65, 'x"y'])
def test_build_info_commit_is_empty_for_a_value_that_is_not_a_plain_revision(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("LAG_AGE_EXPORTER_REVISION", value)
    output = _render(_ctx(), _publisher(), ExporterHealth())

    assert 'commit=""' in output


def test_last_collection_outcome_one_hot_unknown_before_first_cycle() -> None:
    output = _render(_ctx(), _publisher(), ExporterHealth())

    assert 'kafka_lag_age_exporter_last_collection_outcome{outcome="unknown"} 1.0' in output
    assert 'kafka_lag_age_exporter_last_collection_outcome{outcome="success"} 0.0' in output
    assert 'kafka_lag_age_exporter_last_collection_outcome{outcome="partial"} 0.0' in output
    assert 'kafka_lag_age_exporter_last_collection_outcome{outcome="failure"} 0.0' in output
    assert "kafka_lag_age_exporter_offsets_topic_max_view_behind_seconds 0.0" in output


def test_last_collection_outcome_one_hot_after_a_cycle() -> None:
    publisher = _publisher()
    business = BusinessSnapshot(keys={}, topics={})
    publisher.publish(CycleResult(CycleOutcome.PARTIAL, business, 100.0, True, ()))

    output = _render(_ctx(), publisher, ExporterHealth())

    assert 'kafka_lag_age_exporter_last_collection_outcome{outcome="partial"} 1.0' in output
    assert 'kafka_lag_age_exporter_last_collection_outcome{outcome="success"} 0.0' in output
    assert 'kafka_lag_age_exporter_last_collection_outcome{outcome="unknown"} 0.0' in output


def test_collection_errors_and_decoder_skipped_preseeded_with_every_class() -> None:
    cycle_state = CycleState()
    cycle_state.record_error("watermark")
    cycle_state.record_error("watermark")
    state = StreamState()
    state.decoder_skipped_records_total["group_metadata"] = 3

    output = _render(_ctx(state=state, cycle_state=cycle_state), _publisher(), ExporterHealth())

    for error_class in (
        "config",
        "auth",
        "connectivity",
        "offset_stream",
        "calculation",
        "metrics_endpoint",
    ):
        assert f'error_class="{error_class}"' in output
    assert 'kafka_lag_age_exporter_collection_errors_total{error_class="internal"} 0.0' in output
    assert 'kafka_lag_age_exporter_collection_errors_total{error_class="watermark"} 2.0' in output
    for reason in ("group_state", "unknown_key_type"):
        assert f'reason="{reason}"' in output
    assert (
        'kafka_lag_age_exporter_decoder_skipped_records_total{reason="group_metadata"} 3.0'
        in output
    )


def test_histogram_buckets_and_shared_bucket_list() -> None:
    health = ExporterHealth()
    health.collection_duration.observe(0.02)
    health.collection_duration.observe(0.3)
    watermark_state = WatermarkCollectorState()
    watermark_state.phase_duration.observe(10.0)

    output = _render(_ctx(watermark_state=watermark_state), _publisher(), health)

    assert 'kafka_lag_age_exporter_collection_duration_seconds_bucket{le="0.05"} 1.0' in output
    assert 'kafka_lag_age_exporter_collection_duration_seconds_bucket{le="0.5"} 2.0' in output
    assert 'kafka_lag_age_exporter_collection_duration_seconds_bucket{le="+Inf"} 2.0' in output
    assert "kafka_lag_age_exporter_collection_duration_seconds_sum 0.32" in output
    assert "kafka_lag_age_exporter_collection_duration_seconds_count 2.0" in output
    assert 'kafka_lag_age_exporter_watermark_phase_duration_seconds_bucket{le="15"} 1.0' in output


def test_bootstrap_progress_and_duration(monkeypatch: pytest.MonkeyPatch) -> None:
    _fixed_reading(monotonic=1_100.0, wall=2_000_000_000.0, monkeypatch=monkeypatch)
    barrier_state = BarrierState()
    barrier_state.low_watermarks = {0: 100, 1: 100}
    barrier_state.latest_targets = {0: 200, 1: 200}
    barrier_state.bootstrap_started_at = 1_000.0
    barrier_state.bootstrapped_partitions = {0}
    applied_position = {0: 150, 1: 100}
    # The barrier stores the ratio each cycle; the scrape only reads the stored value.
    barrier_state.last_progress_ratio = bootstrap_progress_ratio(barrier_state, applied_position)

    output = _render(
        _ctx(barrier_state=barrier_state, applied_position=applied_position),
        _publisher(),
        ExporterHealth(),
    )

    assert "kafka_lag_age_exporter_bootstrap_progress_ratio 0.25" in output
    assert "kafka_lag_age_exporter_bootstrap_duration_seconds 100.0" in output
    assert "kafka_lag_age_exporter_offsets_topic_partitions_bootstrapped 1.0" in output


def test_bootstrap_progress_ratio_is_one_once_publisher_reports_complete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _fixed_reading(monotonic=1_100.0, wall=2_000_000_000.0, monkeypatch=monkeypatch)
    barrier_state = BarrierState()
    barrier_state.low_watermarks = {0: 100}
    barrier_state.latest_targets = {0: 200}
    barrier_state.bootstrap_duration_frozen = 42.0
    publisher = _publisher()
    business = BusinessSnapshot(keys={}, topics={})
    publisher.publish(CycleResult(CycleOutcome.SUCCESS, business, 100.0, True, ()))

    output = _render(
        _ctx(barrier_state=barrier_state, applied_position={0: 150}), publisher, ExporterHealth()
    )

    assert "kafka_lag_age_exporter_bootstrap_progress_ratio 1.0" in output
    assert "kafka_lag_age_exporter_bootstrap_duration_seconds 42.0" in output


def test_empty_values_when_the_cycle_has_no_valid_pairs(monkeypatch: pytest.MonkeyPatch) -> None:
    _fixed_reading(monotonic=1_000.0, wall=2_000_000_000.0, monkeypatch=monkeypatch)

    output = _render(_ctx(), _publisher(), ExporterHealth())

    assert "kafka_lag_age_exporter_max_pair_skew_seconds 0.0" in output
    assert "kafka_lag_age_exporter_max_committed_offset_age_seconds 0.0" in output
    assert "kafka_lag_age_exporter_max_watermark_age_seconds 0.0" in output
    assert "kafka_lag_age_exporter_last_successful_collection_timestamp_seconds" not in output


def test_valid_pair_metrics_are_the_cycles_own_values(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both ages are fixed at `cycle_completed_at` (cycle.py), so a scrape 30 s after
    that cycle serves them unchanged rather than growing them by the scrape's own time."""
    _fixed_reading(monotonic=1_100.0, wall=2_000_000_000.0, monkeypatch=monkeypatch)
    cycle_state = CycleState()
    cycle_state.max_pair_skew_seconds = 7.5
    cycle_state.max_committed_offset_age_seconds = 50.0
    cycle_state.max_watermark_age_seconds = 20.0
    health = ExporterHealth()
    health.last_success_at = 1_070.0

    output = _render(_ctx(cycle_state=cycle_state), _publisher(), health)

    assert "kafka_lag_age_exporter_max_pair_skew_seconds 7.5" in output
    assert "kafka_lag_age_exporter_max_committed_offset_age_seconds 50.0" in output
    assert "kafka_lag_age_exporter_max_watermark_age_seconds 20.0" in output
    assert "kafka_lag_age_exporter_last_successful_collection_timestamp_seconds" in output


def test_barrier_and_watermark_phase_gauges() -> None:
    barrier_state = BarrierState()
    barrier_state.last_max_catchup_lag = 12.0
    barrier_state.last_partitions_fresh = 4
    barrier_state.last_max_view_behind = 45.0
    watermark_state = WatermarkCollectorState()
    watermark_state.batches_in_flight_max = 3
    watermark_state.deadline_exceeded_total = 2

    output = _render(
        _ctx(barrier_state=barrier_state, watermark_state=watermark_state),
        _publisher(),
        ExporterHealth(),
    )

    assert "kafka_lag_age_exporter_offsets_topic_max_catchup_lag 12.0" in output
    assert "kafka_lag_age_exporter_offsets_topic_partitions_fresh 4.0" in output
    assert "kafka_lag_age_exporter_offsets_topic_max_view_behind_seconds 45.0" in output
    assert "kafka_lag_age_exporter_watermark_batches_in_flight_max 3.0" in output
    assert "kafka_lag_age_exporter_watermark_deadline_exceeded_total 2.0" in output


def test_monitored_counts_come_from_the_cycle_scoped_fields_not_a_live_state_scan() -> None:
    """`run_cycle` computes these once from its own locked snapshot scan; the
    collector must read them from `CycleState`, never re-scan `state.py` on every scrape."""
    cycle_state = CycleState()
    cycle_state.groups_monitored = 2
    cycle_state.group_partitions_monitored = 5
    cycle_state.topic_partitions_monitored = 3

    output = _render(_ctx(cycle_state=cycle_state), _publisher(), ExporterHealth())

    assert "kafka_lag_age_exporter_groups_monitored 2.0" in output
    assert "kafka_lag_age_exporter_group_partitions_monitored 5.0" in output
    assert "kafka_lag_age_exporter_topic_partitions_monitored 3.0" in output


def test_capacity_gauges_and_rejected_total() -> None:
    state = StreamState(max_group_partitions=2)
    state.apply_commit("g1", "t1", 0, 10, coordinator_partition=0)  # 1/2
    state.apply_commit("g1", "t2", 0, 10, coordinator_partition=0)  # 2/2: at capacity
    state.apply_commit("g2", "t1", 1, 10, coordinator_partition=0)  # rejected: over capacity
    state.apply_commit("g3", "t1", 2, 10, coordinator_partition=0)  # rejected: over capacity

    output = _render(_ctx(state=state), _publisher(), ExporterHealth())

    assert "kafka_lag_age_exporter_state_capacity_limit 2.0" in output
    assert "kafka_lag_age_exporter_state_capacity_exceeded 1.0" in output
    assert "kafka_lag_age_exporter_state_capacity_rejected_total 2.0" in output


def test_configured_value_passthroughs() -> None:
    settings = _settings(
        collection_interval_seconds=20,
        max_pair_skew_seconds=45,
        snapshot_grace_seconds=6,
        lag_age_max_history_seconds=7200,
    )

    output = _render(
        _ctx(settings=settings, cycle_state=CycleState(watermark_history_entries=2)),
        _publisher(),
        ExporterHealth(),
    )

    assert "kafka_lag_age_exporter_collection_interval_seconds 20.0" in output
    assert "kafka_lag_age_exporter_maximum_acceptable_pair_skew_seconds 45.0" in output
    assert "kafka_lag_age_exporter_snapshot_grace_seconds 6.0" in output
    assert "kafka_lag_age_exporter_max_history_seconds 7200.0" in output
    assert "kafka_lag_age_exporter_watermark_history_entries 2.0" in output
    assert "progress_window_seconds" not in output
    assert "max_drain_time_seconds" not in output


def test_remaining_counters() -> None:
    state = StreamState()
    state.records_processed_total = 500
    state.decoder_errors_total = 3
    cycle_state = CycleState()
    cycle_state.record_error("calculation")
    cycle_state.record_error("calculation")
    health = ExporterHealth()
    health.collection_failures_total = 4

    output = _render(_ctx(state=state, cycle_state=cycle_state), _publisher(), health)

    assert "kafka_lag_age_exporter_offsets_topic_records_processed_total 500.0" in output
    assert "kafka_lag_age_exporter_decoder_errors_total 3.0" in output
    assert "kafka_lag_age_exporter_collection_failures_total 4.0" in output
    assert "kafka_lag_age_exporter_skewed_samples_total 2.0" in output
