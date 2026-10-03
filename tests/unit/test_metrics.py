"""Golden-output unit tests for the Prometheus collector."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, generate_latest

from backlog_drain_exporter.cycle import BusinessSnapshot, CycleOutcome, CycleResult, Publisher
from backlog_drain_exporter.engine import DrainResult, KeyDiagnostics, KeyState, TopicAggregate
from backlog_drain_exporter.metrics import BusinessCollector


def _publisher(business: BusinessSnapshot, *, bootstrap_complete: bool = True) -> Publisher:
    publisher = Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )
    publisher.publish(CycleResult(CycleOutcome.SUCCESS, business, 100.0, bootstrap_complete, ()))
    return publisher


def _render(registry: CollectorRegistry) -> str:
    return generate_latest(registry).decode()


_GOLDEN_OUTPUT = """\
# HELP kafka_backlog_drain_offset_lag Raw backlog in offsets.
# TYPE kafka_backlog_drain_offset_lag gauge
kafka_backlog_drain_offset_lag{cluster="cl",consumer_group="g",partition="0",topic="t"} 5.0
# HELP kafka_backlog_drain_time_seconds Time to drain the backlog at the current rate.
# TYPE kafka_backlog_drain_time_seconds gauge
kafka_backlog_drain_time_seconds{cluster="cl",consumer_group="g",partition="0",topic="t"} 10.0
# HELP kafka_backlog_drain_time_capped 1 when time_seconds is the configured ceiling.
# TYPE kafka_backlog_drain_time_capped gauge
kafka_backlog_drain_time_capped{cluster="cl",consumer_group="g",partition="0",topic="t"} 0.0
# HELP kafka_backlog_drain_topic_offset_lag Aggregate backlog for the topic.
# TYPE kafka_backlog_drain_topic_offset_lag gauge
kafka_backlog_drain_topic_offset_lag{cluster="cl",consumer_group="g",topic="t"} 5.0
# HELP kafka_backlog_drain_topic_time_seconds Aggregate drain time for the topic.
# TYPE kafka_backlog_drain_topic_time_seconds gauge
kafka_backlog_drain_topic_time_seconds{cluster="cl",consumer_group="g",topic="t"} 10.0
# HELP kafka_backlog_drain_topic_time_capped 1 when the aggregate time is the configured ceiling.
# TYPE kafka_backlog_drain_topic_time_capped gauge
kafka_backlog_drain_topic_time_capped{cluster="cl",consumer_group="g",topic="t"} 0.0
# HELP kafka_backlog_drain_offset_reset_total Reset/truncation events.
# TYPE kafka_backlog_drain_offset_reset_total counter
kafka_backlog_drain_offset_reset_total{cluster="cl",consumer_group="g",topic="t"} 0.0
# HELP kafka_backlog_drain_state Diagnostic: the resolved state for this key (not a business value).
# TYPE kafka_backlog_drain_state gauge
kafka_backlog_drain_state{cluster="cl",consumer_group="g",partition="0",state="ok",topic="t"} 1.0
"""


def test_golden_output_exact_text_for_a_single_ok_key() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): DrainResult(KeyState.OK, 5, 10.0, False)},
        topics={("g", "t"): TopicAggregate(5, 10.0, False, 0)},
    )
    registry = CollectorRegistry()
    registry.register(
        BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=False)
    )

    assert _render(registry) == _GOLDEN_OUTPUT


def test_golden_output_for_a_single_ok_key() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): DrainResult(KeyState.OK, 5, 10.0, False)},
        topics={("g", "t"): TopicAggregate(5, 10.0, False, 2)},
    )
    registry = CollectorRegistry()
    registry.register(
        BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=False)
    )

    output = _render(registry)

    assert (
        'kafka_backlog_drain_offset_lag{cluster="cl",consumer_group="g",partition="0",topic="t"}'
        " 5.0" in output
    )
    assert (
        'kafka_backlog_drain_time_seconds{cluster="cl",consumer_group="g",partition="0",topic="t"}'
        " 10.0" in output
    )
    assert (
        'kafka_backlog_drain_time_capped{cluster="cl",consumer_group="g",partition="0",topic="t"}'
        " 0.0" in output
    )
    assert (
        'kafka_backlog_drain_state{cluster="cl",consumer_group="g",partition="0",state="ok",topic="t"}'
        " 1.0" in output
    )
    assert (
        'kafka_backlog_drain_topic_offset_lag{cluster="cl",consumer_group="g",topic="t"} 5.0'
        in output
    )
    assert (
        'kafka_backlog_drain_topic_time_seconds{cluster="cl",consumer_group="g",topic="t"} 10.0'
        in output
    )
    assert (
        'kafka_backlog_drain_topic_time_capped{cluster="cl",consumer_group="g",topic="t"} 0.0'
        in output
    )
    assert (
        'kafka_backlog_drain_offset_reset_total{cluster="cl",consumer_group="g",topic="t"} 2.0'
        in output
    )
    # Diagnostics disabled by default: no diagnostic series at all.
    assert "kafka_backlog_drain_committed_offset" not in output


def test_plus_inf_written_literally() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): DrainResult(KeyState.OK, 5, float("inf"), False)},
        topics={("g", "t"): TopicAggregate(5, float("inf"), False, 0)},
    )
    registry = CollectorRegistry()
    registry.register(
        BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=False)
    )

    output = _render(registry)

    assert (
        'kafka_backlog_drain_time_seconds{cluster="cl",consumer_group="g",partition="0",topic="t"}'
        " +Inf" in output
    )
    assert (
        'kafka_backlog_drain_topic_time_seconds{cluster="cl",consumer_group="g",topic="t"} +Inf'
        in output
    )


def test_omitted_values_produce_no_series() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): DrainResult(KeyState.STALE, None, None, False)},
        topics={("g", "t"): TopicAggregate(None, None, None, 0)},
    )
    registry = CollectorRegistry()
    registry.register(
        BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=False)
    )

    output = _render(registry)

    assert "kafka_backlog_drain_offset_lag{" not in output
    assert "kafka_backlog_drain_time_seconds{" not in output
    assert "kafka_backlog_drain_time_capped{" not in output
    assert "kafka_backlog_drain_topic_offset_lag{" not in output
    assert 'kafka_backlog_drain_state{cluster="cl"' in output  # still present: diagnostic


def test_nothing_published_before_bootstrap_completes() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): DrainResult(KeyState.OK, 5, 10.0, False)}, topics={}
    )
    registry = CollectorRegistry()
    registry.register(
        BusinessCollector(
            _publisher(business, bootstrap_complete=False), "cl", diagnostic_metrics_enabled=False
        )
    )

    output = _render(registry)

    assert output == ""


def test_diagnostics_rendered_only_when_enabled() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): DrainResult(KeyState.OK, 5, 10.0, False)},
        topics={},
        diagnostics={
            ("g", "t", 0): KeyDiagnostics(
                committed_offset=95,
                high_watermark=100,
                rate=1.0,
                offsets_valid_as_of=1000.0,
                watermark_observed=(1000.0, 2_000_000_000.0),
            )
        },
    )
    registry = CollectorRegistry()
    disabled = BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=False)
    registry.register(disabled)
    assert "kafka_backlog_drain_committed_offset" not in _render(registry)

    enabled_registry = CollectorRegistry()
    enabled_registry.register(
        BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=True)
    )
    output = _render(enabled_registry)

    label = 'cluster="cl",consumer_group="g",partition="0",topic="t"'
    assert f"kafka_backlog_drain_committed_offset{{{label}}} 95.0" in output
    assert f"kafka_backlog_drain_high_watermark{{{label}}} 100.0" in output
    assert f"kafka_backlog_drain_committed_progress_rate{{{label}}} 1.0" in output
    assert f"kafka_backlog_drain_watermark_observed_timestamp_seconds{{{label}}} 2e+09" in output


def test_diagnostic_fields_omitted_when_watermark_unavailable() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): DrainResult(KeyState.UNAVAILABLE, None, None, False)},
        topics={},
        diagnostics={
            ("g", "t", 0): KeyDiagnostics(
                committed_offset=95,
                high_watermark=None,
                rate=None,
                offsets_valid_as_of=1000.0,
                watermark_observed=None,
            )
        },
    )
    registry = CollectorRegistry()
    registry.register(
        BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=True)
    )

    output = _render(registry)

    assert "kafka_backlog_drain_high_watermark{" not in output
    assert "kafka_backlog_drain_committed_progress_rate{" not in output
    assert "kafka_backlog_drain_pair_skew_seconds{" not in output
    assert "kafka_backlog_drain_watermark_age_seconds{" not in output
    assert "kafka_backlog_drain_watermark_observed_timestamp_seconds{" not in output
    assert "kafka_backlog_drain_committed_offset{" in output
    assert "kafka_backlog_drain_committed_offset_age_seconds{" in output
