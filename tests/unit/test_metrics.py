"""Golden-output unit tests for the Prometheus collector."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, generate_latest

from kafka_lag_age_exporter.cycle import BusinessSnapshot, CycleOutcome, CycleResult, Publisher
from kafka_lag_age_exporter.engine import KeyDiagnostics, KeyState, LagAgeResult, TopicLagAge
from kafka_lag_age_exporter.metrics import BusinessCollector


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
# HELP kafka_backlog_drain_lag_age_seconds Seconds the topic's end has been ahead of the group.
# TYPE kafka_backlog_drain_lag_age_seconds gauge
kafka_backlog_drain_lag_age_seconds{cluster="cl",consumer_group="g",partition="0",topic="t"} 10.0
# HELP kafka_backlog_drain_lag_age_capped 1 when lag_age_seconds is a lower bound.
# TYPE kafka_backlog_drain_lag_age_capped gauge
kafka_backlog_drain_lag_age_capped{cluster="cl",consumer_group="g",partition="0",topic="t"} 0.0
# HELP kafka_backlog_drain_topic_offset_lag Aggregate backlog for the topic.
# TYPE kafka_backlog_drain_topic_offset_lag gauge
kafka_backlog_drain_topic_offset_lag{cluster="cl",consumer_group="g",topic="t"} 5.0
# HELP kafka_backlog_drain_topic_lag_age_seconds Worst partition's lag age for the topic.
# TYPE kafka_backlog_drain_topic_lag_age_seconds gauge
kafka_backlog_drain_topic_lag_age_seconds{cluster="cl",consumer_group="g",topic="t"} 10.0
# HELP kafka_backlog_drain_topic_lag_age_capped 1 when topic_lag_age_seconds is a lower bound.
# TYPE kafka_backlog_drain_topic_lag_age_capped gauge
kafka_backlog_drain_topic_lag_age_capped{cluster="cl",consumer_group="g",topic="t"} 0.0
# HELP kafka_backlog_drain_offset_reset_total Offset rewinds and offsets past the high watermark.
# TYPE kafka_backlog_drain_offset_reset_total counter
kafka_backlog_drain_offset_reset_total{cluster="cl",consumer_group="g",topic="t"} 0.0
# HELP kafka_backlog_drain_state Diagnostic: the resolved state for this key (not a business value).
# TYPE kafka_backlog_drain_state gauge
kafka_backlog_drain_state{cluster="cl",consumer_group="g",partition="0",state="ok",topic="t"} 1.0
"""


def test_golden_output_exact_text_for_a_single_ok_key() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): LagAgeResult(KeyState.OK, 5, 10.0, False)},
        topics={("g", "t"): TopicLagAge(5, 10.0, False, 0)},
    )
    registry = CollectorRegistry()
    registry.register(
        BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=False)
    )

    assert _render(registry) == _GOLDEN_OUTPUT


def test_golden_output_for_a_single_ok_key() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): LagAgeResult(KeyState.OK, 5, 10.0, False)},
        topics={("g", "t"): TopicLagAge(5, 10.0, False, 2)},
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
        'kafka_backlog_drain_lag_age_seconds{cluster="cl",consumer_group="g",partition="0",topic="t"}'
        " 10.0" in output
    )
    assert (
        'kafka_backlog_drain_lag_age_capped{cluster="cl",consumer_group="g",partition="0",topic="t"}'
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
        'kafka_backlog_drain_topic_lag_age_seconds{cluster="cl",consumer_group="g",topic="t"} 10.0'
        in output
    )
    assert (
        'kafka_backlog_drain_topic_lag_age_capped{cluster="cl",consumer_group="g",topic="t"} 0.0'
        in output
    )
    assert (
        'kafka_backlog_drain_offset_reset_total{cluster="cl",consumer_group="g",topic="t"} 2.0'
        in output
    )
    # Diagnostics disabled by default: no diagnostic series at all.
    assert "kafka_backlog_drain_committed_offset" not in output


def test_an_at_least_value_renders_capped() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): LagAgeResult(KeyState.OK, 5, 300.0, True)},
        topics={("g", "t"): TopicLagAge(5, 300.0, True, 0)},
    )
    registry = CollectorRegistry()
    registry.register(
        BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=False)
    )

    output = _render(registry)

    key = 'cluster="cl",consumer_group="g",partition="0",topic="t"'
    topic = 'cluster="cl",consumer_group="g",topic="t"'
    assert f"kafka_backlog_drain_lag_age_seconds{{{key}}} 300.0" in output
    assert f"kafka_backlog_drain_lag_age_capped{{{key}}} 1.0" in output
    assert f"kafka_backlog_drain_topic_lag_age_capped{{{topic}}} 1.0" in output


def test_omitted_values_produce_no_series() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): LagAgeResult(KeyState.STALE, None, None, False)},
        topics={("g", "t"): TopicLagAge(None, None, None, 0)},
    )
    registry = CollectorRegistry()
    registry.register(
        BusinessCollector(_publisher(business), "cl", diagnostic_metrics_enabled=False)
    )

    output = _render(registry)

    assert "kafka_backlog_drain_offset_lag{" not in output
    assert "kafka_backlog_drain_lag_age_seconds{" not in output
    assert "kafka_backlog_drain_lag_age_capped{" not in output
    assert "kafka_backlog_drain_topic_offset_lag{" not in output
    assert 'kafka_backlog_drain_state{cluster="cl"' in output  # still present: diagnostic


def test_nothing_published_before_bootstrap_completes() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): LagAgeResult(KeyState.OK, 5, 10.0, False)}, topics={}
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
        keys={("g", "t", 0): LagAgeResult(KeyState.OK, 5, 10.0, False)},
        topics={},
        diagnostics={
            ("g", "t", 0): KeyDiagnostics(
                committed_offset=95,
                high_watermark=100,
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
    assert "kafka_backlog_drain_committed_progress_rate" not in output  # no rate is computed
    assert f"kafka_backlog_drain_watermark_observed_timestamp_seconds{{{label}}} 2e+09" in output


def test_diagnostic_fields_omitted_when_watermark_unavailable() -> None:
    business = BusinessSnapshot(
        keys={("g", "t", 0): LagAgeResult(KeyState.UNAVAILABLE, None, None, False)},
        topics={},
        diagnostics={
            ("g", "t", 0): KeyDiagnostics(
                committed_offset=95,
                high_watermark=None,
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
    assert "kafka_backlog_drain_pair_skew_seconds{" not in output
    assert "kafka_backlog_drain_watermark_age_seconds{" not in output
    assert "kafka_backlog_drain_watermark_observed_timestamp_seconds{" not in output
    assert "kafka_backlog_drain_committed_offset{" in output
    assert "kafka_backlog_drain_committed_offset_age_seconds{" in output
