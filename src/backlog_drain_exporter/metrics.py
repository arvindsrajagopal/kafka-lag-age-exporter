"""Prometheus collectors: business/state and exporter health."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from importlib.metadata import version as _package_version
from typing import Protocol

import confluent_kafka
from prometheus_client.core import (
    CounterMetricFamily,
    GaugeMetricFamily,
    HistogramMetricFamily,
    Metric,
)
from prometheus_client.registry import Collector

from backlog_drain_exporter.clock import ClockReading, DurationHistogram
from backlog_drain_exporter.clock import now as clock_now
from backlog_drain_exporter.cycle import (
    BusinessSnapshot,
    CycleContext,
    GroupTopic,
    GroupTopicPartition,
    Publisher,
)
from backlog_drain_exporter.engine import PROGRESS_WINDOW_SECONDS

_NAMESPACE = "kafka_backlog_drain"
_REVISION_ENV = "BACKLOG_DRAIN_EXPORTER_REVISION"  # set by the image build
# The same shape `make image` accepts; anything else from the environment is not a revision.
_REVISION_PATTERN = re.compile(r"[A-Za-z0-9._-]{1,64}")
_KEY_LABELS = ["cluster", "consumer_group", "topic", "partition"]
_TOPIC_LABELS = ["cluster", "consumer_group", "topic"]


def _image_revision() -> str:
    """The image build's git revision, or empty when unset or not a plain revision."""
    value = os.environ.get(_REVISION_ENV, "")
    return value if _REVISION_PATTERN.fullmatch(value) else ""


def _key_label_values(cluster: str, key: GroupTopicPartition) -> list[str]:
    group, topic, partition = key
    return [cluster, group, topic, str(partition)]


def _topic_label_values(cluster: str, group_topic: GroupTopic) -> list[str]:
    group, topic = group_topic
    return [cluster, group, topic]


def _key_families(business: BusinessSnapshot, cluster: str) -> Iterator[Metric]:
    lag = GaugeMetricFamily(
        f"{_NAMESPACE}_offset_lag", "Raw backlog in offsets.", labels=_KEY_LABELS
    )
    drain_time = GaugeMetricFamily(
        f"{_NAMESPACE}_time_seconds",
        "Time to drain the backlog at the current rate.",
        labels=_KEY_LABELS,
    )
    capped = GaugeMetricFamily(
        f"{_NAMESPACE}_time_capped",
        "1 when time_seconds is the configured ceiling.",
        labels=_KEY_LABELS,
    )
    for key, result in sorted(business.keys.items()):
        values = _key_label_values(cluster, key)
        if result.raw_backlog is not None:
            lag.add_metric(values, result.raw_backlog)
        if result.drain_time_seconds is not None:
            drain_time.add_metric(values, result.drain_time_seconds)
            capped.add_metric(values, 1 if result.capped else 0)
    yield lag
    yield drain_time
    yield capped


def _state_family(business: BusinessSnapshot, cluster: str) -> Metric:
    family = GaugeMetricFamily(
        f"{_NAMESPACE}_state",
        "Diagnostic: the resolved state for this key (not a business value).",
        labels=[*_KEY_LABELS, "state"],
    )
    for key, result in sorted(business.keys.items()):
        family.add_metric([*_key_label_values(cluster, key), result.state.value], 1)
    return family


def _topic_families(business: BusinessSnapshot, cluster: str) -> Iterator[Metric]:
    lag = GaugeMetricFamily(
        f"{_NAMESPACE}_topic_offset_lag", "Aggregate backlog for the topic.", labels=_TOPIC_LABELS
    )
    drain_time = GaugeMetricFamily(
        f"{_NAMESPACE}_topic_time_seconds",
        "Aggregate drain time for the topic.",
        labels=_TOPIC_LABELS,
    )
    capped = GaugeMetricFamily(
        f"{_NAMESPACE}_topic_time_capped",
        "1 when the aggregate time is the configured ceiling.",
        labels=_TOPIC_LABELS,
    )
    reset_total = CounterMetricFamily(
        f"{_NAMESPACE}_offset_reset_total", "Reset/truncation events.", labels=_TOPIC_LABELS
    )
    for group_topic, aggregate in sorted(business.topics.items()):
        values = _topic_label_values(cluster, group_topic)
        if aggregate.offset_lag is not None:
            lag.add_metric(values, aggregate.offset_lag)
        if aggregate.drain_time_seconds is not None:
            drain_time.add_metric(values, aggregate.drain_time_seconds)
            capped.add_metric(values, 1 if aggregate.drain_time_capped else 0)
        reset_total.add_metric(values, aggregate.reset_total)
    yield lag
    yield drain_time
    yield capped
    yield reset_total


def _diagnostic_families(
    business: BusinessSnapshot, cluster: str, reading: ClockReading
) -> Iterator[Metric]:
    committed_offset = GaugeMetricFamily(
        f"{_NAMESPACE}_committed_offset", "The key's latest committed offset.", labels=_KEY_LABELS
    )
    high_watermark = GaugeMetricFamily(
        f"{_NAMESPACE}_high_watermark", "The topic-partition's high watermark.", labels=_KEY_LABELS
    )
    rate = GaugeMetricFamily(
        f"{_NAMESPACE}_committed_progress_rate",
        "Committed-offset progress rate in offsets/s.",
        labels=_KEY_LABELS,
    )
    pair_skew = GaugeMetricFamily(
        f"{_NAMESPACE}_pair_skew_seconds",
        "Skew between the committed-offset cut and the watermark observation.",
        labels=_KEY_LABELS,
    )
    offset_age = GaugeMetricFamily(
        f"{_NAMESPACE}_committed_offset_age_seconds",
        "Age of the exporter's committed-offset view for this key.",
        labels=_KEY_LABELS,
    )
    watermark_age = GaugeMetricFamily(
        f"{_NAMESPACE}_watermark_age_seconds",
        "Age of the watermark observation.",
        labels=_KEY_LABELS,
    )
    valid_as_of_ts = GaugeMetricFamily(
        f"{_NAMESPACE}_offsets_valid_as_of_timestamp_seconds",
        "Wall-clock time the committed-offset cut was valid as of.",
        labels=_KEY_LABELS,
    )
    observed_ts = GaugeMetricFamily(
        f"{_NAMESPACE}_watermark_observed_timestamp_seconds",
        "Wall-clock time the watermark was observed.",
        labels=_KEY_LABELS,
    )
    for key, diag in sorted(business.diagnostics.items()):
        values = _key_label_values(cluster, key)
        committed_offset.add_metric(values, diag.committed_offset)
        if diag.high_watermark is not None:
            high_watermark.add_metric(values, diag.high_watermark)
        if diag.rate is not None:
            rate.add_metric(values, diag.rate)
        offset_age_value = reading.monotonic - diag.offsets_valid_as_of
        offset_age.add_metric(values, offset_age_value)
        valid_as_of_ts.add_metric(values, reading.wall - offset_age_value)
        if diag.watermark_observed is not None:
            observed_monotonic, observed_wall = diag.watermark_observed
            pair_skew.add_metric(values, observed_monotonic - diag.offsets_valid_as_of)
            watermark_age.add_metric(values, reading.monotonic - observed_monotonic)
            observed_ts.add_metric(values, observed_wall)
    yield committed_offset
    yield high_watermark
    yield rate
    yield pair_skew
    yield offset_age
    yield watermark_age
    yield valid_as_of_ts
    yield observed_ts


class BusinessCollector(Collector):
    """Renders the published snapshot only, so every scrape sees one consistent cycle;
    never reads live state.py/Kafka data."""

    def __init__(
        self, publisher: Publisher, cluster_name: str, diagnostic_metrics_enabled: bool
    ) -> None:
        self._publisher = publisher
        self._cluster = cluster_name
        self._diagnostics_enabled = diagnostic_metrics_enabled

    def collect(self) -> Iterator[Metric]:
        business = self._publisher.business
        if business is None:
            return
        yield from _key_families(business, self._cluster)
        yield from _topic_families(business, self._cluster)
        if self._publisher.bootstrap_complete:
            yield _state_family(business, self._cluster)
        if self._diagnostics_enabled:
            yield from _diagnostic_families(business, self._cluster, clock_now())


_EXPORTER_NS = "kafka_backlog_drain_exporter"
_ERROR_CLASSES = (
    "config",
    "auth",
    "connectivity",
    "offset_stream",
    "watermark",
    "calculation",
    "metrics_endpoint",
)
_SKIP_REASONS = ("group_metadata", "group_state", "unknown_key_type")
_OUTCOMES = ("unknown", "success", "partial", "failure")

# One terse HELP line per unlabeled health series; `_gauge`/`_counter` look names up here so
# `_simple_values`'s tables only need to carry `(name, value)`.
_HELP = {
    "up": "Process serving /metrics.",
    "ready": "Ready for business metrics.",
    "bootstrap_complete": "Catch-up barrier cleared.",
    "business_metrics_available": "A snapshot is published.",
    "business_metrics_stale": "Snapshot is stale (grace mode).",
    "bootstrap_progress_ratio": "Replay progress, [0, 1].",
    "bootstrap_duration_seconds": "Bootstrap elapsed/duration.",
    "offsets_topic_partitions_bootstrapped": "Partitions past the barrier once.",
    "collection_interval_seconds": "Configured interval.",
    "progress_window_seconds": "Fixed rate baseline window.",
    "maximum_acceptable_pair_skew_seconds": "Configured max skew.",
    "snapshot_grace_seconds": "Configured grace window.",
    "max_drain_time_seconds": "Configured drain-time ceiling.",
    "max_pair_skew_seconds": "Observed max skew, valid pairs.",
    "max_committed_offset_age_seconds": "Age of committed-offset view.",
    "max_watermark_age_seconds": "Age of the oldest watermark used.",
    "offsets_topic_max_catchup_lag": "Max barrier catch-up lag.",
    "offsets_topic_partitions_fresh": "Partitions fresh this cycle.",
    "watermark_batches_in_flight_max": "Max outstanding list_offsets().",
    "groups_monitored": "Distinct groups monitored.",
    "group_partitions_monitored": "Group-partition keys monitored.",
    "topic_partitions_monitored": "Distinct topic-partitions monitored.",
    "state_capacity_limit": "Configured capacity limit.",
    "state_capacity_exceeded": "At or over capacity.",
    "last_successful_collection_timestamp_seconds": "Last non-failure cycle.",
    "offsets_topic_records_processed_total": "Records applied or skipped.",
    "skewed_samples_total": "Keys stale from excessive skew.",
    "collection_failures_total": "Complete-failure cycles.",
    "watermark_deadline_exceeded_total": "Cycles hitting the watermark deadline.",
    "state_capacity_rejected_total": "Keys rejected: capacity full.",
    "decoder_errors_total": "Malformed records.",
    "collection_duration_seconds": "One full collection cycle.",
    "watermark_phase_duration_seconds": "One watermark phase.",
    "collection_errors_total": "Classified errors seen.",
    "decoder_skipped_records_total": "Records skipped by design.",
}


class _CollectionHealth(Protocol):
    """Whole-cycle bookkeeping owned by `__main__.ExporterHealth`; a `Protocol` here
    avoids `metrics.py` importing the entry-point module `__main__.py` imports metrics from."""

    collection_failures_total: int
    last_success_at: float | None
    collection_duration: DurationHistogram


def _gauge(name: str, value: float) -> Metric:
    family = GaugeMetricFamily(f"{_EXPORTER_NS}_{name}", _HELP[name])
    family.add_metric([], value)
    return family


def _counter(name: str, value: float) -> Metric:
    family = CounterMetricFamily(f"{_EXPORTER_NS}_{name}", _HELP[name])
    family.add_metric([], value)
    return family


def _histogram(name: str, histogram: DurationHistogram) -> Metric:
    family = HistogramMetricFamily(f"{_EXPORTER_NS}_{name}", _HELP[name])
    family.add_metric([], histogram.cumulative_buckets(), histogram.sum)
    return family


def _labeled_counter_family(
    name: str, label: str, counts: dict[str, int], known: tuple[str, ...]
) -> Metric:
    family = CounterMetricFamily(f"{_EXPORTER_NS}_{name}", _HELP[name], labels=[label])
    for value in known:
        family.add_metric([value], counts.get(value, 0))
    return family


def _simple_values(
    ctx: CycleContext, publisher: Publisher, health: _CollectionHealth, reading: ClockReading
) -> tuple[list[tuple[str, float]], list[tuple[str, float]]]:
    """Every unlabeled health gauge/counter as `(name, value)`; help text comes from `_HELP`."""
    barrier, watermarks, cycle = ctx.barrier_state, ctx.watermark_state, ctx.cycle_state
    # Read the per-cycle value, never the live state: a scrape must not take the state lock.
    ratio = 1.0 if publisher.bootstrap_complete else barrier.last_progress_ratio
    duration = barrier.bootstrap_duration_frozen
    if duration is None:
        duration = reading.monotonic - barrier.bootstrap_started_at
    settings = ctx.settings

    gauges = [
        ("up", 1.0),
        ("ready", float(publisher.is_ready(reading.monotonic))),
        ("bootstrap_complete", float(publisher.bootstrap_complete)),
        ("business_metrics_available", float(publisher.business_metrics_available)),
        ("business_metrics_stale", float(publisher.business_metrics_stale)),
        ("bootstrap_progress_ratio", ratio),
        ("bootstrap_duration_seconds", duration),
        ("offsets_topic_partitions_bootstrapped", float(len(barrier.bootstrapped_partitions))),
        ("collection_interval_seconds", settings.collection_interval_seconds),
        ("progress_window_seconds", PROGRESS_WINDOW_SECONDS),
        ("maximum_acceptable_pair_skew_seconds", settings.max_pair_skew_seconds),
        ("snapshot_grace_seconds", settings.snapshot_grace_seconds),
        ("max_drain_time_seconds", settings.max_drain_time_seconds),
        ("max_pair_skew_seconds", cycle.max_pair_skew_seconds),
        ("max_committed_offset_age_seconds", cycle.max_committed_offset_age_seconds),
        ("max_watermark_age_seconds", cycle.max_watermark_age_seconds),
        ("offsets_topic_max_catchup_lag", barrier.last_max_catchup_lag),
        ("offsets_topic_partitions_fresh", float(barrier.last_partitions_fresh)),
        ("watermark_batches_in_flight_max", float(watermarks.batches_in_flight_max)),
        ("groups_monitored", float(cycle.groups_monitored)),
        ("group_partitions_monitored", float(cycle.group_partitions_monitored)),
        ("topic_partitions_monitored", float(cycle.topic_partitions_monitored)),
        ("state_capacity_limit", float(ctx.state.max_group_partitions)),
        ("state_capacity_exceeded", float(ctx.state.capacity_exceeded)),
    ]
    if health.last_success_at is not None:
        last_success_wall = reading.wall - (reading.monotonic - health.last_success_at)
        gauges.append(("last_successful_collection_timestamp_seconds", last_success_wall))

    counters = [
        ("offsets_topic_records_processed_total", float(ctx.state.records_processed_total)),
        ("skewed_samples_total", float(cycle.collection_errors_total.get("calculation", 0))),
        ("collection_failures_total", float(health.collection_failures_total)),
        ("watermark_deadline_exceeded_total", float(watermarks.deadline_exceeded_total)),
        ("state_capacity_rejected_total", float(ctx.state.capacity_rejected_total)),
        ("decoder_errors_total", float(ctx.state.decoder_errors_total)),
    ]
    return gauges, counters


class HealthCollector(Collector):
    """Exporter health metrics: process, collection, and state-store health only."""

    def __init__(self, ctx: CycleContext, publisher: Publisher, health: _CollectionHealth) -> None:
        self._ctx = ctx
        self._publisher = publisher
        self._health = health
        # Version labels never change for the process's life, so build_info is built once.
        build_info = GaugeMetricFamily(
            f"{_EXPORTER_NS}_build_info",
            "Exporter and client library versions.",
            labels=["version", "commit", "confluent_kafka_version", "librdkafka_version"],
        )
        # The commit is stamped by the image build; the exporter never runs git itself, so
        # a direct install without the variable emits it empty rather than invented.
        build_info.add_metric(
            [
                _package_version("backlog-drain-exporter"),
                _image_revision(),
                confluent_kafka.version()[0],
                confluent_kafka.libversion()[0],
            ],
            1,
        )
        self._build_info = build_info

    def collect(self) -> Iterator[Metric]:
        ctx, health = self._ctx, self._health
        reading = clock_now()
        yield self._build_info
        outcome = self._publisher.last_outcome
        outcome_value = outcome.value if outcome is not None else "unknown"
        outcome_family = GaugeMetricFamily(
            f"{_EXPORTER_NS}_last_collection_outcome",
            "One-hot: the last cycle's outcome.",
            labels=["outcome"],
        )
        for candidate in _OUTCOMES:
            outcome_family.add_metric([candidate], 1.0 if candidate == outcome_value else 0.0)
        yield outcome_family
        yield _labeled_counter_family(
            "collection_errors_total",
            "error_class",
            ctx.cycle_state.collection_errors_total,
            _ERROR_CLASSES,
        )
        yield _labeled_counter_family(
            "decoder_skipped_records_total",
            "reason",
            ctx.state.decoder_skipped_records_total,
            _SKIP_REASONS,
        )
        gauges, counters = _simple_values(ctx, self._publisher, health, reading)
        for name, value in gauges:
            yield _gauge(name, value)
        for name, value in counters:
            yield _counter(name, value)
        yield _histogram("collection_duration_seconds", health.collection_duration)
        yield _histogram("watermark_phase_duration_seconds", ctx.watermark_state.phase_duration)
