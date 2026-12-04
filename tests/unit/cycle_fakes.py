"""Shared fakes for the cycle tests: settings, a scripted barrier source, and an
AdminClient answering `list_offsets()` with pre-scripted futures."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any

from confluent_kafka import KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import OffsetSpec
from conftest import BarrierAdmin

from kafka_lag_age_exporter import cycle
from kafka_lag_age_exporter.barrier import BarrierState
from kafka_lag_age_exporter.config import Settings
from kafka_lag_age_exporter.state import StreamState
from kafka_lag_age_exporter.watermarks import WatermarkCollectorState

GENEROUS_TIMEOUT = 2.0


def cycle_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "cluster_name": "test-cluster",
        "monitoring_group_id": "__exporter",
        "collection_interval_seconds": 15,
        "offsets_catchup_timeout_seconds": GENEROUS_TIMEOUT,
        "watermark_request_timeout_ms": 3000,
        "watermark_collection_deadline_seconds": GENEROUS_TIMEOUT,
        "watermark_batch_size": 5000,
        "max_watermark_batches_in_flight": 4,
        "max_pair_skew_seconds": 30,
        "allow_pair_skew_below_recommended": False,
        "fail_closed": True,
        "snapshot_grace_seconds": 0,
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


class FakeBarrierConsumer:
    """Scripts the barrier phase's `(low, LSO)` per partition, via `BarrierAdmin`."""

    def __init__(
        self,
        watermarks: dict[int, tuple[int, int]],
        failures: set[int] | None = None,
        raises: BaseException | None = None,
    ) -> None:
        self._watermarks = watermarks
        self._failures = failures or set()
        self._raises = raises

    def get_watermark_offsets(
        self, tp: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        if self._raises is not None:
            raise self._raises
        if tp.partition in self._failures:
            raise KafkaException("query failed")
        return self._watermarks[tp.partition]


def ok_future(offset: int) -> Future[Any]:
    future: Future[Any] = Future()
    future.set_result(ResultInfo(offset))
    return future


def err_future(exc: BaseException) -> Future[Any]:
    future: Future[Any] = Future()
    future.set_exception(exc)
    return future


def transport_error() -> Future[Any]:
    return err_future(KafkaException(KafkaError(KafkaError._TRANSPORT)))


@dataclass(frozen=True)
class ResultInfo:
    offset: int


@dataclass
class FakeAdminClient:
    """Answers `list_offsets()` with pre-scripted futures per topic-partition."""

    answers: dict[tuple[str, int], Future[Any]]

    def list_offsets(
        self, topic_partition_offsets: dict[TopicPartition, OffsetSpec], **kwargs: Any
    ) -> dict[TopicPartition, Future[Any]]:
        return {tp: self.answers[(tp.topic, tp.partition)] for tp in topic_partition_offsets}


def make_ctx(
    consumer: Any,
    admin: Any,
    state: StreamState,
    applied_position: dict[int, int],
    settings: Settings | None = None,
) -> cycle.CycleContext:
    return cycle.CycleContext(
        consumer=consumer,
        admin=BarrierAdmin(consumer, admin),
        state=state,
        applied_position=applied_position,
        barrier_state=BarrierState(),
        watermark_state=WatermarkCollectorState(),
        cycle_state=cycle.CycleState(),
        settings=settings or cycle_settings(),
    )


def bootstrapped_ctx(
    consumer: Any, admin: Any, state: StreamState, applied_position: dict[int, int]
) -> cycle.CycleContext:
    """A context whose barrier state already completed bootstrap for every partition."""
    ctx = make_ctx(consumer, admin, state, applied_position)
    ctx.barrier_state.bootstrapped_partitions.update(applied_position)
    return ctx
