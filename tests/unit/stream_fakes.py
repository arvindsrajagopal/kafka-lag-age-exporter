"""Shared fakes for the monitoring-consumer tests: a scripted consumer, raw
`__consumer_offsets` records, and a poll context."""

from __future__ import annotations

import re
from typing import Any

from confluent_kafka import OFFSET_INVALID, KafkaError, TopicPartition

from kafka_lag_age_exporter import offsets_stream
from kafka_lag_age_exporter.config import Settings


class FakeTopicMetadata:
    def __init__(self, partition_ids: list[int], error: KafkaError | None = None) -> None:
        self.partitions = {p: object() for p in partition_ids}
        self.error = error


class FakeClusterMetadata:
    def __init__(self, topic: str, partition_ids: list[int]) -> None:
        self.topics = {topic: FakeTopicMetadata(partition_ids)}


class FakeConsumer:
    def __init__(
        self, watermarks: dict[int, tuple[int, int]], positions: dict[int, int] | None = None
    ) -> None:
        self._watermarks = watermarks
        self.positions = positions if positions is not None else {}
        self.list_topics_calls: list[tuple[str | None, float]] = []
        self.assigned: list[TopicPartition] | None = None
        self.subscribe_called = False
        self.commit_called = False

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> Any:
        self.list_topics_calls.append((topic, timeout))
        return FakeClusterMetadata(topic or "", sorted(self._watermarks))

    def assign(self, partitions: list[TopicPartition]) -> None:
        self.assigned = partitions

    def get_watermark_offsets(
        self, partition: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        assert cached is False
        return self._watermarks[partition.partition]

    def position(self, partitions: list[TopicPartition]) -> list[TopicPartition]:
        """The local fetch position; an unset one reads as librdkafka's invalid offset."""
        return [
            TopicPartition(tp.topic, tp.partition, self.positions.get(tp.partition, OFFSET_INVALID))
            for tp in partitions
        ]

    def subscribe(self, *args: Any, **kwargs: Any) -> None:
        self.subscribe_called = True

    def commit(self, *args: Any, **kwargs: Any) -> None:
        self.commit_called = True


def encode_string(value: str | bytes) -> bytes:
    body = value.encode("utf-8") if isinstance(value, str) else value
    return len(body).to_bytes(2, "big", signed=True) + body


def encode_key(group: str | bytes, topic: str | bytes, partition: int, key_type: int = 1) -> bytes:
    return (
        key_type.to_bytes(2, "big", signed=True)
        + encode_string(group)
        + encode_string(topic)
        + partition.to_bytes(4, "big", signed=True)
    )


def encode_value(offset: int, metadata: str = "") -> bytes:
    return (
        (0).to_bytes(2, "big", signed=True)
        + offset.to_bytes(8, "big", signed=True)
        + encode_string(metadata)
        + (0).to_bytes(8, "big", signed=True)
    )


def stream_settings(
    monitoring_group_id: str = "monitor",
    group_allowlist: tuple[re.Pattern[str], ...] = (),
    group_denylist: tuple[re.Pattern[str], ...] = (),
    topic_allowlist: tuple[re.Pattern[str], ...] = (),
    topic_denylist: tuple[re.Pattern[str], ...] = (),
) -> Settings:
    return Settings(
        cluster_name="test-cluster",
        monitoring_group_id=monitoring_group_id,
        collection_interval_seconds=15,
        offsets_catchup_timeout_seconds=3,
        watermark_request_timeout_ms=3000,
        watermark_collection_deadline_seconds=7.5,
        watermark_batch_size=5000,
        max_watermark_batches_in_flight=4,
        max_pair_skew_seconds=30,
        allow_pair_skew_below_recommended=False,
        fail_closed=True,
        snapshot_grace_seconds=0,
        lag_age_fine_history_seconds=3600,
        lag_age_coarse_step_seconds=900,
        lag_age_max_history_seconds=43200,
        max_group_partitions=100000,
        state_gc_cycles=20,
        group_allowlist=group_allowlist,
        group_denylist=group_denylist,
        topic_allowlist=topic_allowlist,
        topic_denylist=topic_denylist,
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


DEFAULT_SETTINGS = stream_settings()


class FakeError:
    def __init__(self, code: int) -> None:
        self._code = code

    def code(self) -> int:
        return self._code


class FakeMessage:
    def __init__(
        self,
        partition: int | None,
        offset: int,
        key: bytes | None = None,
        value: bytes | None = None,
        error: FakeError | None = None,
        topic: str | None = "__consumer_offsets",
    ) -> None:
        self._partition = partition
        self._offset = offset
        self._key = key
        self._value = value
        self._error = error
        self._topic = topic

    def partition(self) -> int | None:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def error(self) -> FakeError | None:
        return self._error

    def topic(self) -> str | None:
        return self._topic


def commit_message(
    partition: int, offset: int, group: str, topic: str, tp_partition: int = 0
) -> FakeMessage:
    return FakeMessage(
        partition=partition,
        offset=offset,
        key=encode_key(group, topic, tp_partition),
        value=encode_value(offset * 10),
    )


def eof_message(partition: int, offset: int) -> FakeMessage:
    error = FakeError(KafkaError._PARTITION_EOF)
    return FakeMessage(partition=partition, offset=offset, error=error)


def stream_context(
    applied_position: dict[int, int],
    consumer: object = None,
    settings: Settings = DEFAULT_SETTINGS,
) -> offsets_stream.PollContext:
    return offsets_stream.PollContext(
        consumer=consumer if consumer is not None else FakeConsumer(watermarks={}),  # type: ignore[arg-type]
        state=offsets_stream.StreamState(),
        applied_position=applied_position,
        settings=settings,
    )


def reset_message(partition: int) -> FakeMessage:
    return FakeMessage(
        partition=partition, offset=0, error=FakeError(KafkaError._AUTO_OFFSET_RESET)
    )
