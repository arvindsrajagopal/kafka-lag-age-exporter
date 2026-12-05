"""Unit tests for the monitoring consumer: construction, assignment, and the poll loop."""

from __future__ import annotations

import re
import threading
from typing import Any

import pytest
from confluent_kafka import OFFSET_BEGINNING, KafkaError, KafkaException, TopicPartition
from stream_fakes import (
    FakeClusterMetadata,
    FakeConsumer,
    FakeError,
    FakeMessage,
    FakeTopicMetadata,
    commit_message,
    encode_key,
    eof_message,
    reset_message,
    stream_context,
    stream_settings,
)

from kafka_lag_age_exporter import offsets_stream


def test_create_consumer_passes_properties_to_the_client(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    class _RecordingConsumer:
        def __init__(self, config: dict[str, str]) -> None:
            captured["config"] = config

    monkeypatch.setattr(offsets_stream, "Consumer", _RecordingConsumer)
    properties = {
        "bootstrap.servers": "broker:9092",
        "group.id": "kafka-lag-age-exporter-offsets",
        "enable.auto.commit": "false",
    }

    offsets_stream.create_consumer(properties)

    assert captured["config"] == properties


def test_assign_all_partitions_assigns_at_offset_beginning_and_returns_low_watermarks() -> None:
    fake = FakeConsumer(watermarks={0: (5, 20), 1: (0, 0), 2: (100, 150)})

    applied_position = offsets_stream.assign_all_partitions(fake, timeout=5.0)  # type: ignore[arg-type]

    assert fake.list_topics_calls == [(offsets_stream.OFFSETS_TOPIC, 5.0)]
    assert fake.assigned is not None
    assert [(tp.topic, tp.partition, tp.offset) for tp in fake.assigned] == [
        (offsets_stream.OFFSETS_TOPIC, 0, OFFSET_BEGINNING),
        (offsets_stream.OFFSETS_TOPIC, 1, OFFSET_BEGINNING),
        (offsets_stream.OFFSETS_TOPIC, 2, OFFSET_BEGINNING),
    ]
    assert applied_position == {0: 5, 1: 0, 2: 100}


def test_assign_all_partitions_never_subscribes_or_commits() -> None:
    fake = FakeConsumer(watermarks={0: (0, 0)})

    offsets_stream.assign_all_partitions(fake, timeout=5.0)  # type: ignore[arg-type]

    assert not fake.subscribe_called
    assert not fake.commit_called


class _MetadataOnlyConsumer:
    """`list_topics()` returns `__consumer_offsets` with an error and no partitions, as librdkafka
    does for a missing ACL or a not-yet-created topic, rather than raising."""

    def __init__(self, error: KafkaError | None) -> None:
        self._error = error
        self.assigned: list[TopicPartition] | None = None

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> Any:
        metadata = FakeClusterMetadata(topic or "", [])
        metadata.topics[topic or ""] = FakeTopicMetadata([], error=self._error)
        return metadata

    def assign(self, partitions: list[TopicPartition]) -> None:
        self.assigned = partitions


@pytest.mark.parametrize(
    ("error", "expected_code"),
    [
        (KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED), KafkaError.TOPIC_AUTHORIZATION_FAILED),
        (None, KafkaError.UNKNOWN_TOPIC_OR_PART),
    ],
)
def test_assign_all_partitions_raises_on_metadata_error_or_no_partitions(
    error: KafkaError | None, expected_code: int
) -> None:
    """A metadata-level error must not "succeed" with nothing assigned."""
    fake = _MetadataOnlyConsumer(error)

    with pytest.raises(KafkaException) as raised:
        offsets_stream.assign_all_partitions(fake, timeout=5.0)  # type: ignore[arg-type]

    assert raised.value.args[0].code() == expected_code
    assert fake.assigned is None


def test_apply_batch_advances_applied_position_past_gaps_on_eof() -> None:
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    messages = [
        commit_message(partition=0, offset=5, group="g", topic="t"),
        eof_message(partition=0, offset=42),
    ]

    offsets_stream.apply_batch(messages, ctx)

    assert applied_position == {0: 42}


def test_apply_batch_counts_records_but_not_eof_or_error_events() -> None:
    """Partition EOF and error events are not records, so they are not counted."""
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    messages = [
        commit_message(partition=0, offset=5, group="g", topic="t"),
        FakeMessage(partition=0, offset=6, key=encode_key("g", "t", 0, key_type=2), value=b"x"),
        eof_message(partition=0, offset=42),
        FakeMessage(partition=0, offset=0, error=FakeError(KafkaError.LEADER_NOT_AVAILABLE)),
    ]

    offsets_stream.apply_batch(messages, ctx)
    offsets_stream.apply_batch(messages, ctx)

    assert ctx.state.records_processed_total == 4


def test_apply_batch_wakes_waiters_for_records_applied_before_one_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    notified: list[bool] = []
    monkeypatch.setattr(ctx.state.condition, "notify_all", lambda: notified.append(True))
    messages = [
        commit_message(partition=0, offset=5, group="g", topic="t"),
        FakeMessage(partition=None, offset=6, key=encode_key("g", "t", 0)),
    ]

    with pytest.raises(ValueError):
        offsets_stream.apply_batch(messages, ctx)

    assert ctx.state.records_processed_total == 1
    assert applied_position == {0: 6}
    assert notified == [True]


def test_apply_batch_counts_skipped_keys_by_reason_and_advances_position() -> None:
    applied_position = {0: 0, 1: 0}
    ctx = stream_context(applied_position)
    messages = [
        FakeMessage(partition=0, offset=3, key=encode_key("g", "t", 0, key_type=2), value=b"x"),
        FakeMessage(partition=0, offset=7, key=encode_key("g", "t", 0, key_type=3), value=b"x"),
        FakeMessage(partition=1, offset=9, key=encode_key("g", "t", 0, key_type=99), value=b"x"),
        FakeMessage(partition=1, offset=11, key=encode_key("g", "t", 0, key_type=2), value=None),
    ]

    offsets_stream.apply_batch(messages, ctx)

    assert ctx.state.decoder_skipped_records_total == {
        "group_metadata": 2,
        "group_state": 1,
        "unknown_key_type": 1,
    }
    assert applied_position == {0: 8, 1: 12}
    assert ctx.state.decoder_errors_total == 0
    assert ctx.state.get("g", "t", 0) is None


@pytest.mark.parametrize(
    "raw_key",
    [
        pytest.param(encode_key("g", "t", 0)[:-1], id="truncated"),
        pytest.param(b"\x00", id="shorter-than-key-type"),
        pytest.param(encode_key(b"\xff\xfe", "t", 0), id="group-not-utf8"),
        pytest.param(encode_key("g", b"\xc3\x28", 0), id="topic-not-utf8"),
    ],
)
def test_apply_batch_counts_a_malformed_offset_commit_key_and_advances_position(
    raw_key: bytes,
) -> None:
    """Dropped without creating state or marking any existing key, counted once."""
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    messages = [
        commit_message(partition=0, offset=0, group="g", topic="t"),
        FakeMessage(partition=0, offset=4, key=raw_key, value=b"x"),
    ]

    offsets_stream.apply_batch(messages, ctx)

    assert ctx.state.decoder_errors_total == 1
    assert applied_position == {0: 5}
    assert len(ctx.state) == 1
    committed = ctx.state.get("g", "t", 0)
    assert committed is not None
    assert committed.decode_error is False


def test_apply_batch_applies_group_and_topic_filters() -> None:
    applied_position = {0: 0}
    settings = stream_settings(
        group_denylist=(re.compile("blocked-group"),),
        topic_allowlist=(re.compile("allowed-topic"),),
    )
    ctx = stream_context(applied_position, settings=settings)
    messages = [
        commit_message(partition=0, offset=0, group="blocked-group", topic="allowed-topic"),
        commit_message(partition=0, offset=1, group="ok-group", topic="other-topic"),
        commit_message(partition=0, offset=2, group="ok-group", topic="allowed-topic"),
    ]

    offsets_stream.apply_batch(messages, ctx)

    assert ctx.state.get("blocked-group", "allowed-topic", 0) is None
    assert ctx.state.get("ok-group", "other-topic", 0) is None
    assert ctx.state.get("ok-group", "allowed-topic", 0) is not None
    assert applied_position == {0: 3}


def test_apply_batch_excludes_the_monitoring_group_even_with_no_filters() -> None:
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    messages = [commit_message(partition=0, offset=0, group="monitor", topic="t")]

    offsets_stream.apply_batch(messages, ctx)

    assert ctx.state.get("monitor", "t", 0) is None
    assert applied_position == {0: 1}


def test_apply_batch_is_idempotent_on_replay() -> None:
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    messages = [
        commit_message(partition=0, offset=0, group="g", topic="t"),
        commit_message(partition=0, offset=1, group="g", topic="t"),
    ]

    offsets_stream.apply_batch(messages, ctx)
    first_pass_state = ctx.state.get("g", "t", 0)
    first_pass_position = dict(applied_position)

    offsets_stream.apply_batch(messages, ctx)

    assert applied_position == first_pass_position
    assert ctx.state.get("g", "t", 0) == first_pass_state
    committed = ctx.state.get("g", "t", 0)
    assert committed is not None
    assert committed.latest_committed_offset == 10  # offset=1 -> value offset*10


def test_apply_batch_last_writer_wins_within_a_batch() -> None:
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    messages = [
        commit_message(partition=0, offset=1, group="g", topic="t"),
        commit_message(partition=0, offset=0, group="g", topic="t"),
    ]

    offsets_stream.apply_batch(messages, ctx)

    # Messages are applied in partition offset order, so the offset=0 record (last in this list)
    # is the last write even though its committed offset value is smaller.
    committed = ctx.state.get("g", "t", 0)
    assert committed is not None
    assert committed.latest_committed_offset == 0


def test_apply_batch_tombstone_deletes_the_key() -> None:
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    messages = [
        commit_message(partition=0, offset=0, group="g", topic="t"),
        FakeMessage(partition=0, offset=1, key=encode_key("g", "t", 0), value=None),
    ]

    offsets_stream.apply_batch(messages, ctx)

    assert ctx.state.get("g", "t", 0) is None


def test_apply_batch_value_decode_error_marks_key_and_leaves_offset_untouched() -> None:
    """A malformed value doesn't update the key, but marks it `decode_error`."""
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    messages = [
        commit_message(partition=0, offset=0, group="g", topic="t"),
        FakeMessage(partition=0, offset=1, key=encode_key("g", "t", 0), value=b"\x00\x63"),
    ]

    offsets_stream.apply_batch(messages, ctx)

    committed = ctx.state.get("g", "t", 0)
    assert committed is not None
    assert committed.latest_committed_offset == 0  # unchanged: value=offset*10 for offset=0
    assert committed.decode_error is True
    assert ctx.state.decoder_errors_total == 1


def test_apply_batch_value_decode_error_recovers_on_next_decodable_commit() -> None:
    applied_position = {0: 0}
    ctx = stream_context(applied_position)
    messages = [
        commit_message(partition=0, offset=0, group="g", topic="t"),
        FakeMessage(partition=0, offset=1, key=encode_key("g", "t", 0), value=b"\x00\x63"),
        commit_message(partition=0, offset=2, group="g", topic="t"),
    ]

    offsets_stream.apply_batch(messages, ctx)

    committed = ctx.state.get("g", "t", 0)
    assert committed is not None
    assert committed.decode_error is False


def test_apply_batch_ignores_client_level_errors_with_no_partition() -> None:
    applied_position = {0: 5}
    ctx = stream_context(applied_position)
    ctx.state.apply_commit("g", "t", 0, offset=50, coordinator_partition=0)
    # _PARTITION_EOF would index applied_position[partition]; only the topic guard prevents that.
    eof_without_partition = FakeError(KafkaError._PARTITION_EOF)
    message = FakeMessage(partition=None, offset=0, error=eof_without_partition, topic=None)

    offsets_stream.apply_batch([message], ctx)

    assert ctx.state.get("g", "t", 0) is not None
    assert applied_position == {0: 5}
    assert ctx.state.group_auth_errors_total == 0


def test_apply_batch_counts_a_group_authorization_failure() -> None:
    """A missing Describe ACL on `MONITORING_GROUP_ID` surfaces as a client-level
    FindCoordinator failure (real partition is never `None`; `topic()` is the true signal)."""
    applied_position = {0: 5}
    ctx = stream_context(applied_position)
    group_auth_error = FakeError(KafkaError.GROUP_AUTHORIZATION_FAILED)
    message = FakeMessage(partition=0, offset=0, error=group_auth_error, topic=None)

    offsets_stream.apply_batch([message], ctx)
    offsets_stream.apply_batch([message], ctx)

    assert ctx.state.group_auth_errors_total == 2
    assert applied_position == {0: 5}


def test_apply_batch_ignores_other_partition_errors() -> None:
    applied_position = {0: 5}
    ctx = stream_context(applied_position)
    ctx.state.apply_commit("g", "t", 0, offset=50, coordinator_partition=0)
    leader_error = FakeError(KafkaError.LEADER_NOT_AVAILABLE)
    other_error = FakeMessage(partition=0, offset=0, error=leader_error)

    offsets_stream.apply_batch([other_error], ctx)

    assert ctx.state.get("g", "t", 0) is not None
    assert applied_position == {0: 5}


def test_run_stops_when_stop_event_is_set() -> None:
    applied_position = {0: 0}
    stop = threading.Event()

    class _StoppingConsumer(FakeConsumer):
        def __init__(self) -> None:
            super().__init__(watermarks={})
            self.consume_calls = 0

        def consume(self, num_messages: int, timeout: float) -> list[FakeMessage]:
            self.consume_calls += 1
            stop.set()
            return [commit_message(partition=0, offset=0, group="g", topic="t")]

    consumer = _StoppingConsumer()
    ctx = stream_context(applied_position, consumer=consumer)

    offsets_stream.run(ctx, stop=stop)

    assert consumer.consume_calls == 1
    assert applied_position == {0: 1}


def test_run_calls_on_iteration_every_pass_whether_or_not_messages_arrived() -> None:
    """The poll thread's liveness heartbeat beats every loop pass, not just on a batch."""
    applied_position = {0: 0}
    stop = threading.Event()
    iterations = 0

    class _EmptyThenStoppingConsumer(FakeConsumer):
        def __init__(self) -> None:
            super().__init__(watermarks={})
            self.consume_calls = 0

        def consume(self, num_messages: int, timeout: float) -> list[FakeMessage]:
            self.consume_calls += 1
            if self.consume_calls >= 3:
                stop.set()
            return []

    consumer = _EmptyThenStoppingConsumer()
    ctx = stream_context(applied_position, consumer=consumer)

    def on_iteration() -> None:
        nonlocal iterations
        iterations += 1

    offsets_stream.run(ctx, stop=stop, on_iteration=on_iteration)

    assert consumer.consume_calls == 3
    assert iterations == 3


def test_apply_batch_lifts_the_position_past_a_trailing_commit_marker() -> None:
    """The undelivered marker at offset 8 does not leave the partition one offset short."""
    applied_position = {0: 0, 1: 3}
    consumer = FakeConsumer(watermarks={}, positions={0: 9})
    ctx = stream_context(applied_position, consumer=consumer)

    offsets_stream.apply_batch([commit_message(partition=0, offset=7, group="g", topic="t")], ctx)

    assert applied_position == {0: 9, 1: 3}  # partition 1's unset (invalid) position is ignored


def test_apply_batch_never_lowers_the_position_from_the_consumer() -> None:
    applied_position = {0: 12}
    ctx = stream_context(applied_position, consumer=FakeConsumer(watermarks={}, positions={0: 5}))

    offsets_stream.apply_batch([eof_message(partition=0, offset=12)], ctx)

    assert applied_position == {0: 12}


@pytest.mark.parametrize("invalid", [-1, -1001])
def test_apply_batch_ignores_a_negative_consumer_position(invalid: int) -> None:
    applied_position = {0: 4}
    consumer = FakeConsumer(watermarks={}, positions={0: invalid})
    ctx = stream_context(applied_position, consumer=consumer)

    offsets_stream.apply_batch([commit_message(partition=0, offset=4, group="g", topic="t")], ctx)

    assert applied_position == {0: 5}


def test_a_pending_reset_replay_is_not_lifted_by_the_stale_consumer_position() -> None:
    """The stale position (50) cannot undo a reset until the replay delivers a record or EOF."""
    applied_position = {0: 50, 1: 50}
    consumer = FakeConsumer(watermarks={}, positions={0: 50, 1: 50})
    ctx = stream_context(applied_position, consumer=consumer)

    offsets_stream.apply_batch([reset_message(0)], ctx)
    assert applied_position == {0: 0, 1: 50}

    offsets_stream.apply_batch([commit_message(partition=1, offset=50, group="g", topic="t")], ctx)
    assert applied_position == {0: 0, 1: 51}  # still pending after another partition's batch

    consumer.positions[0] = 4
    offsets_stream.apply_batch([commit_message(partition=0, offset=2, group="g", topic="t")], ctx)
    assert applied_position[0] == 4  # the replay began, so the fresh position counts


def test_the_poll_timeout_is_short() -> None:
    """A long consume() batching wait would hold an applied batch and its EOF events."""
    assert offsets_stream.POLL_TIMEOUT_SECONDS <= 0.1
    seen: list[float] = []
    stop = threading.Event()

    class _OnePassConsumer(FakeConsumer):
        def consume(self, num_messages: int, timeout: float) -> list[FakeMessage]:
            seen.append(timeout)
            stop.set()
            return []

    offsets_stream.run(stream_context({0: 0}, consumer=_OnePassConsumer(watermarks={})), stop)

    assert seen == [offsets_stream.POLL_TIMEOUT_SECONDS]


class _CountingCondition(threading.Condition):
    def __init__(self) -> None:
        super().__init__()
        self.notifies = 0

    def notify_all(self) -> None:
        self.notifies += 1
        super().notify_all()


class _EmptyPassConsumer(FakeConsumer):
    """Delivers nothing for `passes` passes, then stops the loop."""

    def __init__(self, positions: dict[int, int], stop: threading.Event, passes: int = 1) -> None:
        super().__init__(watermarks={}, positions=positions)
        self._stop = stop
        self._passes = passes

    def consume(self, num_messages: int, timeout: float) -> list[FakeMessage]:
        self._passes -= 1
        if self._passes <= 0:
            self._stop.set()
        return []


def test_an_empty_pass_lifts_past_a_marker_fetched_on_its_own_and_wakes_waiters() -> None:
    """The marker usually arrives in a fetch of its own, after the transaction's records."""
    applied_position = {0: 8, 1: 3}
    stop = threading.Event()
    ctx = stream_context(applied_position, consumer=_EmptyPassConsumer({0: 9, 1: 3}, stop))
    condition = _CountingCondition()
    ctx.state.condition = condition

    offsets_stream.run(ctx, stop)

    assert applied_position == {0: 9, 1: 3}
    assert condition.notifies == 1


def test_an_empty_pass_with_no_position_change_does_not_wake_waiters() -> None:
    applied_position = {0: 9, 1: 3}
    stop = threading.Event()
    consumer = _EmptyPassConsumer({0: 9, 1: -1001}, stop, passes=3)
    ctx = stream_context(applied_position, consumer=consumer)
    condition = _CountingCondition()
    ctx.state.condition = condition

    offsets_stream.run(ctx, stop)

    assert applied_position == {0: 9, 1: 3}
    assert condition.notifies == 0


def test_an_eof_ends_a_pending_reset_replay_so_a_later_pass_lifts_again() -> None:
    applied_position = {0: 50}
    stop = threading.Event()
    consumer = _EmptyPassConsumer({0: 50}, stop)
    ctx = stream_context(applied_position, consumer=consumer)

    offsets_stream.apply_batch([reset_message(0)], ctx)
    offsets_stream.lift_after_empty_pass(ctx)
    assert applied_position == {0: 0}  # the stale position is ignored while pending

    consumer.positions[0] = 0
    offsets_stream.apply_batch([eof_message(partition=0, offset=0)], ctx)  # empty after reset
    assert ctx.replay_pending == set()

    consumer.positions[0] = 6
    offsets_stream.run(ctx, stop)
    assert applied_position == {0: 6}


def test_a_failed_position_lookup_skips_the_lift_without_stopping_the_loop() -> None:
    applied_position = {0: 2}
    stop = threading.Event()

    class _FailingPositionConsumer(_EmptyPassConsumer):
        def position(self, partitions: list[TopicPartition]) -> list[TopicPartition]:
            raise KafkaException(KafkaError(KafkaError._STATE))

    consumer = _FailingPositionConsumer({0: 9}, stop, passes=2)
    offsets_stream.run(stream_context(applied_position, consumer=consumer), stop)

    assert applied_position == {0: 2}
