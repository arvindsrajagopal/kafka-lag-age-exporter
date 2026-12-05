"""Monitoring consumer construction, assignment, and poll loop."""

from __future__ import annotations

import re
import threading
from collections.abc import Callable
from dataclasses import dataclass, field

from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    TopicPartition,
)

from kafka_lag_age_exporter import decoder
from kafka_lag_age_exporter.config import Settings
from kafka_lag_age_exporter.state import StreamState

OFFSETS_TOPIC = "__consumer_offsets"
# Short so each batch, with its partition EOF events and position lift, is applied promptly
# rather than held while consume() waits to fill the batch.
POLL_TIMEOUT_SECONDS = 0.1


def create_consumer(properties: dict[str, str]) -> Consumer:
    """Construct the `-offsets` consumer with its forced properties."""
    return Consumer(properties)


def assign_all_partitions(consumer: Consumer, timeout: float) -> dict[int, int]:
    """Assign every `__consumer_offsets` partition at `OFFSET_BEGINNING`. Never `subscribe()`.

    Returns each partition's initial `applied_position`: its low watermark. Raises
    `KafkaException` if the topic's metadata carries an error (e.g. a missing ACL) or has no
    partitions, since `list_topics()` reports those in the metadata rather than raising.
    """
    metadata = consumer.list_topics(OFFSETS_TOPIC, timeout=timeout)
    topic = metadata.topics.get(OFFSETS_TOPIC)
    if topic is None or topic.error is not None or not topic.partitions:
        error = topic.error if topic is not None and topic.error is not None else None
        raise KafkaException(error or KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
    partitions = [
        TopicPartition(OFFSETS_TOPIC, partition_id, OFFSET_BEGINNING)
        for partition_id in topic.partitions
    ]
    consumer.assign(partitions)
    return {
        tp.partition: consumer.get_watermark_offsets(tp, timeout=timeout, cached=False)[0]
        for tp in partitions
    }


@dataclass
class PollContext:
    """Everything the poll loop needs to apply batches to state.

    `settings` is the single source for the monitoring group id and the group/topic filters
    — not duplicated here.
    """

    consumer: Consumer
    state: StreamState
    applied_position: dict[int, int]
    settings: Settings
    replay_pending: set[int] = field(default_factory=set)


def _passes(
    value: str, allowlist: tuple[re.Pattern[str], ...], denylist: tuple[re.Pattern[str], ...]
) -> bool:
    if any(pattern.fullmatch(value) for pattern in denylist):
        return False
    return not allowlist or any(pattern.fullmatch(value) for pattern in allowlist)


def _is_monitored(key: decoder.OffsetCommitKey, settings: Settings) -> bool:
    """Group/topic filters, matched with `re.fullmatch`; denylist wins."""
    if key.group == settings.monitoring_group_id:
        return False
    if not _passes(key.group, settings.group_allowlist, settings.group_denylist):
        return False
    return _passes(key.topic, settings.topic_allowlist, settings.topic_denylist)


def apply_batch(messages: list[Message], ctx: PollContext) -> None:
    """Apply one polled batch to state under the state lock, then notify barrier waiters."""
    with ctx.state.condition:
        records = 0
        try:
            for msg in messages:
                records += _apply_message(msg, ctx)
            _lift_to_consumer_positions(ctx)
        finally:  # records applied before a raising one are still counted and their progress woken
            ctx.state.records_processed_total += records
            ctx.state.condition.notify_all()


def lift_after_empty_pass(ctx: PollContext) -> None:
    """Apply the position lift for a pass that delivered nothing; wake waiters only on a rise."""
    with ctx.state.condition:
        if _lift_to_consumer_positions(ctx):
            ctx.state.condition.notify_all()


def _lift_to_consumer_positions(ctx: PollContext) -> bool:
    """Raise partitions not pending a reset replay to the consumer position; True if any rose."""
    # Under read_committed the consumer position already moves past commit markers, which take
    # an offset but are never delivered, so a partition ending in one is not left one short until
    # a later EOF. Every assigned partition is checked because a marker is often fetched on its
    # own; a pending replay's position may still be the pre-reset one; a failed lookup is retried
    # on the next pass.
    partitions = [
        TopicPartition(OFFSETS_TOPIC, partition)
        for partition in ctx.applied_position
        if partition not in ctx.replay_pending
    ]
    if not partitions:
        return False
    try:
        positions = ctx.consumer.position(partitions)
    except KafkaException:
        return False
    rose = False
    for tp in positions:
        if tp.offset >= 0 and tp.offset > ctx.applied_position[tp.partition]:
            ctx.applied_position[tp.partition] = tp.offset
            rose = True
    return rose


def _require_int(value: int | None) -> int:
    """librdkafka always sets this field on a delivered message; the stub types it optional."""
    if value is None:
        raise ValueError("expected a delivered message to report this field")
    return value


def _apply_message(msg: Message, ctx: PollContext) -> bool:
    """True when `msg` is a record; partition EOF and error events are not."""
    error = msg.error()
    if error is not None:
        _apply_partition_error(error, msg, ctx)
        return False
    partition = _require_int(msg.partition())
    raw_key = msg.key()
    if raw_key is not None:
        decoded_key = decoder.decode_key(raw_key)
        if isinstance(decoded_key, decoder.OffsetCommitKey):
            _apply_offset_commit(decoded_key, msg.value(), partition, ctx)
        elif isinstance(decoded_key, decoder.SkippedKey):
            ctx.state.record_skipped(decoded_key.reason)
        else:
            # A malformed key names no group-partition, so there is no key state to mark.
            ctx.state.decoder_errors_total += 1
    ctx.replay_pending.discard(partition)
    next_offset = _require_int(msg.offset()) + 1
    ctx.applied_position[partition] = max(ctx.applied_position[partition], next_offset)
    return True


def _apply_offset_commit(
    key: decoder.OffsetCommitKey,
    raw_value: bytes | None,
    coordinator_partition: int,
    ctx: PollContext,
) -> None:
    if not _is_monitored(key, ctx.settings):
        return
    decoded_value = decoder.decode_value(raw_value)
    if isinstance(decoded_value, decoder.Tombstone):
        ctx.state.delete(key.group, key.topic, key.partition)
    elif isinstance(decoded_value, decoder.OffsetCommitValue):
        ctx.state.apply_commit(
            key.group, key.topic, key.partition, decoded_value.offset, coordinator_partition
        )
    else:
        # ValueDecodeError: leave the key's existing offset untouched; mark it `decode_error` so
        # cycle.py publishes `stale` until the next decodable commit.
        ctx.state.record_decode_error(key.group, key.topic, key.partition)


def _apply_partition_error(error: KafkaError, msg: Message, ctx: PollContext) -> None:
    if msg.topic() is None:
        # A client-level (not partition-level) notification: real messages always report the
        # partition as an int (never `None`), so `topic()` is the reliable signal here.
        # librdkafka always sends FindCoordinator for `MONITORING_GROUP_ID` once `group.id` is
        # set, even though Fetches on manually assigned partitions never need a coordinator; a
        # missing Describe ACL on that group would otherwise pass silently.
        if error.code() == KafkaError.GROUP_AUTHORIZATION_FAILED:
            ctx.state.record_group_auth_error()
        return
    partition = _require_int(msg.partition())
    if error.code() == KafkaError._PARTITION_EOF:
        offset = _require_int(msg.offset())
        ctx.replay_pending.discard(partition)
        ctx.applied_position[partition] = max(ctx.applied_position[partition], offset)
        return
    if error.code() == KafkaError._AUTO_OFFSET_RESET:
        # librdkafka's local notification that it auto-reset this partition after
        # OFFSET_OUT_OF_RANGE (same delivery channel as _PARTITION_EOF, in order with the
        # partition's records); with `auto.offset.reset=earliest` it now refetches from the
        # start. Our keys for it are no longer trustworthy, so they are cleared, and nothing of
        # it counts as applied until the replay re-reads it: the old position must not let the
        # barrier pass it meanwhile. Replayed records (and a partition EOF, emitted once the
        # fetch reaches the end) advance it from 0 with no query on this thread; the barrier
        # treats a position below the low watermark as the low watermark, and an empty
        # partition passes at once.
        ctx.state.clear_coordinator_partition(partition)
        ctx.applied_position[partition] = 0
        ctx.replay_pending.add(partition)
        return
    # Any other partition error (e.g. a leader reassignment in progress) is retried
    # transparently by librdkafka; continue without touching state or position.


def run(
    ctx: PollContext,
    stop: threading.Event,
    poll_timeout: float = POLL_TIMEOUT_SECONDS,
    batch_size: int = 500,
    on_iteration: Callable[[], None] | None = None,
) -> None:
    """Poll the `-offsets` consumer until `stop` is set, applying each pass to state.

    `on_iteration`, when given, is called once per loop pass regardless of whether any messages
    arrived — the poll thread's liveness heartbeat.
    """
    while not stop.is_set():
        messages = ctx.consumer.consume(num_messages=batch_size, timeout=poll_timeout)
        if messages:
            apply_batch(messages, ctx)
        else:
            lift_after_empty_pass(ctx)
        if on_iteration is not None:
            on_iteration()
