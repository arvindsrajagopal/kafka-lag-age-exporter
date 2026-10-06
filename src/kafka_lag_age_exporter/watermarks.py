"""AdminClient.list_offsets collector."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import Future
from dataclasses import dataclass, field
from typing import Any

from confluent_kafka import IsolationLevel, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec  # type: ignore[attr-defined]

from kafka_lag_age_exporter.clock import ClockReading, DurationHistogram
from kafka_lag_age_exporter.clock import now as clock_now
from kafka_lag_age_exporter.config import Settings

TopicPartitionKey = tuple[str, int]

_AUTH_CODES = frozenset(
    {
        KafkaError._AUTHENTICATION,
        KafkaError.SASL_AUTHENTICATION_FAILED,
        KafkaError.TOPIC_AUTHORIZATION_FAILED,
        KafkaError.GROUP_AUTHORIZATION_FAILED,
        KafkaError.CLUSTER_AUTHORIZATION_FAILED,
        KafkaError.DELEGATION_TOKEN_AUTHORIZATION_FAILED,
        KafkaError.TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
    }
)
_CONNECTIVITY_CODES = frozenset(
    {
        KafkaError._TRANSPORT,
        KafkaError._TIMED_OUT,
        KafkaError._TIMED_OUT_QUEUE,
        KafkaError.REQUEST_TIMED_OUT,
        KafkaError.BROKER_NOT_AVAILABLE,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
        KafkaError.LEADER_NOT_AVAILABLE,
        KafkaError.ELIGIBLE_LEADERS_NOT_AVAILABLE,
        KafkaError.PREFERRED_LEADER_NOT_AVAILABLE,
        KafkaError.REPLICA_NOT_AVAILABLE,
    }
)
_UNKNOWN_TOPIC_CODES = frozenset(
    {
        KafkaError.UNKNOWN_TOPIC_OR_PART,
        KafkaError.UNKNOWN_TOPIC_ID,
        KafkaError._UNKNOWN_TOPIC,
        # Empirically (real cp83 cluster): a topic that was never created fails list_offsets()
        # locally with this generic librdkafka code, not a broker-side UNKNOWN_TOPIC_OR_PART.
        KafkaError._NOENT,
    }
)
# Retried once per cycle: a batch whose cached leader metadata just expired can wait
# about 3 s for librdkafka's leader lookup, past the default request timeout.
_TIMEOUT_CODES = frozenset(
    {KafkaError._TIMED_OUT, KafkaError._TIMED_OUT_QUEUE, KafkaError.REQUEST_TIMED_OUT}
)


def classify_watermark_error(code: int) -> str:
    """Classify a `list_offsets()` failure code."""
    if code in _AUTH_CODES:
        return "auth"
    if code in _CONNECTIVITY_CODES:
        return "connectivity"
    if code in _UNKNOWN_TOPIC_CODES:
        return "unknown_topic"
    return "other"


@dataclass(frozen=True, slots=True)
class WatermarkSuccess:
    """A successful high-watermark query for one topic-partition."""

    offset: int
    observed_at: ClockReading


@dataclass(frozen=True, slots=True)
class WatermarkFailure:
    """A failed high-watermark query for one topic-partition."""

    reason: str


WatermarkResult = WatermarkSuccess | WatermarkFailure


@dataclass(frozen=True, slots=True)
class WatermarkPhaseConfig:
    """Batching and deadline knobs for one watermark collection phase."""

    batch_size: int
    max_batches_in_flight: int
    request_timeout_seconds: float
    deadline_seconds: float

    @classmethod
    def from_settings(cls, settings: Settings) -> WatermarkPhaseConfig:
        return cls(
            batch_size=settings.watermark_batch_size,
            max_batches_in_flight=settings.max_watermark_batches_in_flight,
            request_timeout_seconds=settings.watermark_request_timeout_ms / 1000,
            deadline_seconds=settings.watermark_collection_deadline_seconds,
        )


@dataclass
class WatermarkCollectorState:
    """Watermark-collector bookkeeping carried across collection cycles."""

    deadline_exceeded_total: int = 0
    collection_errors_total: int = 0
    batches_in_flight_max: int = 0
    phase_duration: DurationHistogram = field(default_factory=DurationHistogram)


@dataclass
class _CollectionState:
    deadline: float
    pending: list[list[TopicPartition]] = field(default_factory=list)
    in_flight: list[dict[TopicPartition, Future[Any]]] = field(default_factory=list)
    results: dict[TopicPartitionKey, WatermarkResult] = field(default_factory=dict)
    timed_out: set[TopicPartitionKey] = field(default_factory=set)
    round: int = 0  # 1 once the retry round starts
    # Guards only done-callbacks against the round change and the retry snapshot; single
    # dict/set writes elsewhere rely on the GIL, as before.
    lock: threading.Lock = field(default_factory=threading.Lock)
    deadline_hit: bool = False
    deadline_affected: int = 0


def _batched(topic_partitions: list[TopicPartition], batch_size: int) -> list[list[TopicPartition]]:
    return [
        topic_partitions[i : i + batch_size] for i in range(0, len(topic_partitions), batch_size)
    ]


def _classify(info: Any, now: Callable[[], ClockReading]) -> WatermarkResult:
    if info.offset < 0:
        return WatermarkFailure(reason="invalid_offset")
    return WatermarkSuccess(offset=info.offset, observed_at=now())


def _record_error(key: TopicPartitionKey, code: int, collection: _CollectionState) -> None:
    if code in _TIMEOUT_CODES:
        collection.timed_out.add(key)
    collection.results.setdefault(key, WatermarkFailure(reason=classify_watermark_error(code)))


def _classify_on_completion(
    tp: TopicPartition,
    collection: _CollectionState,
    now: Callable[[], ClockReading],
) -> Callable[[Future[Any]], None]:
    """Classify a future the moment it completes, independent of `_drain`'s scan order.

    Fires whenever the broker actually answers, not whenever `_drain`'s sequential loop reaches
    this partition (which, behind a slow straggler in the same batch, could be much later).
    `setdefault` makes the first write for a key win, on either side of that race.
    """
    key = (tp.topic, tp.partition)
    dispatched_in = collection.round

    def _record(future: Future[Any]) -> None:
        with collection.lock:
            # A first-round callback running after the retry round began must not overwrite
            # the retry's result; `_drain` has already classified every first-round future.
            if collection.round != dispatched_in:
                return
            try:
                info = future.result()
            except KafkaException as exc:
                _record_error(key, exc.args[0].code(), collection)
                return
            collection.results.setdefault(key, _classify(info, now))

    return _record


def _dispatch(
    admin: AdminClient,
    config: WatermarkPhaseConfig,
    collection: _CollectionState,
    monotonic: Callable[[], float],
    now: Callable[[], ClockReading],
    reserve: float,
) -> None:
    """Dispatch pending batches within the in-flight bound while `reserve` s fit the deadline."""
    while (
        collection.pending
        and len(collection.in_flight) < config.max_batches_in_flight
        and monotonic() + reserve < collection.deadline
    ):
        batch = collection.pending.pop(0)
        for tp in batch:  # a re-sent partition's first failure gives way to its retry's result
            collection.results.pop((tp.topic, tp.partition), None)
        try:
            futures = admin.list_offsets(
                {tp: OffsetSpec.latest() for tp in batch},  # type: ignore[no-untyped-call]
                isolation_level=IsolationLevel.READ_UNCOMMITTED,
                request_timeout=config.request_timeout_seconds,
            )
        except KafkaException as exc:
            for tp in batch:
                _record_error((tp.topic, tp.partition), exc.args[0].code(), collection)
            continue
        for tp, future in futures.items():
            future.add_done_callback(_classify_on_completion(tp, collection, now))
        collection.in_flight.append(futures)


def _mark_deadline_failure(key: TopicPartitionKey, collection: _CollectionState) -> None:
    if key not in collection.results:
        collection.deadline_affected += 1
    collection.results.setdefault(key, WatermarkFailure(reason="deadline"))
    collection.deadline_hit = True


def _drain(
    futures: dict[TopicPartition, Future[Any]],
    collection: _CollectionState,
    monotonic: Callable[[], float],
    now: Callable[[], ClockReading],
) -> None:
    """Collect one dispatched batch's results, never waiting past the collection deadline.

    The done-callback attached in `_dispatch` is the primary classifier; this only blocks
    for the deadline budget and classifies a future itself when the callback hasn't caught up yet.
    """
    for tp, future in futures.items():
        key = (tp.topic, tp.partition)
        remaining = max(0.0, collection.deadline - monotonic())
        try:
            info = future.result(timeout=remaining)
        except TimeoutError:
            _mark_deadline_failure(key, collection)
            continue
        except KafkaException as exc:
            _record_error(key, exc.args[0].code(), collection)
            continue
        collection.results.setdefault(key, _classify(info, now))


def _run(
    admin: AdminClient,
    config: WatermarkPhaseConfig,
    collection: _CollectionState,
    collector_state: WatermarkCollectorState,
    clocks: tuple[Callable[[], float], Callable[[], ClockReading]],
    reserve: float = 0.0,
) -> None:
    """Dispatch and drain `collection.pending` within the in-flight bound."""
    monotonic, now = clocks
    _dispatch(admin, config, collection, monotonic, now, reserve)
    collector_state.batches_in_flight_max = max(
        collector_state.batches_in_flight_max, len(collection.in_flight)
    )
    while collection.in_flight:
        _drain(collection.in_flight.pop(0), collection, monotonic, now)
        _dispatch(admin, config, collection, monotonic, now, reserve)
        collector_state.batches_in_flight_max = max(
            collector_state.batches_in_flight_max, len(collection.in_flight)
        )


def _finalize_pending(collection: _CollectionState) -> None:
    """Batches never dispatched because the deadline passed are `"deadline"` failures too."""
    for batch in collection.pending:
        for tp in batch:
            _mark_deadline_failure((tp.topic, tp.partition), collection)


def collect_watermarks(
    admin: AdminClient,
    topic_partitions: Iterable[TopicPartitionKey],
    config: WatermarkPhaseConfig,
    collector_state: WatermarkCollectorState,
    monotonic: Callable[[], float] = time.monotonic,
    now: Callable[[], ClockReading] = clock_now,
) -> dict[TopicPartitionKey, WatermarkResult]:
    """Dispatch deduplicated, batched `list_offsets()` calls, bounded by the collection deadline.

    Reused across every group sharing a topic-partition, never one call per group. Stops
    dispatching and waiting at the deadline; anything still unresolved becomes a `"deadline"`
    failure, and a result that arrives afterward is discarded.
    """
    phase_started_at = monotonic()
    unique = list({TopicPartition(topic, partition) for topic, partition in topic_partitions})
    collection = _CollectionState(
        deadline=phase_started_at + config.deadline_seconds,
        pending=_batched(unique, config.batch_size),
    )

    collector_state.batches_in_flight_max = 0  # this cycle's observed max, not all-time
    _run(admin, config, collection, collector_state, (monotonic, now))
    _finalize_pending(collection)
    # One retry of timed-out partitions, dispatched only while a whole request timeout still
    # fits, so it normally ends before the deadline (one still unanswered there follows the
    # deadline rule); partitions not re-sent keep their first failure.
    with collection.lock:
        collection.round = 1
        retry = [TopicPartition(t, p) for t, p in sorted(collection.timed_out)]
    collection.pending = _batched(retry, config.batch_size)
    reserve = config.request_timeout_seconds
    _run(admin, config, collection, collector_state, (monotonic, now), reserve)
    collection.pending.clear()
    if collection.deadline_hit:
        collector_state.deadline_exceeded_total += 1
    collector_state.collection_errors_total += collection.deadline_affected
    collector_state.phase_duration.observe(monotonic() - phase_started_at)

    return collection.results
