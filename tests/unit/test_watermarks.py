"""Unit tests for the batched `list_offsets()` watermark collector."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass, field
from typing import Any

import pytest
from confluent_kafka import IsolationLevel, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import OffsetSpec

from backlog_drain_exporter import watermarks
from backlog_drain_exporter.clock import ClockReading

_GENEROUS_DEADLINE = 60.0


def _config(
    batch_size: int, max_batches_in_flight: int, request_timeout_seconds: float = 1.0
) -> watermarks.WatermarkPhaseConfig:
    return watermarks.WatermarkPhaseConfig(
        batch_size=batch_size,
        max_batches_in_flight=max_batches_in_flight,
        request_timeout_seconds=request_timeout_seconds,
        deadline_seconds=_GENEROUS_DEADLINE,
    )


def _ok(offset: int) -> Future[Any]:
    future: Future[Any] = Future()
    future.set_result(_ResultInfo(offset))
    return future


def _err(exc: BaseException) -> Future[Any]:
    future: Future[Any] = Future()
    future.set_exception(exc)
    return future


@dataclass(frozen=True)
class _ResultInfo:
    offset: int


@dataclass
class _SpyAdminClient:
    """Records each `list_offsets()` call; answers with pre-scripted futures per partition."""

    answers: dict[tuple[str, int], Future[Any]]
    calls: list[dict[str, Any]] = field(default_factory=list)

    def list_offsets(
        self,
        topic_partition_offsets: dict[TopicPartition, OffsetSpec],
        **kwargs: Any,
    ) -> dict[TopicPartition, Future[Any]]:
        self.calls.append({"batch": list(topic_partition_offsets), **kwargs})
        return {tp: self.answers[(tp.topic, tp.partition)] for tp in topic_partition_offsets}


def _timed_out() -> Future[Any]:
    return _err(KafkaException(KafkaError(KafkaError._TIMED_OUT)))


@dataclass
class _RoundsAdminClient:
    """Answers the n-th `list_offsets()` call from `rounds[n]`; a round may be an exception."""

    rounds: list[dict[tuple[str, int], Future[Any]] | KafkaException]
    calls: list[list[TopicPartition]] = field(default_factory=list)
    on_call: Any = None

    def list_offsets(
        self, topic_partition_offsets: dict[TopicPartition, OffsetSpec], **kwargs: Any
    ) -> dict[TopicPartition, Future[Any]]:
        self.calls.append(list(topic_partition_offsets))
        if self.on_call is not None:
            self.on_call()
        answers = self.rounds[len(self.calls) - 1]
        if isinstance(answers, KafkaException):
            raise answers
        return {tp: answers[(tp.topic, tp.partition)] for tp in topic_partition_offsets}


@pytest.mark.parametrize(
    "code", [KafkaError._TIMED_OUT, KafkaError._TIMED_OUT_QUEUE, KafkaError.REQUEST_TIMED_OUT]
)
def test_a_timed_out_batch_is_retried_once_and_the_retry_result_wins(code: int) -> None:
    def _timeout() -> Future[Any]:
        return _err(KafkaException(KafkaError(code)))

    admin = _RoundsAdminClient(
        rounds=[
            {("t", 0): _timeout(), ("t", 1): _timeout()},
            {("t", 0): _ok(5), ("t", 1): _ok(6)},
        ]
    )
    collector_state = watermarks.WatermarkCollectorState()

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0), ("t", 1)],
        _config(batch_size=10, max_batches_in_flight=4),
        collector_state,
    )

    assert len(admin.calls) == 2
    assert results[("t", 0)].offset == 5  # type: ignore[union-attr]
    assert results[("t", 1)].offset == 6  # type: ignore[union-attr]
    assert collector_state.deadline_exceeded_total == 0


def test_a_retry_that_times_out_again_keeps_the_failure_and_is_not_retried_twice() -> None:
    admin = _RoundsAdminClient(rounds=[{("t", 0): _timed_out()}, {("t", 0): _timed_out()}])

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert len(admin.calls) == 2
    assert results == {("t", 0): watermarks.WatermarkFailure(reason="connectivity")}


def test_no_retry_once_a_whole_request_timeout_no_longer_fits_before_the_deadline() -> None:
    """Each call takes the 3 s timeout, so a retry would end past the 5 s deadline: none is sent."""
    fake_time = [0.0]

    def _advance() -> None:
        fake_time[0] += 3.0

    admin = _RoundsAdminClient(rounds=[{("t", 0): _timed_out()}], on_call=_advance)
    collector_state = watermarks.WatermarkCollectorState()

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        watermarks.WatermarkPhaseConfig(
            batch_size=10,
            max_batches_in_flight=4,
            request_timeout_seconds=3.0,
            deadline_seconds=5.0,
        ),
        collector_state,
        monotonic=lambda: fake_time[0],
    )

    assert len(admin.calls) == 1
    assert results == {("t", 0): watermarks.WatermarkFailure(reason="connectivity")}
    assert collector_state.deadline_exceeded_total == 0
    assert collector_state.collection_errors_total == 0


def test_only_timeouts_are_retried() -> None:
    admin = _RoundsAdminClient(
        rounds=[
            {
                ("t", 0): _err(KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))),
                ("t", 1): _err(KafkaException(KafkaError(KafkaError._TRANSPORT))),
                ("t", 2): _ok(-1001),
            }
        ]
    )

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0), ("t", 1), ("t", 2)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert len(admin.calls) == 1
    assert results == {
        ("t", 0): watermarks.WatermarkFailure(reason="unknown_topic"),
        ("t", 1): watermarks.WatermarkFailure(reason="connectivity"),
        ("t", 2): watermarks.WatermarkFailure(reason="invalid_offset"),
    }


def test_a_whole_call_that_times_out_is_retried() -> None:
    admin = _RoundsAdminClient(
        rounds=[KafkaException(KafkaError(KafkaError._TIMED_OUT)), {("t", 0): _ok(7)}]
    )

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert len(admin.calls) == 2
    assert results[("t", 0)].offset == 7  # type: ignore[union-attr]


def test_retries_keep_the_batch_size_bound() -> None:
    tps = [("t", p) for p in range(3)]
    # Every round answers every partition, because batch membership follows the order of the
    # collector's de-duplicated set, which the test does not control.
    timeouts = {tp: _timed_out() for tp in tps}
    successes = {tp: _ok(1) for tp in tps}
    admin = _RoundsAdminClient(rounds=[timeouts, timeouts, successes, successes])

    collector_state = watermarks.WatermarkCollectorState()

    watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        tps,
        _config(batch_size=2, max_batches_in_flight=1),
        collector_state,
    )

    assert [len(call) for call in admin.calls] == [2, 1, 2, 1]
    assert collector_state.batches_in_flight_max == 1


def test_a_late_first_round_callback_never_overwrites_the_retry_result() -> None:
    """The first round's done-callback fires only once the retry is already in flight."""
    late_callbacks: list[Any] = []

    class _LateCallbackFuture:
        def add_done_callback(self, fn: Any) -> None:
            late_callbacks.append(lambda: fn(self))

        def result(self, timeout: float | None = None) -> Any:
            raise KafkaException(KafkaError(KafkaError._TIMED_OUT))

    def _fire_late_callbacks() -> None:
        if len(admin.calls) == 2:
            for callback in late_callbacks:
                callback()

    admin = _RoundsAdminClient(
        rounds=[{("t", 0): _LateCallbackFuture()}, {("t", 0): _ok(9)}],  # type: ignore[dict-item]
        on_call=_fire_late_callbacks,
    )

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert late_callbacks
    assert results[("t", 0)].offset == 9  # type: ignore[union-attr]


def test_deduplicates_topic_partitions_across_groups() -> None:
    admin = _SpyAdminClient(answers={("t", 0): _ok(100)})

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0), ("t", 0), ("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert len(admin.calls) == 1
    assert len(admin.calls[0]["batch"]) == 1
    assert results[("t", 0)].offset == 100  # type: ignore[union-attr]


def test_splits_into_batches_of_the_configured_size() -> None:
    tps = [("t", p) for p in range(5)]
    admin = _SpyAdminClient(answers={tp: _ok(p) for p, tp in enumerate(tps)})

    watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        tps,
        _config(batch_size=2, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert [len(call["batch"]) for call in admin.calls] == [2, 2, 1]


def test_never_exceeds_the_in_flight_bound() -> None:
    """Batches are dispatched only as earlier ones drain (in-flight bound is a cap, not a hint)."""
    dispatched = 0
    drained = 0
    max_outstanding = 0

    class _TrackingFuture:
        def result(self, timeout: float | None = None) -> _ResultInfo:
            nonlocal drained
            drained += 1
            return _ResultInfo(offset=0)

        def add_done_callback(self, fn: Any) -> None:
            pass

    class _TrackingAdmin:
        def list_offsets(
            self, topic_partition_offsets: dict[TopicPartition, OffsetSpec], **kwargs: Any
        ) -> dict[TopicPartition, Any]:
            nonlocal dispatched, max_outstanding
            dispatched += len(topic_partition_offsets)
            max_outstanding = max(max_outstanding, dispatched - drained)
            return {tp: _TrackingFuture() for tp in topic_partition_offsets}

    tps = [("t", p) for p in range(6)]

    watermarks.collect_watermarks(
        _TrackingAdmin(),  # type: ignore[arg-type]
        tps,
        _config(batch_size=1, max_batches_in_flight=2),
        watermarks.WatermarkCollectorState(),
    )

    assert dispatched == 6
    assert max_outstanding <= 2


def test_every_call_uses_read_uncommitted_and_the_configured_timeout() -> None:
    admin = _SpyAdminClient(answers={("t", 0): _ok(1), ("t", 1): _ok(2)})

    watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0), ("t", 1)],
        _config(batch_size=1, max_batches_in_flight=4, request_timeout_seconds=2.5),
        watermarks.WatermarkCollectorState(),
    )

    assert len(admin.calls) == 2
    for call in admin.calls:
        assert call["isolation_level"] == IsolationLevel.READ_UNCOMMITTED
        assert call["request_timeout"] == 2.5


def test_negative_offset_is_a_failure_not_a_watermark() -> None:
    admin = _SpyAdminClient(answers={("t", 0): _ok(-1001)})

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert results == {("t", 0): watermarks.WatermarkFailure(reason="invalid_offset")}


def test_per_partition_failure_does_not_affect_other_partitions_in_the_batch() -> None:
    admin = _SpyAdminClient(
        answers={
            ("t", 0): _ok(100),
            ("t", 1): _err(KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))),
        }
    )

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0), ("t", 1)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert results[("t", 0)].offset == 100  # type: ignore[union-attr]
    assert results[("t", 1)] == watermarks.WatermarkFailure(reason="unknown_topic")


def test_whole_batch_failure_marks_every_partition_in_it_unavailable() -> None:
    class _FailingAdmin:
        def list_offsets(
            self, topic_partition_offsets: dict[TopicPartition, OffsetSpec], **kwargs: Any
        ) -> dict[TopicPartition, Future[Any]]:
            raise KafkaException(KafkaError(KafkaError._TRANSPORT))

    results = watermarks.collect_watermarks(
        _FailingAdmin(),  # type: ignore[arg-type]
        [("t", 0), ("t", 1)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert results == {
        ("t", 0): watermarks.WatermarkFailure(reason="connectivity"),
        ("t", 1): watermarks.WatermarkFailure(reason="connectivity"),
    }


def test_classifies_auth_connectivity_unknown_topic_and_other() -> None:
    assert watermarks.classify_watermark_error(KafkaError.TOPIC_AUTHORIZATION_FAILED) == "auth"
    assert watermarks.classify_watermark_error(KafkaError._TRANSPORT) == "connectivity"
    assert watermarks.classify_watermark_error(KafkaError.UNKNOWN_TOPIC_OR_PART) == "unknown_topic"
    assert watermarks.classify_watermark_error(KafkaError._NOENT) == "unknown_topic"
    assert watermarks.classify_watermark_error(KafkaError._PARTITION_EOF) == "other"


def test_never_calls_any_admin_method_other_than_list_offsets() -> None:
    class _StrictSpyAdmin:
        def __init__(self) -> None:
            self.calls = 0

        def list_offsets(
            self, topic_partition_offsets: dict[TopicPartition, OffsetSpec], **kwargs: Any
        ) -> dict[TopicPartition, Future[Any]]:
            self.calls += 1
            return {tp: _ok(1) for tp in topic_partition_offsets}

        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"unexpected AdminClient method called: {name}")

    admin = _StrictSpyAdmin()

    watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
    )

    assert admin.calls == 1


def test_records_observed_at_via_done_callback_on_success() -> None:
    admin = _SpyAdminClient(answers={("t", 0): _ok(100)})
    fake_reading = ClockReading(monotonic=1.0, wall=2.0)

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
        now=lambda: fake_reading,
    )

    success = results[("t", 0)]
    assert isinstance(success, watermarks.WatermarkSuccess)
    assert success.observed_at == fake_reading


def test_does_not_record_observed_at_on_failure() -> None:
    admin = _SpyAdminClient(
        answers={("t", 0): _err(KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)))}
    )
    calls = []

    def _now() -> ClockReading:
        calls.append(1)
        return ClockReading(monotonic=1.0, wall=2.0)

    watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
        now=_now,
    )

    assert calls == []


def test_does_not_increment_the_deadline_counter_when_nothing_times_out() -> None:
    admin = _SpyAdminClient(answers={("t", 0): _ok(1)})
    collector_state = watermarks.WatermarkCollectorState()

    watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        collector_state,
    )

    assert collector_state.deadline_exceeded_total == 0
    assert collector_state.collection_errors_total == 0


def test_the_done_callback_classification_wins_over_drains_re_derivation() -> None:
    """`_drain` recomputes the same classification as a fallback; the earlier callback write wins.

    Proves observed_at reflects when the future actually completed, not when `_drain`'s scan
    happens to reach it — significant behind a slow batch-mate at scale.
    """
    admin = _SpyAdminClient(answers={("t", 0): _ok(100)})
    readings = [ClockReading(monotonic=1.0, wall=1.0), ClockReading(monotonic=99.0, wall=99.0)]

    results = watermarks.collect_watermarks(
        admin,  # type: ignore[arg-type]
        [("t", 0)],
        _config(batch_size=10, max_batches_in_flight=4),
        watermarks.WatermarkCollectorState(),
        now=lambda: readings.pop(0),
    )

    success = results[("t", 0)]
    assert isinstance(success, watermarks.WatermarkSuccess)
    assert success.observed_at == ClockReading(monotonic=1.0, wall=1.0)


def test_a_future_still_outstanding_at_the_deadline_becomes_a_deadline_failure() -> None:
    """A fake clock plus a never-completing future proves the phase never blocks for real."""

    class _NeverDoneFuture:
        def add_done_callback(self, fn: Any) -> None:
            pass

        def result(self, timeout: float | None = None) -> Any:
            raise TimeoutError

    fake_time = [0.0]

    class _AdvancingAdmin:
        def list_offsets(
            self, topic_partition_offsets: dict[TopicPartition, OffsetSpec], **kwargs: Any
        ) -> dict[TopicPartition, Any]:
            fake_time[0] = 10.0  # jumps straight past the deadline once dispatched
            return {tp: _NeverDoneFuture() for tp in topic_partition_offsets}

    collector_state = watermarks.WatermarkCollectorState()

    results = watermarks.collect_watermarks(
        _AdvancingAdmin(),  # type: ignore[arg-type]
        [("t", 0)],
        watermarks.WatermarkPhaseConfig(
            batch_size=10,
            max_batches_in_flight=4,
            request_timeout_seconds=1.0,
            deadline_seconds=5.0,
        ),
        collector_state,
        monotonic=lambda: fake_time[0],
    )

    assert results == {("t", 0): watermarks.WatermarkFailure(reason="deadline")}
    assert collector_state.deadline_exceeded_total == 1
    assert collector_state.collection_errors_total == 1


def test_stops_dispatching_new_batches_once_the_deadline_passes() -> None:
    dispatched_batches: list[list[TopicPartition]] = []
    fake_time = [0.0]

    class _SlowAdmin:
        def list_offsets(
            self, topic_partition_offsets: dict[TopicPartition, OffsetSpec], **kwargs: Any
        ) -> dict[TopicPartition, Any]:
            batch = list(topic_partition_offsets)
            dispatched_batches.append(batch)
            fake_time[0] += 100.0  # the first call alone blows past the deadline
            return {tp: _ok(1) for tp in batch}

    collector_state = watermarks.WatermarkCollectorState()

    results = watermarks.collect_watermarks(
        _SlowAdmin(),  # type: ignore[arg-type]
        [("t", 0), ("t", 1)],
        watermarks.WatermarkPhaseConfig(
            batch_size=1,
            max_batches_in_flight=1,
            request_timeout_seconds=1.0,
            deadline_seconds=5.0,
        ),
        collector_state,
        monotonic=lambda: fake_time[0],
    )

    assert len(dispatched_batches) == 1
    dispatched_tp = dispatched_batches[0][0]
    undispatched_key = ("t", 1) if dispatched_tp.partition == 0 else ("t", 0)
    assert results[undispatched_key] == watermarks.WatermarkFailure(reason="deadline")
    assert collector_state.deadline_exceeded_total == 1
    assert collector_state.collection_errors_total == 1
