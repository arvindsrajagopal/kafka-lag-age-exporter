"""Unit tests for the out-of-range reset path of the monitoring consumer.

Split from `test_offsets_stream.py` only to stay under its size cap.
"""

from __future__ import annotations

from confluent_kafka import TopicPartition
from conftest import BarrierAdmin
from stream_fakes import FakeConsumer, commit_message, eof_message, reset_message, stream_context

from backlog_drain_exporter import barrier, offsets_stream


class _NoQueryConsumer(FakeConsumer):
    """Fails the test if the reset path makes a network call on the poll thread, which must
    never block on one (heartbeat)."""

    def get_watermark_offsets(
        self, partition: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        raise AssertionError("the reset path must not query the broker")


def test_a_reset_clears_the_partition_and_holds_it_behind_the_barrier() -> None:
    """Keys cleared; until the replay re-reads the partition, nothing of it counts as
    applied, so the old position (50) cannot let the barrier pass it."""
    applied_position = {0: 50, 1: 50}
    ctx = stream_context(applied_position, consumer=_NoQueryConsumer(watermarks={}))
    ctx.state.apply_commit("g", "t", 0, offset=40, coordinator_partition=0)
    ctx.state.apply_commit("g", "t", 1, offset=40, coordinator_partition=1)

    offsets_stream.apply_batch([reset_message(0)], ctx)

    assert ctx.state.get("g", "t", 0) is None
    assert ctx.state.get("g", "t", 1) is not None  # other partitions untouched
    assert applied_position == {0: 0, 1: 50}
    result = barrier.run_barrier(
        BarrierAdmin(FakeConsumer(watermarks={0: (7, 40), 1: (7, 40)})),  # type: ignore[arg-type]
        ctx.state,
        applied_position,
        barrier.BarrierState(),
        timeout_seconds=0.05,
    )
    assert result.timed_out_partitions == frozenset({0})  # would pass at the old position 50
    assert result.passed_partitions == frozenset({1})


def test_the_replay_advances_the_position_through_records_and_eof() -> None:
    """Records replayed from the start, then the partition EOF, bring the position back to
    the end, by the same rules as at assignment."""
    applied_position = {0: 50}
    ctx = stream_context(applied_position, consumer=_NoQueryConsumer(watermarks={}))
    messages = [
        reset_message(0),
        commit_message(partition=0, offset=8, group="g", topic="t"),
        commit_message(partition=0, offset=9, group="g", topic="t"),
    ]

    offsets_stream.apply_batch(messages, ctx)
    assert applied_position == {0: 10}
    assert ctx.state.get("g", "t", 0) is not None  # rebuilt by the replay

    offsets_stream.apply_batch([eof_message(partition=0, offset=12)], ctx)
    assert applied_position == {0: 12}


def test_an_empty_partition_passes_the_barrier_right_after_a_reset() -> None:
    """With nothing to replay the position stays 0, below the low watermark (7); the barrier
    passes an empty partition at once, so no low-watermark query is needed."""
    applied_position = {0: 50}
    ctx = stream_context(applied_position, consumer=_NoQueryConsumer(watermarks={}))
    offsets_stream.apply_batch([reset_message(0)], ctx)

    result = barrier.run_barrier(
        BarrierAdmin(FakeConsumer(watermarks={0: (7, 7)})),  # type: ignore[arg-type]
        ctx.state,
        applied_position,
        barrier.BarrierState(),
        timeout_seconds=1.0,
    )

    assert applied_position == {0: 0}
    assert result.passed_partitions == frozenset({0})
